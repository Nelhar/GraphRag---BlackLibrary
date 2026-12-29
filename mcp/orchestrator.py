"""Оркестратор чтения. Живёт в MCP, Kafka — только транспорт до воркеров
(README.md). Один долгоживущий консьюмер на
graphrag.reply.v1 на весь процесс — не консьюмер на запрос.
"""
import json
import logging
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, wait
from threading import RLock

from confluent_kafka import Consumer, Producer

from common.kafka_security import kafka_bootstrap_servers, kafka_tls

log = logging.getLogger("mcp.orchestrator")

_TOPICS_BY_OP = {
    "search": ["graphrag.query.neo4j.v1", "graphrag.query.clickhouse.v1"],
    "fetch": ["graphrag.query.neo4j.v1", "graphrag.query.clickhouse.v1"],
    "neighbors": ["graphrag.query.neo4j.v1"],
}
_FETCH_REPLY_MAX_DEPTH = 8
_FETCH_REPLY_FIELDS = frozenset({"correlation_id", "backend", "status", "v", "ts", "items", "error"})


def _within_fetch_reply_depth(reply: dict) -> bool:
    # Конверт — уровень 1; один итератор на контейнер текущего пути.
    stack = [iter(reply.values())]
    while stack:
        for value in stack[-1]:
            if isinstance(value, dict):
                children = value.values()
            elif isinstance(value, list):
                children = value
            else:
                continue  # Скаляр не добавляет глубины.
            if len(stack) == _FETCH_REPLY_MAX_DEPTH:
                return False
            stack.append(iter(children))
            break
        else:
            stack.pop()
    return True


def _valid_fetch_reply_envelope(reply: dict) -> bool:
    # correlation_id и backend уже сопоставлены с ожидающей ветвью.
    if not reply.keys() <= _FETCH_REPLY_FIELDS:
        return False
    if "v" in reply and (type(reply["v"]) is not int or reply["v"] != 1):
        return False
    if "ts" in reply and (not isinstance(reply["ts"], str) or not reply["ts"]):
        return False

    status, items = reply.get("status"), reply.get("items")
    if status == "ok":
        return type(items) is list and "error" not in reply
    if status == "error":
        # Допустим голый статус либо полная форма ответа воркера.
        if "items" not in reply:
            return "error" not in reply
        return type(items) is list and not items and isinstance(reply.get("error"), str)
    return False


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _backend_of(topic: str) -> str:
    return topic.split(".")[2]


def weight_for(item: dict) -> float:
    if item.get("_l1"):
        return 1.2  # кэш определений — дешёвый и специфичный, но не собственная мысль человека
    kind = item.get("kind")
    if kind == "claim":
        return 1.3 if item.get("origin") == "human" else 0.8
    if kind == "entity":
        return 1.1
    return 1.0


class Orchestrator:
    # HybridFetch включает этот режим только на выделенном экземпляре.
    _strict_lab_fetch = False
    _isolated_reads = False

    def __init__(self, *, bootstrap_servers: str | None = None, reply_topic: str, query_timeout_ms: int,
                 direct: dict | None = None, read_mode: str = "auto"):
        # Чтение без Kafka (T3.3, аудит A9). direct = {backend: fn(event) -> items} —
        # те же common/read_*.handle_query, что у воркеров. read_mode:
        #   kafka  — только через шину (прежнее поведение);
        #   direct — всегда напрямую;
        #   auto   — через шину, а при недоступной Kafka напрямую, с "kafka" в degraded:
        #            ответ полный, но человеку надо сказать, что шина лежит (инвариант 7).
        if read_mode not in ("kafka", "direct", "auto"):
            raise ValueError(f"Недопустимый READ_MODE: {read_mode}")
        self.direct = direct or {}
        self.read_mode = read_mode if self.direct else "kafka"
        self._kafka_ok = (0.0, True)
        self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="direct")
        self.reply_topic = reply_topic
        self.query_timeout_ms = query_timeout_ms
        bootstrap_servers = kafka_bootstrap_servers(bootstrap_servers)
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            **kafka_tls(),
        })
        self._pending: dict[str, dict] = {}
        self._lock = threading.Lock()
        # Уникальный group_id на процесс: это единственный консьюмер топика
        # (1 партиция, offset='latest' — историю всё равно не читаем), а фиксированный
        # id при рестарте mcp заставляет брокера ждать, пока протухнет сессия
        # предыдущего участника той же группы — окно в десятки секунд, где ответы
        # веток теряются и kb_search/kb_neighbors ложно показывают degraded.
        # Оффсеты не коммитим: читаем всегда с latest, а закоммиченные оффсеты
        # оставляли после каждого рестарта мёртвую группу с «лагом» в verify.sh.
        self._consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"graphrag-mcp-reply-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "latest",
            **kafka_tls(),
        })
        # Пока консьюмеру не назначена партиция, ответы веток теряются: первые
        # запросы после рестарта выглядели бы как degraded. query() ждёт этого.
        self._ready = threading.Event()
        if self._isolated_reads:
            self._assignment_lock = RLock()
            self._consumer.subscribe([reply_topic], on_assign=self._on_reply_assigned,
                                     on_revoke=self._on_reply_unassigned, on_lost=self._on_reply_unassigned)
        else:
            self._consumer.subscribe([reply_topic], on_assign=lambda _c, _p: self._ready.set())
        self._stop = False
        self._thread = threading.Thread(target=self._consume_loop, daemon=True)
        self._thread.start()

    def _on_reply_assigned(self, consumer, partitions):
        with self._assignment_lock:
            self._ready.clear()
            if partitions:
                # Устанавливаем флаг после назначения, не до автоприсвоения librdkafka.
                consumer.assign(partitions)
                self._ready.set()

    def _on_reply_unassigned(self, _consumer, _partitions):
        with self._assignment_lock:
            self._ready.clear()

    def _consume_loop(self):
        while not self._stop:
            msg = self._consumer.poll(0.2)
            if msg is None or msg.error():
                continue
            try:
                raw = msg.value()
                reply = json.loads(raw)
            except (ValueError, TypeError, RecursionError):
                continue
            if not isinstance(reply, dict) or not isinstance(reply.get("correlation_id"), str):
                continue
            cid = reply["correlation_id"]
            with self._lock:
                slot = self._pending.get(cid)
                if slot is None:
                    continue  # опоздал за дедлайн или ответ на уже забытый запрос
                backend = reply.get("backend")
                if backend not in slot["expected"] or any(r["backend"] == backend for r in slot["replies"]):
                    continue
                deadline = slot.get("deadline")
                if deadline is not None:
                    # Строгость определяется запросом, а не моментом старта потока.
                    if not _valid_fetch_reply_envelope(reply) or not _within_fetch_reply_depth(reply):
                        continue  # Не занимаем место ответа повреждённым кадром.
                    from common.hybrid_read_lab import _unique_object

                    try:
                        reply = json.loads(raw, object_pairs_hook=_unique_object)
                    except (ValueError, TypeError, RecursionError):
                        continue  # Не засчитываем кадр; ветвь ещё может прислать ответ.
                    if time.monotonic() >= deadline:
                        continue
                slot["replies"].append(reply)
                if len(slot["replies"]) >= len(slot["expected"]):
                    slot["event"].set()

    def publish_ingest(self, topic: str, key: str, event: dict):
        # flush обслуживает общий producer. Проверяем результат именно этого события.
        result = []
        self.producer.produce(topic, key=key.encode(), value=json.dumps(event, ensure_ascii=False).encode(),
                              callback=lambda err, msg: result.append(err))
        self.producer.flush(10)
        if not result:
            raise TimeoutError("Kafka не подтвердила запись, результат неизвестен")
        if result[0] is not None:
            raise RuntimeError(f"Ошибка записи Kafka: {result[0]}")

    def kafka_alive(self) -> bool:
        """Проверка брокера с кэшем: 5 с при живой шине, 30 с при мёртвой
        (чтобы не платить таймаутом метаданных на каждый запрос)."""
        at, ok = self._kafka_ok
        if time.monotonic() - at < (5 if ok else 30):
            return ok
        try:
            self.producer.list_topics(timeout=1.5)
            ok = True
        except Exception:
            ok = False
        if ok != self._kafka_ok[1]:
            log.warning("Kafka %s — чтение %s", "доступна" if ok else "недоступна",
                        "через шину" if ok else "напрямую из баз")
        self._kafka_ok = (time.monotonic(), ok)
        return ok

    def query(self, *, op: str, **fields) -> dict:
        if self.read_mode == "direct":
            return self._query_direct(op, fields, transport_degraded=False)
        if self.read_mode == "auto" and not self.kafka_alive():
            return self._query_direct(op, fields, transport_degraded=True)
        return self._query_kafka(op, fields)

    def _query_direct(self, op: str, fields: dict, *, transport_degraded: bool) -> dict:
        backends = [_backend_of(t) for t in _TOPICS_BY_OP[op]]
        ev = {"op": op, **fields}
        t0 = time.monotonic()
        futs = {b: self._pool.submit(self.direct[b], ev) for b in backends}
        wait(futs.values(), timeout=self.query_timeout_ms / 1000)
        items, degraded = [], []
        for b, f in futs.items():
            if not f.done():
                degraded.append(b)
            elif f.exception() is not None:
                if self._isolated_reads:
                    log.warning("direct branch error backend=%s", b)
                else:
                    log.warning("direct branch error backend=%s error=%s", b, f.exception())
                degraded.append(b)
            else:
                items.extend(f.result() or [])
        if transport_degraded:
            degraded.append("kafka")
        return {"items": items, "degraded": sorted(degraded),
                "took_ms": int((time.monotonic() - t0) * 1000)}

    def _query_kafka(self, op: str, fields: dict) -> dict:
        topics = _TOPICS_BY_OP[op]
        correlation_id = uuid.uuid4().hex
        strict_fetch = op == "fetch" and self._strict_lab_fetch
        if not self._ready.wait(15):
            if strict_fetch:
                raise TimeoutError("Чтение временно недоступно")
            log.warning("reply-консьюмер без партиции 15с — ответы веток могут потеряться")

        event = {
            "v": 1, "correlation_id": correlation_id, "ts": _now(),
            "reply_to": self.reply_topic, "deadline_ms": self.query_timeout_ms,
            "op": op, **fields,
        }

        slot = {"event": threading.Event(), "replies": [], "expected": [_backend_of(t) for t in topics]}
        with self._lock:
            if strict_fetch:
                if not self._ready.is_set():
                    raise TimeoutError("Чтение временно недоступно")
                t0 = time.monotonic()
                slot["deadline"] = t0 + self.query_timeout_ms / 1000
            self._pending[correlation_id] = slot

        if not strict_fetch:
            t0 = time.monotonic()
        try:
            payload = json.dumps(event, ensure_ascii=False, allow_nan=not self._isolated_reads).encode()
            key = correlation_id.encode()
            for topic in topics:
                if strict_fetch and self._isolated_reads:
                    # Отзыв и enqueue упорядочены одним замком; ожидание/flush — вне него.
                    with self._assignment_lock:
                        if not self._ready.is_set():
                            raise TimeoutError("Чтение временно недоступно")
                        self.producer.produce(topic, key=key, value=payload)
                else:
                    self.producer.produce(topic, key=key, value=payload)
            budget = self.query_timeout_ms / 1000
            self.producer.flush(min(2, budget))
            remaining = (slot["deadline"] - time.monotonic() if strict_fetch
                         else budget - (time.monotonic() - t0))
            slot["event"].wait(max(0, remaining))
            took_ms = int((time.monotonic() - t0) * 1000)
        except Exception:
            if not self._isolated_reads:
                raise
            raise RuntimeError("Чтение временно недоступно") from None
        finally:
            with self._lock:
                replies = self._pending.pop(correlation_id)["replies"]

        answered = {r["backend"] for r in replies if r.get("status") == "ok"}
        expected_backends = {_backend_of(t) for t in topics}
        degraded = sorted(expected_backends - answered)
        for r in replies:
            if r.get("status") == "error":
                if self._isolated_reads or strict_fetch:
                    log.warning("branch error backend=%s correlation_id=%s", r["backend"], correlation_id)
                else:
                    log.warning("branch error backend=%s correlation_id=%s error=%s",
                                r["backend"], correlation_id, r.get("error"))

        items = []
        for r in replies:
            if r.get("status") in ("ok", "partial"):
                items.extend(r.get("items") or [])

        return {"items": items, "degraded": degraded, "took_ms": took_ms}


def _group_of(item: dict) -> str:
    # group="lex" ставит лексическая ветка ClickHouse; у dense группа = kind.
    if item.get("_l1"):
        return "l1"
    return item.get("group") or item.get("kind", "chunk")


# Сырые cosine разных веток несравнимы: короткий summary сущности даёт 0.75+
# почти на любой запрос, длинный чанк — 0.55–0.65 даже на точное попадание.
# Поэтому пороги — по группам, а смешивание — по рангам (RRF), не по score.
def _env_floats(name: str, default: str) -> dict[str, float]:
    pairs = (p.split("=") for p in os.environ.get(name, default).split(",") if "=" in p)
    return {k.strip(): float(v) for k, v in pairs}


RRF_K = int(os.environ.get("RRF_K", "20"))
# Пороги для bge-m3 стоит откалибровать на собственном корпусе.
# Ниже floor — шум, в выдачу не попадает.
FLOORS = _env_floats("SEARCH_FLOORS", "chunk=0.50,entity=0.70,claim=0.70,l1=0.70,lex=0.50")
# Хоть один результат выше strong — считаем, что тема в базе есть.
STRONG = _env_floats("SEARCH_STRONG", "chunk=0.575,entity=0.78,claim=0.78,l1=0.80")
WEAK_MATCH_MAX_ITEMS = 3


def rank_and_trim(items: list[dict], limit: int, snippet_chars: int,
                  total_chars_budget: int) -> tuple[list[dict], bool]:
    """Ветки отдают сырой similarity (больше — лучше), лексика — долю покрытия
    запроса. Здесь: отсев ниже floor по группе, RRF по рангам внутри групп с
    весом типа, дедуп по source_id (≤2 на источник), обрезка по жёсткому
    бюджету символов (README.md).

    RRF честный: если id пришёл из нескольких групп (dense и lex), вклады
    складываются — чанк, найденный и по смыслу, и по точному термину, должен
    стоять выше найденного одним способом. Дубль внутри группы не суммируется.

    Возвращает (выдача, strong_match). Без сильного совпадения выдача режется
    до WEAK_MATCH_MAX_ITEMS: на теме, которой в базе нет, восемь «похожих»
    результатов только тратят контекст и подталкивают к выдумке. Лексика
    считается сильной только при lex_strong (все слова найдены и все редкие)."""
    # Лексика только усиливает кандидатов dense и не вводит новых: сама по себе
    # она поднимает страницы указателя и оглавления (bench v2, 2026-09-27).
    dense_ids = {it["id"] for it in items if _group_of(it) != "lex"}
    items = [it for it in items if _group_of(it) != "lex" or it["id"] in dense_ids]
    items = [it for it in items if it.get("score", 0.0) >= FLOORS.get(_group_of(it), 0.0)]
    strong = any(
        it.get("lex_strong") if _group_of(it) == "lex" else it["score"] >= STRONG.get(_group_of(it), 1.0)
        for it in items
    )

    by_group: dict[str, list[dict]] = {}
    for it in items:
        by_group.setdefault(_group_of(it), []).append(it)
    contrib: dict[tuple[str, str], float] = {}
    display: dict[str, dict] = {}
    for group, members in by_group.items():
        members.sort(key=lambda x: x["score"], reverse=True)
        for rank, it in enumerate(members, 1):
            key = (it["id"], group)
            contrib[key] = max(contrib.get(key, 0.0), weight_for(it) / (RRF_K + rank))
            # Наружу показываем dense-вариант (его score — similarity), лексика —
            # только если dense этот id не нашёл.
            cur = display.get(it["id"])
            if cur is None or (_group_of(cur) == "lex" and group != "lex"):
                display[it["id"]] = it
    # Граф (A7): чанк-кандидат, который сущность из выдачи называет своим
    # доказательством (related), получает вклад по рангу этой сущности.
    ent_rank = {it["id"]: r for r, it in enumerate(by_group.get("entity", []), 1)}
    for ent in by_group.get("entity", []):
        for cid in ent.get("related") or []:
            if cid in display:
                key = (cid, "graph")
                contrib[key] = max(contrib.get(key, 0.0), 1.0 / (RRF_K + ent_rank[ent["id"]]))
    rrf: dict[str, float] = {}
    for (id_, _), v in contrib.items():
        rrf[id_] = rrf.get(id_, 0.0) + v
    ranked = sorted(display.values(), key=lambda x: rrf[x["id"]], reverse=True)

    if not strong:
        limit = min(limit, WEAK_MATCH_MAX_ITEMS)

    per_source: dict[str, int] = {}
    out, total_len = [], 0
    for it in ranked:
        src = it.get("source_id") or it["id"]
        if per_source.get(src, 0) >= 2:
            continue
        entry = {
            "id": it["id"], "kind": it["kind"], "title": it.get("title", ""),
            # Наружу — сырой similarity (или покрытие, если нашла только лексика):
            # по нему агент видит силу совпадения, порядок же задан RRF.
            "score": round(it["score"], 3), "snippet": (it.get("snippet") or "")[:snippet_chars],
        }
        if it.get("related"):
            # Только id: полный текст — kb_fetch; учитывается в бюджете ниже.
            entry["related"] = list(it["related"])
        entry_len = len(json.dumps(entry, ensure_ascii=False))
        if total_len + entry_len > total_chars_budget:
            break
        out.append(entry)
        total_len += entry_len
        per_source[src] = per_source.get(src, 0) + 1
        if len(out) >= limit:
            break
    return out, strong


def merge_fetch(items: list[dict], max_ids: int) -> list[dict]:
    seen = set()
    out = []
    for it in items:
        if it["id"] in seen:
            continue
        seen.add(it["id"])
        out.append({
            "id": it["id"], "title": it.get("title", ""),
            "source_uri": it.get("source_uri"), "text": it.get("text", ""),
        })
        if len(out) >= max_ids:
            break
    return out

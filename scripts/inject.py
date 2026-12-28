#!/usr/bin/env python3
"""Прямая инъекция данных в шину, мимо LLM.

Читает JSONL (по событию ingest на строку), валидирует схему,
проставляет детерминированные id и публикует в graphrag.ingest.v1.

Эмбеддинги здесь не считаются — их считает воркер.

    python scripts/inject.py --file dump.jsonl --pack solution-architecture
    python scripts/inject.py --file dump.jsonl --dry-run
"""
import argparse
import json
import sys
import uuid
from pathlib import Path
from datetime import datetime, timezone

# make_id/normalize — единственная реализация в common/ids.py (инвариант 4, T3.1).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common.ids import make_id, normalize  # noqa: E402
from common.kafka_security import kafka_bootstrap_servers, kafka_tls  # noqa: E402


def validate(ev: dict, lineno: int, pack: str) -> dict:
    src = ev.get("source")
    if not isinstance(src, dict):
        raise ValueError(f"строка {lineno}: нет объекта 'source'")
    if not src.get("uri"):
        raise ValueError(f"строка {lineno}: source.uri обязателен")

    src.setdefault("pack", pack)
    src.setdefault("media", "note")
    src.setdefault("title", src["uri"].rsplit("/", 1)[-1])
    src.setdefault("author", "")
    src["source_id"] = make_id(src["uri"])

    chunks = ev.get("chunks") or []
    for i, c in enumerate(chunks):
        text = (c.get("text") or "").strip()
        if not text:
            raise ValueError(f"строка {lineno}, чанк {i}: пустой text")
        c["index"] = c.get("index", i)
        c["chunk_id"] = make_id(src["source_id"], str(c["index"]), text)
        c["text"] = text
        c.setdefault("modality", "text")
        c.setdefault("lang", "mixed")

    for e in ev.get("entities") or []:
        if not e.get("name") or not e.get("kind"):
            raise ValueError(f"строка {lineno}: у сущности нужны name и kind")
        e["entity_id"] = make_id(src["pack"], e["kind"], normalize(e["name"]))

    known = {e["entity_id"] for e in ev.get("entities") or []}
    for r in ev.get("relations") or []:
        for side in ("from", "to"):
            if r.get(side) not in known:
                # Ссылка на узел вне партии — допустимо, но стоит знать.
                print(f"  предупреждение: строка {lineno}, связь {r.get('rel')} "
                      f"ссылается на {r.get(side)} вне этой партии", file=sys.stderr)

    ev["v"] = 1
    ev["op"] = ev.get("op", "upsert")
    ev["origin"] = ev.get("origin", "human")
    ev["ts"] = datetime.now(timezone.utc).isoformat()
    ev.setdefault("correlation_id", uuid.uuid4().hex)
    return ev


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", required=True)
    ap.add_argument("--pack", default="solution-architecture")
    ap.add_argument("--dry-run", action="store_true",
                    help="валидировать и показать сводку, ничего не публикуя")
    ap.add_argument("--bootstrap", default=kafka_bootstrap_servers())
    args = ap.parse_args()

    batch_id = uuid.uuid4().hex
    events, n_chunks, n_ent, n_rel = [], 0, 0, 0

    with open(args.file, encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            line = line.strip()
            if not line or line.startswith("//"):
                continue
            try:
                ev = validate(json.loads(line), lineno, args.pack)
            except json.JSONDecodeError as exc:
                print(f"строка {lineno}: битый JSON — {exc}", file=sys.stderr)
                return 1
            except ValueError as exc:
                print(str(exc), file=sys.stderr)
                return 1
            ev["batch_id"] = batch_id
            events.append(ev)
            n_chunks += len(ev.get("chunks") or [])
            n_ent += len(ev.get("entities") or [])
            n_rel += len(ev.get("relations") or [])

    print(f"Проверено: {len(events)} источников, {n_chunks} чанков, "
          f"{n_ent} сущностей, {n_rel} связей")

    if args.dry_run:
        print("Сухой прогон — ничего не опубликовано.")
        if events:
            print(json.dumps(events[0], ensure_ascii=False, indent=2)[:900])
        return 0

    from confluent_kafka import Producer  # импорт после dry-run: не нужен для валидации

    failures = []
    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "compression.type": "zstd",
        "enable.idempotence": True,   # без этого ретраи брокера дают дубли в топике
        "acks": "all",
        **kafka_tls(),
    })

    def on_delivery(err, msg):
        if err:
            failures.append(str(err))

    for ev in events:
        producer.produce(
            "graphrag.ingest.v1",
            key=ev["source"]["source_id"].encode(),  # чанки документа в одну партицию → порядок
            value=json.dumps(ev, ensure_ascii=False).encode(),
            callback=on_delivery,
        )
        producer.poll(0)

    remaining = producer.flush(30)
    if remaining or failures:
        print(f"Не доставлено: {remaining}, ошибок: {len(failures)}", file=sys.stderr)
        for f in failures[:5]:
            print(f"  {f}", file=sys.stderr)
        return 1

    print(f"Опубликовано. batch_id={batch_id}")
    print("Индексация идёт в фоне. Проверьте scripts/verify.sh и журнал отказов. Прямой импорт не создаёт запись в реестре MCP.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

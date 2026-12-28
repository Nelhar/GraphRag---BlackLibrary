"""Транспорт MCP в изолированном профиле Personal (I22)."""

from concurrent.futures import ThreadPoolExecutor
from functools import partial

import confluent_kafka

from common import isolated_ipc
from common.isolated_query import REPLY_TOPIC
from hybrid_routes_lab import HybridFetch, branch
from orchestrator import Orchestrator

_SCOPES = {"viewer": "read", "editor": "write", "admin": "admin"}
_WRITES = {"kb_ingest_document", "kb_ingest_claim", "kb_ingest_image", "kb_link"}
_BACKENDS = ("neo4j", "clickhouse")


def validate_profiles(profiles):
    for name, (agent, _token) in profiles.items():
        if _SCOPES.get(name) != agent.scope:
            raise ValueError(f"изолированный профиль {name}: ожидается viewer/read, editor/write или admin/admin")
        if name == "viewer" and agent.share_personal:
            raise ValueError("изолированный viewer требует share_personal=false")
        if name != "viewer" and agent.approval != "queue":
            raise ValueError(f"изолированный профиль {name} требует approval=queue")


class _ReadOrchestrator(Orchestrator):
    _isolated_reads = True

    def __init__(self, *, bootstrap_servers, query_timeout_ms, direct, read_mode):
        if read_mode == "direct":
            # Не нужны ни Kafka-клиенты, ни TLS для прямого чтения через bl-read.
            self.read_mode, self.direct = read_mode, direct
            self.reply_topic, self.query_timeout_ms = REPLY_TOPIC, query_timeout_ms
            self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="direct")
        else:
            super().__init__(bootstrap_servers=bootstrap_servers, reply_topic=REPLY_TOPIC,
                             query_timeout_ms=query_timeout_ms, direct=direct, read_mode=read_mode)

    def publish_ingest(self, topic, key, event):
        raise PermissionError("изолированный MCP не публикует ingest")

    def kafka_alive(self):
        # Только проба до dispatch. Не наследуем legacy fallback на любое исключение.
        try:
            self.producer.list_topics(timeout=1.5)
        except Exception as exc:
            # Таймаут, ConnectionError и прочие transport/SSL ошибки не доказывают недоступность:
            # такая метаошибка может скрывать проблему аутентификации или прав.
            if isinstance(exc, getattr(confluent_kafka, "KafkaException", ())) and exc.args:
                error = exc.args[0]
                if (isinstance(error, confluent_kafka.KafkaError)
                        and error.code() == confluent_kafka.KafkaError.BROKER_NOT_AVAILABLE):
                    return False
            raise RuntimeError("проба доступности Kafka не подтверждена") from None
        return True


class _Reads:
    def __init__(self, timeout):
        self._client = isolated_ipc.Client("read-mcp", timeout=timeout)

    def query_branch(self, backend, event):
        op = event["op"]
        if op == "fetch":
            return branch(self._client, backend, event)
        if op not in ("search", "neighbors"):
            raise ValueError("неизвестная операция чтения MCP")
        args = {key: value for key, value in event.items() if key != "op"}
        rows = self._client.call(op, {**args, "backend": backend})
        if type(rows) is not list:
            raise RuntimeError("проекция не вернула список")
        return rows

    def stats(self):
        return self._client.call("stats", {})

    def node_kind(self, node_id):
        return self._client.call("node_kind", {"node_id": node_id})

    def preview_source_deletion(self, source_id):
        return self._client.call("preview_source_deletion", {"source_id": source_id})

    def preview_node_deletion(self, node_id, label):
        return self._client.call("preview_node_deletion", {"node_id": node_id, "label": label})

    def _existing(self, op, ids):
        # ReadPort ограничивает список в одном вызове, не размер всей партии.
        found = set()
        for start in range(0, len(ids) or 1, 1024):
            batch = ids[start:start + 1024]
            rows = self._client.call(op, {"ids": batch})
            if type(rows) not in (set, list) or any(type(row) is not str for row in rows) or set(rows) - set(batch):
                raise RuntimeError("некорректный ответ проверки идентификаторов")
            found.update(rows)
        return found

    def existing_chunk_ids(self, ids):
        return self._existing("existing_chunk_ids", ids)

    def existing_entity_claim_ids(self, ids):
        return self._existing("existing_entity_claim_ids", ids)


class IsolatedMCP:
    def __init__(self, profiles, *, bootstrap_servers, query_timeout_ms, read_mode):
        timeout = query_timeout_ms / 1000
        self.reads = _Reads(timeout)
        self._state = isolated_ipc.Client("state", timeout=timeout)
        self._writers = {name: (agent, isolated_ipc.Client(name, timeout=timeout))
                         for name, (agent, _) in profiles.items() if name in ("editor", "admin")}
        self.orch = _ReadOrchestrator(bootstrap_servers=bootstrap_servers, query_timeout_ms=query_timeout_ms,
                                      direct={b: partial(self.reads.query_branch, b) for b in _BACKENDS},
                                      read_mode=read_mode)
        self.fetch = HybridFetch(self.orch)  # Строгий H22 включён до первого запроса.

    def search_patterns(self, vector, pack, limit):
        return self._state.call("search_patterns", {"vector": vector, "pack": pack, "limit": limit})

    def batch_status(self, batch_id):
        return self._state.call("batch_status", {"batch_id": batch_id})

    def submit(self, agent, tool, key, event, ledger):
        writer = self._writers.get(agent.name) if agent is not None else None
        if writer is None or writer[0] is not agent or agent.approval != "queue" or not (
            (tool in _WRITES and agent.scope in ("write", "admin")) or
            (tool == "kb_forget" and agent.scope == "admin")
        ):
            raise PermissionError("профилю не разрешена эта заявка")
        unknown = "Заявка не подтверждена; не повторяйте её без сверки с оператором"
        try:
            pid = writer[1].call("submit", {"tool": tool, "key": key, "event": event, "ledger": ledger})
        except Exception:
            raise RuntimeError(unknown) from None
        if type(pid) is not int or pid <= 0:
            raise RuntimeError(unknown)
        return {"pending_approval": pid, "notice": "Заявка ждёт решения оператора; изменение ещё не выполнено."}

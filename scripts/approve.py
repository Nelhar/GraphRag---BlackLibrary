"""Очередь подтверждений записей агентов (L1, pending_writes; SCR-2).

С хоста — через обёртку scripts/approve.sh:
    bash scripts/approve.sh list            # ждущие: id, агент, инструмент, возраст, превью
    bash scripts/approve.sh list --all      # решения и состояния доставки
    bash scripts/approve.sh show <id>       # заявка, состояние, ключи для сверки
    bash scripts/approve.sh approve <id>    # ЗАПИСЬ: публикует в graphrag.ingest.v1
    bash scripts/approve.sh reject <id> "<причина>"

approve и reject решает ЧЕЛОВЕК. Сессия-агент может показать list/show,
но approve вызывает только по прямой просьбе человека в текущем ходе.
Запись старше 24 ч истекает; повтор approve подбирает только уже сохранённое queued.
Для сверки: pid → show → batch_id/correlation_id → свидетельство транспорта.
Фиксировать в протоколе только ключи, состояние, время и проверенные свидетельства,
без payload. При отсутствии доказательства: «не установлено», без смены состояния
и переотправки. Чанки не доказывают ACK. Исторические заявки не отправлять.
"""
import json
import logging
import os
import sqlite3
import sys
import time
import uuid

APPROVAL_CLI_PROTOCOL = "approval-cli-v2"
_PENDING_PROTOCOL = "0.2.1"


def _publish(key: str, event: dict):
    from confluent_kafka import Producer

    # Диагностика несовместимого образа не должна зависеть от Kafka-модулей.
    from common.kafka_security import kafka_bootstrap_servers, kafka_tls

    acknowledged = False

    def on_delivery(err, _msg):
        nonlocal acknowledged
        acknowledged = err is None

    p = Producer({"bootstrap.servers": kafka_bootstrap_servers(), "acks": "all",
                  "enable.idempotence": True, **kafka_tls()})
    p.produce("graphrag.ingest.v1", key=key.encode(), value=json.dumps(event, ensure_ascii=False).encode(),
              on_delivery=on_delivery)
    if p.flush(15) or not acknowledged:
        raise RuntimeError("брокер не подтвердил публикацию")


def _run(l1, approve_pending, args):
    cmd = args[0] if args else "list"
    if cmd == "list":
        show_all = "--all" in args
        rows = l1.pending_list(status=None if show_all else "pending")
        print(f"{'всего' if show_all else 'ждут подтверждения'}: {len(rows)}")
        for r in rows:
            extra = "" if r["status"] == "pending" else f"  [{r['status']} {r['decided_at']} {r['reason'] or ''}]"
            if r["approval_protocol"] != _PENDING_PROTOCOL:
                extra += "  [legacy: сверка]"
            elif show_all and r["status"] == "approved":
                job = l1.approval_job(r["id"])
                if job:
                    extra += f"  delivery={job['state']} batch_id={job['batch_id']}"
            print(f"\n#{r['id']}  {r['created_at']} UTC  агент={r['agent']}  {r['tool']}{extra}")
            print("   ", r["preview"].replace("\n", " ")[:400])
    elif cmd == "count":
        print(len(l1.pending_list()))
    elif cmd == "count-stale":
        # Ждущих дольше 23 ч (скоро истекут) — для verify.sh.
        print(sum(1 for r in l1.pending_list()
                  if time.time() - time.mktime(time.strptime(r["created_at"], "%Y-%m-%d %H:%M:%S")) > 23 * 3600))
    elif cmd == "show" and len(args) == 2:
        pid = int(args[1])
        r = l1.pending_get(pid)
        if r is None:
            sys.exit(f"нет записи #{pid}")
        # Не приписывать заявке ID до фактического решения. Для legacy
        # предварительные ID события не доказывают публикацию.
        job = l1.approval_job(pid) if r["status"] == "approved" else None
        original_event, original_ledger = r.pop("event_json"), r.pop("ledger_json")
        r["event"] = json.loads(job["event_json"] if job else original_event)
        r["ledger"] = json.loads(job["ledger_json"] if job else original_ledger)
        r["delivery"] = job["state"] if job else None
        if job:
            r.update(batch_id=job["batch_id"], correlation_id=job["correlation_id"],
                     delivery_updated_at=job["updated_at"], acked_at=job["acked_at"])
        print(json.dumps(r, ensure_ascii=False, indent=1))
    elif cmd == "approve" and len(args) == 2:
        res = approve_pending(l1, int(args[1]), _publish, lambda: (uuid.uuid4().hex, uuid.uuid4().hex),
                              lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        print(json.dumps(res, ensure_ascii=False))
    elif cmd == "reject" and len(args) >= 3:
        pid = int(args[1])
        n = l1.pending_decide(pid, "rejected", " ".join(args[2:]))
        print(json.dumps({"rejected": n, "id": pid}, ensure_ascii=False))
        return 0 if n else 1
    else:
        sys.exit(__doc__)
    return 0


def main(args):
    logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
    sys.path.insert(0, "/app")
    try:
        import approval
        import l1
    except (ImportError, OSError):
        sys.exit("невозможно загрузить модули approval/l1; проверьте образ MCP")
    if any(getattr(mod, "APPROVAL_CLI_PROTOCOL", None) != APPROVAL_CLI_PROTOCOL for mod in (approval, l1)):
        sys.exit(f"несовместимые CLI и образ MCP: требуется протокол {APPROVAL_CLI_PROTOCOL}")
    try:
        store = l1.L1Store(os.environ.get("SQLITE_PATH", "/data/l1.db"), int(os.environ.get("EMBED_DIM", "1024")))
        return _run(store, approval.approve_pending_v1, args)
    except (sqlite3.Error, OSError):
        sys.exit("локальное хранилище SQLite недоступно; проверьте состояние заявки по pid")
    except (LookupError, ValueError, RuntimeError) as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

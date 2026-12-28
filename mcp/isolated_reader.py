"""Доверенный процесс именованных чтений Personal (I22), без Kafka."""

import os

_ROLES = {"read-mcp": "mcp", "read-enrich": "enrich"}


def main() -> None:
    from common import isolated_ipc
    from common.read_port_lab import ReadPort
    from db import DB

    dimension = int(os.environ.get("EMBED_DIM", "1024"))
    port = ReadPort(DB(), dimension=dimension)

    def dispatch(channel, op, args):
        if type(channel) is not str or channel not in _ROLES:
            raise PermissionError("неизвестный канал чтения")
        return port.call(_ROLES[channel], op, args)

    isolated_ipc.serve(tuple(_ROLES), dispatch)


if __name__ == "__main__":
    import sys
    from pathlib import Path

    # В образе common лежит рядом со скриптом, в дереве исходников — на уровень выше.
    here = Path(__file__).resolve().parent
    if not (here / "common").is_dir():
        sys.path.insert(0, str(here.parent))
    main()
"""CLI for the isolated approval owner's diagnostics and operator channels."""

import json
import sys
from pathlib import Path

if __name__ == "__main__" and Path(__file__).parent.name == "mcp":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import isolated_ipc

_USAGE = "Usage: isolated_cli.py diagnostics summary | operator {show,approve,reject} PID"


def _parse(argv):
    if list(argv) == ["diagnostics", "summary"]:
        return "diagnostics", "summary", {}
    if len(argv) == 3 and argv[0] == "operator" and argv[1] in ("show", "approve", "reject"):
        raw = argv[2]
        if 1 <= len(raw) <= 19 and raw.isascii() and raw.isdecimal():
            pid = int(raw)
            if 0 < pid < 2**63:
                return "operator", argv[1], {"pid": pid}
    raise ValueError("Invalid command")


def main(argv=None):
    try:
        channel, op, args = _parse(sys.argv[1:] if argv is None else argv)
    except ValueError:
        print(_USAGE, file=sys.stderr)
        return 2
    try:
        result = isolated_ipc.Client(channel).call(op, args)
        if channel == "diagnostics" and (
            type(result) is not dict or result.keys() != {"pending", "failures"}
            or any(type(value) is not int or value < 0 for value in result.values())
        ):
            raise ValueError("Invalid diagnostics reply")
        output = json.dumps(result, allow_nan=False)
    except Exception:
        print("Isolated approval request failed; outcome may be unknown", file=sys.stderr)
        return 1
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

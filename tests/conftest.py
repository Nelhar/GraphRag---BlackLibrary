"""Корень репозитория в sys.path: общий код импортируется как common.* (T3.1)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Модули MCP-сервера (agents, auth, toolctx, ...) импортируются по имени, как в
# контейнере (WORKDIR /app). В конец пути — не затеняет pip-пакет mcp.
if str(ROOT / "mcp") not in sys.path:
    sys.path.append(str(ROOT / "mcp"))

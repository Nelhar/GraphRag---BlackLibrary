"""CFG-1: config/agents.yaml валидируется, профили без токена выключены."""
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "mcp"))
_spec = importlib.util.spec_from_file_location("mcp_agents", ROOT / "mcp/agents.py")
agents = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(agents)

ROW = "{token_env: T_%s, scope: %s, approval: %s, trust: %s, share_personal: %s}"


def _write(tmp_path, body):
    p = tmp_path / "agents.yaml"
    p.write_text("agents:\n" + body, encoding="utf-8")
    return str(p)


def test_repo_config_is_valid():
    env = {f: "tok-" + f for f in (
        "GRAPHRAG_MCP_TOKEN", "GRAPHRAG_TOKEN_GEMINI", "GRAPHRAG_TOKEN_CODEX", "GRAPHRAG_TOKEN_CC_LITELLM",
        "GRAPHRAG_TOKEN_CC_DEEPSEEK", "GRAPHRAG_TOKEN_GROK", "GRAPHRAG_TOKEN_LOCAL", "GRAPHRAG_TOKEN_COMPASS")}
    prof = agents.load_profiles(str(ROOT / "config/agents.yaml"), env)
    assert set(prof) == {"claude", "gemini", "codex", "cc-litellm", "cc-deepseek", "grok", "local", "compass"}
    claude = prof["claude"][0]
    assert (claude.scope, claude.approval, claude.trust, claude.share_personal) == ("admin", "client", "high", True)
    assert prof["claude"][1] == "tok-GRAPHRAG_MCP_TOKEN"   # обратная совместимость с .mcp.json
    assert prof["local"][0].scope == "read"
    assert not prof["cc-deepseek"][0].share_personal and not prof["grok"][0].share_personal
    compass = prof["compass"][0]   # Compass: пишет только по клику человека, удалять не может
    assert (compass.scope, compass.approval, compass.trust) == ("write", "client", "high")


def test_missing_token_disables_profile(tmp_path, caplog):
    path = _write(tmp_path, "  a1: " + ROW % ("A", "read", "queue", "low", "true") + "\n"
                            "  b1: " + ROW % ("B", "admin", "client", "high", "true") + "\n")
    prof = agents.load_profiles(path, {"T_B": "x"})
    assert list(prof) == ["b1"]
    assert "a1" in caplog.text and "T_A" in caplog.text
    assert agents.configured(path, {"T_B": "x"}) == {"a1": False, "b1": True}


@pytest.mark.parametrize("row,msg", [
    (ROW % ("A", "superuser", "queue", "low", "true"), "scope"),
    (ROW % ("A", "read", "auto", "low", "true"), "approval"),
    (ROW % ("A", "read", "queue", "max", "true"), "trust"),
    (ROW % ("A", "read", "queue", "low", "yes please"), "share_personal"),
    ("{token_env: T_A, scope: read}", "поля"),
])
def test_invalid_profile_refuses(tmp_path, row, msg):
    with pytest.raises(ValueError, match=msg):
        agents.load_profiles(_write(tmp_path, "  a1: " + row + "\n"), {"T_A": "x"})


def test_bad_name_and_shared_token(tmp_path):
    with pytest.raises(ValueError, match="имя"):
        agents.load_profiles(_write(tmp_path, "  Bad_Name: " + ROW % ("A", "read", "queue", "low", "true") + "\n"), {})
    path = _write(tmp_path, "  a1: " + ROW % ("A", "read", "queue", "low", "true") + "\n"
                            "  b1: " + ROW % ("B", "read", "queue", "low", "true") + "\n")
    with pytest.raises(ValueError, match="тот же токен"):
        agents.load_profiles(path, {"T_A": "same", "T_B": "same"})


def test_scope_order():
    a = agents.Agent("x1", "write", "queue", "medium", True)
    assert a.allows("read") and a.allows("write") and not a.allows("admin")

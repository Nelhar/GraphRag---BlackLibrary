"""CMN-1: формат имени агента и типа связи."""
from common.provenance import SYSTEM_AGENTS, is_agent_name, is_rel_type


def test_agent_names():
    for ok in ("claude", "cc-deepseek", "gemini", "local", *SYSTEM_AGENTS):
        assert is_agent_name(ok), ok
    for bad in ("", "a", "Claude", "1abc", "cc_deepseek", "x" * 33, None, "агент"):
        assert not is_agent_name(bad), bad


def test_rel_types():
    for ok in ("MENTIONS", "DERIVED_FROM", "PART_OF", "SIMILAR_TO", "A1"):
        assert is_rel_type(ok), ok
    for bad in ("", "M", "mentions", "хрень; DROP", "A B", "A-B", "1ABC", "X" * 42, None):
        assert not is_rel_type(bad), bad

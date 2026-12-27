"""A6: ответчик не обрабатывает запросы, которые оркестратор уже перестал ждать."""
import calendar
import sys
import time
from pathlib import Path

WORKERS = Path(__file__).resolve().parent.parent / "workers"
sys.path.insert(0, str(WORKERS))
try:
    from query_responder import is_expired
finally:
    sys.path.remove(str(WORKERS))

T0 = calendar.timegm(time.strptime("2026-09-25T20:00:00Z", "%Y-%m-%dT%H:%M:%SZ"))
EV = {"ts": "2026-09-25T20:00:00Z", "deadline_ms": 8000}


def test_fresh_not_expired():
    assert not is_expired(EV, now=T0 + 5)


def test_within_slack_not_expired():
    # ts секундной точности: запас 1 с сверх дедлайна
    assert not is_expired(EV, now=T0 + 8.9)


def test_past_deadline_expired():
    assert is_expired(EV, now=T0 + 9.5)


def test_minute_old_expired():
    assert is_expired(EV, now=T0 + 60)


def test_missing_or_bad_ts_not_expired():
    assert not is_expired({"deadline_ms": 8000}, now=T0 + 3600)
    assert not is_expired({"ts": "вчера", "deadline_ms": 8000}, now=T0 + 3600)
    assert not is_expired({"ts": EV["ts"]}, now=T0 + 3600)  # без дедлайна

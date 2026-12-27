"""Dry-run флагов качества: сколько чанков попадёт в каждый класс, по источникам,
с примерами. Только чтение.

    docker compose exec -T -w /app mcp python - < scripts/quality_dryrun.py
"""
import collections
import logging
logging.disable(logging.CRITICAL)
from common.quality import classify  # noqa: E402
from db import DB  # noqa: E402

rows = DB().ch.query("SELECT chunk_id, title, chunk_index, text FROM graphrag.chunks FINAL").result_rows
by_cls = collections.Counter()
by_src = collections.defaultdict(collections.Counter)
examples = collections.defaultdict(list)
for cid, title, idx, text in rows:
    c = classify(text)
    by_cls[c] += 1
    by_src[title][c] += 1
    if c != "ok" and len(examples[c]) < 4:
        examples[c].append(f"{cid[:8]} §{idx} {title[:28]} | {' '.join(text.split())[:150]}")
print("ВСЕГО", len(rows), dict(by_cls))
print("\nПО ИСТОЧНИКАМ (не ok):")
for t, c in sorted(by_src.items(), key=lambda x: -sum(v for k, v in x[1].items() if k != "ok")):
    bad = {k: v for k, v in c.items() if k != "ok"}
    if bad:
        print(f"  {t[:50]:50} всего {sum(c.values()):5}  {bad}")
for c, ex in examples.items():
    print(f"\n== {c}")
    for e in ex:
        print("  ", e)

"""BL-02: SHA-256 over sorted raw Git paths and blob digests, never checkout bytes."""
import argparse
import hashlib
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=ROOT)


def snapshot(revision, excluded):
    commit = git("rev-parse", "--verify", "--end-of-options", revision + "^{commit}").strip()
    entries = {}
    for row in git("ls-tree", "-rz", commit.decode("ascii")).split(b"\0"):
        if not row:
            continue
        meta, name = row.split(b"\t", 1)
        mode, kind, oid = meta.split()
        if kind != b"blob" or mode not in (b"100644", b"100755"):
            raise ValueError(f"unsupported tree entry: {name!r}")
        entries[name] = oid.decode("ascii")
    missing = excluded.difference(entries)
    if missing:
        raise ValueError(f"unknown exclusion: {sorted(missing)!r}")
    paths = sorted(entries.keys() - excluded)
    total = hashlib.sha256()
    hashes = {}
    for name in paths:
        oid = entries[name]
        if oid not in hashes:
            hashes[oid] = hashlib.sha256(git("cat-file", "blob", oid)).digest()
        total.update(name + b"\0" + hashes[oid])
    return len(paths), total.hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("commit")
    parser.add_argument("--exclude", action="append", default=[], help="exact UTF-8 repository path")
    args = parser.parse_args()
    try:
        print(*snapshot(args.commit, {name.encode("utf-8") for name in args.exclude}))
    except (ValueError, subprocess.CalledProcessError, OSError) as exc:
        parser.error(str(exc))

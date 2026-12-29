"""BL-02: SHA-256 over sorted raw Git paths and blob digests, never checkout bytes."""
import argparse
import hashlib
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def git(*args):
    return subprocess.check_output(["git", "--no-replace-objects", *args], cwd=ROOT)


def i22_input(name):
    return (name.startswith((b"common/", b"mcp/", b"workers/", b"scripts/", b"tests/",
                             b"deploy/", b"kafka/", b"Dockerfile"))
            or name.endswith((b".yaml", b".yml")) or name in (b"constraints.txt", b".dockerignore"))


def blob_digests(revision, excluded, *, i22=False):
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
    hashes = {}
    for name in paths:
        if i22 and not i22_input(name):
            continue
        oid = entries[name]
        if oid not in hashes:
            hashes[oid] = hashlib.sha256(git("cat-file", "blob", oid)).digest()
        yield name, hashes[oid]


def snapshot(revision, excluded):
    total = hashlib.sha256()
    count = 0
    for name, digest in blob_digests(revision, excluded):
        total.update(name + b"\0" + digest)
        count += 1
    return count, total.hexdigest()


def i22_manifest(revision):
    lines = []
    for name, digest in blob_digests(revision, set(), i22=True):
        if any(c in name for c in (b"\n", b"\r", b"\\")):
            raise ValueError(f"unsupported manifest path: {name!r}")
        lines.append(digest.hex().encode("ascii") + b"  " + name + b"\n")
    if not lines:
        raise ValueError("empty I22 input set")
    return b"".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("commit")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--exclude", action="append", default=[], help="exact UTF-8 repository path")
    mode.add_argument("--i22-manifest", action="store_true", help="list I22 input hashes and paths, LF only")
    args = parser.parse_args()
    try:
        if args.i22_manifest:
            sys.stdout.buffer.write(i22_manifest(args.commit))
        else:
            print(*snapshot(args.commit, {name.encode("utf-8") for name in args.exclude}))
    except (ValueError, subprocess.CalledProcessError, OSError) as exc:
        parser.error(str(exc))

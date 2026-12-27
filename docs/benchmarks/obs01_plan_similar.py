"""OBS-01: time only plan_similar on a fixed, synthetic corpus."""

import argparse
import ast
import hashlib
import json
import os
import platform
import re
import statistics
import subprocess
from pathlib import Path
from time import perf_counter_ns


SOURCE = "scripts/enrich_graph.py"
SIZES = (256, 1024, 2048)
DIM, SOURCES, SEED, REPEATS = 1024, 4, 42, 5
DEFINITIONS = {"plan_similar", "_norm", "_best_cross", "_quantiles"}
CONSTANTS = {
    "ENTITY_SIM", "CHUNK_SIM", "CHUNK_SIM_MAX", "CHUNK_SIM_TOP",
    "MIN_CHUNK_CHARS", "BOILERPLATE",
}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def load_plan(np, revision):
    # Execute only the unchanged calculation and its dependencies, not the service CLI/imports.
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ, GIT_NO_LAZY_FETCH="1")
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", revision + "^{commit}"], cwd=root, env=env,
    ).decode("ascii").strip()
    raw = subprocess.check_output(["git", "show", f"{commit}:{SOURCE}"], cwd=root, env=env)
    source = raw.decode("utf-8").replace("\r\n", "\n")
    nodes = {}
    for node in ast.parse(source, filename=SOURCE).body:
        if isinstance(node, ast.FunctionDef) and node.name in DEFINITIONS:
            nodes[node.name] = node
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id in CONSTANTS:
                nodes[target.id] = node
    if nodes.keys() != DEFINITIONS | CONSTANTS:
        raise ValueError(f"Unexpected plan_similar source layout at {commit}")
    namespace = {"np": np, "re": re}
    exec(compile(ast.Module(list(nodes.values()), type_ignores=[]), SOURCE, "exec"), namespace)
    function_text = ast.get_source_segment(source, nodes["plan_similar"])
    return namespace["plan_similar"], commit, hashlib.sha256(function_text.encode("utf-8")).hexdigest()


def corpus(np, size):
    vectors = np.random.default_rng(SEED).standard_normal((size, DIM), dtype=np.float32)
    chunks = [dict(chunk_id=f"chunk-{i:04d}", source_id=f"source-{i % SOURCES}",
                   text="synthetic passage " * 16, quality="ok", embedding=vector)
              for i, vector in enumerate(vectors)]
    return {}, chunks, [], np.empty((0, 0), dtype=np.float32)


def input_digest(args):
    target, chunks, entities, ent_mat = args
    rows = [{k: v for k, v in chunk.items() if k != "embedding"} for chunk in chunks]
    digest = hashlib.sha256(canonical([target, rows, entities, ent_mat.shape, "<f4", DIM, []]))
    for chunk in chunks:
        digest.update(chunk["embedding"].astype("<f4", copy=False).tobytes())
    digest.update(ent_mat.astype("<f4", copy=False).tobytes())
    return digest.hexdigest()


def output_digest(result):
    edges, ent_sims, n_chunk, ent_q, chunk_q = result
    return hashlib.sha256(canonical([sorted(edges.items()), ent_sims, n_chunk, ent_q, chunk_q])).hexdigest()


def measure(np, plan, size):
    args = corpus(np, size)
    fingerprint = input_digest(args)
    warm = plan(*args)
    expected = output_digest(warm)
    samples = []
    for _ in range(REPEATS):
        start = perf_counter_ns()
        result = plan(*args)
        elapsed = perf_counter_ns() - start
        samples.append(elapsed)
        if output_digest(result) != expected:
            raise RuntimeError(f"Result changed for {size} chunks")
        del result
    if input_digest(args) != fingerprint or input_digest(corpus(np, size)) != fingerprint:
        raise RuntimeError(f"Input changed for {size} chunks")
    return dict(chunks=size, input_sha256=fingerprint, output_sha256=expected,
                chunk_edges=warm[2], best_cross_chunk_quantiles=warm[4], samples_ns=samples,
                median_ns=statistics.median(samples), min_ns=min(samples), max_ns=max(samples), errors=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision", help="local Git commit hash containing the function")
    revision = parser.parse_args().revision
    if not re.fullmatch(r"[0-9a-f]{7,40}", revision):
        parser.error("revision must be a lowercase Git commit hash (7–40 hex digits)")
    os.environ["OPENBLAS_NUM_THREADS"] = "1"
    import numpy as np

    plan, commit, function_digest = load_plan(np, revision)
    blas = np.__config__.CONFIG["Build Dependencies"]["blas"]
    print(json.dumps(dict(commit=commit, function_sha256=function_digest,
                          python=platform.python_version(), numpy=np.__version__,
                          os=platform.platform(), machine=platform.machine(),
                          blas=blas["name"], blas_version=blas["version"], openblas_num_threads=1,
                          seed=SEED, dimensions=DIM, sources=SOURCES, warmup=1,
                          runs=[measure(np, plan, size) for size in SIZES]), indent=2))


if __name__ == "__main__":
    main()

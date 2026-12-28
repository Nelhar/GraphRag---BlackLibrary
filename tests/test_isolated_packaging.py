"""I22-01/04: статический контракт поставки; ничего не собираем и не запускаем."""

import ast
import fnmatch
import json
import posixpath
import re
import shlex
import sys
from pathlib import Path, PurePosixPath

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]
DOCKER = "deploy/Dockerfile"
ENTRY = {
    "mcp": "mcp/server.py", "enrich": "workers/worker_enrich.py",
    "reader": "mcp/isolated_reader.py", "approve": "mcp/isolated_approval_service.py",
    "cli": "mcp/isolated_cli.py", "inject": "scripts/inject.py",
    "neo4j": "workers/worker_neo4j.py", "clickhouse": "workers/worker_clickhouse.py",
}
PACKAGE = {"yaml": "pyyaml", "sqlite_vec": "sqlite-vec", "clickhouse_connect": "clickhouse-connect",
           "confluent_kafka": "confluent-kafka"}
# Эти библиотеки устанавливают указанные в штатных requirements прямые зависимости.
TRANSITIVE = {"anyio": "mcp", "pydantic": "mcp", "urllib3": "clickhouse-connect"}
# Независимая матрица ролей: случайный импорт драйвера не даёт стадии права установить его.
ROLE_PACKAGES = {
    "mcp": {"confluent-kafka"}, "enrich": {"confluent-kafka"},
    "reader": {"neo4j", "clickhouse-connect"}, "approve": {"sqlite-vec", "confluent-kafka"},
    "cli": set(), "inject": {"confluent-kafka"},
    "neo4j": {"neo4j", "confluent-kafka"}, "clickhouse": {"clickhouse-connect", "confluent-kafka"},
}
ROLE_DEPENDENCIES = set().union(*ROLE_PACKAGES.values())
LINUX_312 = {"sys_platform": "linux", "os_name": "posix", "platform_system": "Linux",
             "python_version": "3.12", "python_full_version": "3.12.0"}


def _text(path):
    return (ROOT / path).read_text(encoding="utf-8")


def _artifact(path):
    assert (ROOT / path).is_file(), f"неполный кандидат: нет {path}"
    return _text(path)


def _instructions(text):
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    for line in re.sub(r"\\\n[ \t]*", " ", text).splitlines():
        if line.strip():
            op, args = line.strip().split(maxsplit=1)
            yield op.upper(), args


def _docker(text):
    """Только объявленные стадии; не интерпретируем сборку Docker."""
    stages = {}
    for op, args in _instructions(text):
        if op == "FROM":
            image, as_, stage = args.split()
            assert as_.lower() == "as" and stage not in stages, f"некорректная стадия: {args}"
            stages[stage] = (image, [])
        else:
            assert stages, f"{op} вне стадии"
            stages[stage][1].append((op, args))
    return stages


def _root_source(src):
    return (bool(re.fullmatch(r"(?:common|mcp|workers)/[a-zA-Z0-9_]+\.py", src))
            or src in {"constraints.txt", "scripts/inject.py"}
            or src in {f"deploy/requirements-{stage}.txt" for stage in ENTRY}
            or src in {"workers/requirements-neo4j.txt", "workers/requirements-clickhouse.txt"})


def _copies(instructions):
    """COPY выделенных файлов, common/ и именованного контекста tokenizer."""
    files, tokenizer = {}, []
    for op, args in instructions:
        if op != "COPY":
            continue
        flags = {}
        while args.startswith("--"):
            flag, args = args.split(maxsplit=1)
            key, value = flag.split("=", 1)
            assert key in {"--from", "--chown", "--chmod"} and key not in flags, flag
            flags[key] = value
        *sources, dest = json.loads(args) if args.startswith("[") else shlex.split(args)
        assert sources, f"COPY без источников: {args}"
        dest_dir = dest.endswith("/") or dest in {".", "/app", "./"}
        target = posixpath.normpath(posixpath.join("/app", dest))
        if "--from" in flags:
            assert flags["--from"] == "tokenizer", "COPY: допустим только отдельный контекст tokenizer"
            tokenizer.append((sources, target, dest_dir))
            continue
        assert target == "/app" or target.startswith("/app/"), f"COPY вне /app: {dest}"
        assert len(sources) == 1 or dest_dir, f"COPY: несколько источников требуют каталог: {args}"
        for src in sources:
            src = src.removeprefix("./").rstrip("/")
            if src == "common":
                assert target == "/app/common", "COPY common/ должен сохранять пакет /app/common"
                files.update({f"/app/common/{p.name}": f"common/{p.name}" for p in (ROOT / "common").glob("*.py")})
            else:
                assert _root_source(src), f"COPY запрещённого источника: {src}"
                assert (ROOT / src).is_file(), f"COPY источник не существует: {src}"
                path = posixpath.join(target, PurePosixPath(src).name) if dest_dir else target
                assert path not in files, f"COPY перезаписывает {path}"
                files[path] = src
    return files, tokenizer


def _entry_path(stage):
    src = ENTRY[stage]
    return "/app/" + (src if stage == "inject" else PurePosixPath(src).name)


def _source_tree(src):
    return ast.parse(_text(src), filename=src)


def _isolated_constant(node, is_entry):
    if isinstance(node, ast.Name) and node.id in {"_ISOLATED", "TYPE_CHECKING"}:
        return node.id == "_ISOLATED"
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        value = _isolated_constant(node.operand, is_entry)
        return None if value is None else not value
    if ast.unparse(node) == "__name__ == '__main__'":
        return is_entry
    return None


def _imports(tree, *, is_entry):
    # Различаем только текущие ветки isolated/legacy и ранний выход из legacy-драйвера.
    def walk(node):
        if isinstance(node, ast.Import):
            yield from (name.name for name in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "относительные импорты не входят в контракт плоских точек входа"
            yield from (f"common.{name.name}" for name in node.names) if node.module == "common" else (node.module,)
        else:
            for _, value in ast.iter_fields(node):
                if isinstance(value, ast.AST):
                    yield from walk(value)
                elif isinstance(value, list):
                    for child in value:
                        if not isinstance(child, ast.AST):
                            continue
                        if isinstance(child, ast.If) and (mode := _isolated_constant(child.test, is_entry)) is not None:
                            branch = child.body if mode else child.orelse
                            yield from walk(ast.Module(body=branch, type_ignores=[]))
                            if branch and isinstance(branch[-1], (ast.Return, ast.Raise)):
                                break
                        else:
                            yield from walk(child)
                        if isinstance(child, (ast.Return, ast.Raise)):
                            break

    yield from walk(tree)


def _import_closure(stage):
    local = {p.stem: f"{directory}/{p.name}" for directory in ("mcp", "workers")
             for p in (ROOT / directory).glob("*.py")}
    todo, paths, packages = [(_entry_path(stage), ENTRY[stage])], {}, set()
    while todo:
        dest, src = todo.pop()
        if dest in paths:
            assert paths[dest] == src, f"{stage}: конфликт модулей в {dest}"
            continue
        paths[dest] = src
        for name in _imports(_source_tree(src), is_entry=src == ENTRY[stage]):
            top = name.split(".")[0]
            if top == "common":
                todo.append(("/app/common/__init__.py", "common/__init__.py"))
                target = name.split(".")[1]
                todo.append((f"/app/common/{target}.py", f"common/{target}.py"))
            elif top in local:
                todo.append((f"/app/{top}.py", local[top]))
            elif top not in sys.stdlib_module_names:
                packages.add(PACKAGE.get(top, canonicalize_name(top)))
    return paths, packages


def _install_args(args):
    words = shlex.split(args)
    start = next((i for i, word in enumerate(words) if not word.startswith("--")), len(words))
    command, buildkit = words[start:], words[:start]
    assert command[:2] == ["pip", "install"] or command[:4] == ["python", "-m", "pip", "install"], args
    tail = command[2:] if command[0] == "pip" else command[4:]
    values, switches = {}, set()
    flags = {"-c": "constraint", "--constraint": "constraint", "-r": "requirement",
             "--requirement": "requirement", "--find-links": "find-links"}
    while tail:
        word = tail.pop(0)
        flag, equals, value = word.partition("=")
        if flag in flags:
            key = flags[flag]
            assert key not in values and (equals or tail), f"некорректный аргумент pip: {word}"
            values[key] = value if equals else tail.pop(0)
        else:
            assert word in {"--no-index", "--no-cache-dir", "--disable-pip-version-check", "--only-binary=:all:"}, (
                f"неразрешённый аргумент pip: {word}"
            )
            switches.add(word)
    return buildkit, values, switches


def _assert_offline(args):
    buildkit, values, switches = _install_args(args)
    mounts = [w.removeprefix("--mount=") for w in buildkit if w.startswith("--mount=")]
    assert "--network=none" in buildkit and len(buildkit) == 2 and len(mounts) == 1, (
        "pip: нужен RUN --network=none с одним mount из wheelhouse"
    )
    mount = dict((item.split("=", 1) if "=" in item else (item, "")) for item in mounts[0].split(","))
    assert {k: mount.get(k) for k in ("type", "from", "target")} == {
        "type": "bind", "from": "wheelhouse", "target": "/wheels"
    } and mount.keys() <= {"type", "from", "target", "source", "ro", "readonly"}, "pip: не локальный wheelhouse"
    assert "--no-index" in switches and values.get("find-links", "").rstrip("/") == "/wheels", (
        "pip: нужны --no-index и --find-links=/wheels"
    )


def _requirements(text):
    return [Requirement(line) for raw in text.splitlines() if (line := raw.split("#", 1)[0].strip())]


def _requested(stage, args, files):
    _, values, _ = _install_args(args)
    for flag in ("constraint", "requirement"):
        assert flag in values, f"{stage}: pip не получил {'-c' if flag == 'constraint' else '-r'}"
    resolve = lambda value: files.get(posixpath.normpath(posixpath.join("/app", value)))
    assert resolve(values["constraint"]) == "constraints.txt", f"{stage}: pip не применяет constraints.txt"
    source = resolve(values["requirement"])
    allowed = {f"deploy/requirements-{stage}.txt"}
    if stage in {"neo4j", "clickhouse"}:
        allowed.add(f"workers/requirements-{stage}.txt")
    assert source in allowed, f"{stage}: pip -r не указывает на скопированный список стадии"
    requirements = _requirements(_artifact(source))
    constraints = _requirements(_artifact("constraints.txt"))
    assert not any(req.url for req in requirements + constraints), f"{stage}: ссылка вместо локального wheelhouse"
    packages = {canonicalize_name(req.name) for req in requirements
                if req.marker is None or req.marker.evaluate(environment=LINUX_312)}
    pins = {canonicalize_name(req.name) for req in constraints
            if any(spec.operator == "==" and "*" not in spec.version for spec in req.specifier)
            and (req.marker is None or req.marker.evaluate(environment=LINUX_312))}
    assert packages <= pins, f"{stage}: нет пинов constraints для {sorted(packages - pins)}"
    return packages


def _assert_packages(stage, requested, required):
    allowed = ROLE_PACKAGES[stage]
    extra = ((requested | required) & ROLE_DEPENDENCIES) - allowed
    assert not extra, f"{stage}: лишние драйверы/Kafka: {sorted(extra)}"
    missing = {pkg for pkg in (required | allowed) - requested if TRANSITIVE.get(pkg) not in requested}
    assert not missing, f"{stage}: pip -r не запрашивает зависимости импортов: {sorted(missing)}"


@pytest.fixture(params=ENTRY)
def image(request):
    stage = request.param
    stages = _docker(_artifact(DOCKER))
    assert stage in stages and "base" in stages, f"нет стадии {stage} или base"
    return stage, stages["base"][1] + stages[stage][1]


def test_stage_layout():
    stages = _docker(_artifact(DOCKER))
    assert set(stages) == {"base", *ENTRY} and next(iter(stages)) == "base"
    assert stages["base"][0] == "python:3.12-slim"
    base = stages["base"][1]
    assert [(op, args) for op, args in base if op == "WORKDIR"] == [("WORKDIR", "/app")]
    copied, external = _copies(base)
    assert "/app/constraints.txt" in copied and "/app/common/__init__.py" in copied
    assert not external and all(src == "constraints.txt" or src.startswith("common/") for src in copied.values())
    assert not any(op == "RUN" for op, _ in base), "base не устанавливает пакеты"
    for stage, (parent, instructions) in stages.items():
        assert parent == ("python:3.12-slim" if stage == "base" else "base")
        assert all(op in {"WORKDIR", "COPY", "RUN", "CMD", "ENTRYPOINT", "ENV", "LABEL", "USER", "EXPOSE"}
                   and (op != "WORKDIR" or posixpath.normpath(args) == "/app") for op, args in instructions), stage


def _assert_entry(stage, files):
    expected, _ = _import_closure(stage)
    assert any(isinstance(node, ast.If) and ast.unparse(node.test) == "__name__ == '__main__'"
               and any(isinstance(call, ast.Call) for statement in node.body for call in ast.walk(statement))
               for node in _source_tree(ENTRY[stage]).body), f"{stage}: отсутствует точка входа Python"
    missing = [f"{dest} <- {src}" for dest, src in expected.items() if files.get(dest) != src]
    assert not missing, f"{stage}: COPY не покрывает вход и импорты BL_PERSONAL_ISOLATED=1: {sorted(missing)}"
    # Не заносим чужие входы/утилиты в ступени обслуживания и публикации.
    unexpected = {dest for dest, src in files.items() if src.endswith(".py") and not src.startswith("common/")
                  and dest not in expected}
    assert not unexpected, f"{stage}: лишние точки входа/модули: {sorted(unexpected)}"


def test_copied_entrypoint_and_isolated_imports(image):
    stage, instructions = image
    files, tokenizer = _copies(instructions)
    assert stage == "mcp" or not tokenizer, f"{stage}: кеш MCP не нужен"
    _assert_entry(stage, files)


def test_inject_copy_must_keep_scripts_path():
    base = "COPY common/ ./common/\n"
    good, _ = _copies(_instructions(base + 'COPY ["scripts/inject.py", "./scripts/"]'))
    flat, _ = _copies(_instructions(base + "COPY scripts/inject.py ./"))
    _assert_entry("inject", good)
    with pytest.raises(AssertionError, match="/app/scripts/inject.py"):
        _assert_entry("inject", flat)


def test_pip_requests_the_imported_packages(image):
    stage, instructions = image
    files, _ = _copies(instructions)
    installs = [args for op, args in instructions if op == "RUN" and re.search(r"\bpip install\b", args)]
    _, required = _import_closure(stage)
    if stage == "cli":
        assert not required and not installs, "cli не устанавливает внешние зависимости"
    else:
        assert len(installs) == 1, f"{stage}: нужен один pip install"
        _assert_packages(stage, _requested(stage, installs[0], files), required)


def test_installation_is_bound_to_local_wheelhouse(image):
    stage, instructions = image
    runs = [args for op, args in instructions if op == "RUN"]
    if stage == "cli":
        assert not runs, "cli не требует RUN для сборки"
    else:
        assert len(runs) == 1, f"{stage}: только одна автономная установка"
        _assert_offline(runs[0])


def test_mcp_uses_prepared_cl100k_base():
    instructions = _docker(_artifact(DOCKER))["mcp"][1]
    _, cache = _copies(instructions)
    env = [re.fullmatch(r"TIKTOKEN_CACHE_DIR(?:=|\s+)(\S+)", args) for op, args in instructions if op == "ENV"]
    dirs = [m[1].strip("\"'") for m in env if m]
    assert len(dirs) == 1 and dirs[0].startswith("/"), "mcp: нужен TIKTOKEN_CACHE_DIR в образе"
    assert len(cache) == 1, "mcp: cl100k_base нужен из контекста tokenizer, не через RUN get_encoding"
    sources, target, target_dir = cache[0]
    # Имя кеша tiktoken для официального cl100k_base. Можно копировать готовый каталог целиком.
    cache_key = "9b5ad71b2ce5302211f9c61530b329a4922fc6a4"
    assert len(sources) == 1, "mcp: COPY одного словаря или выделенного каталога"
    src = sources[0]
    name = PurePosixPath(src).name
    cache_dir = posixpath.normpath(dirs[0])
    assert ((target == cache_dir and (src.endswith("/") or src == "." or (name == cache_key and target_dir)))
            or (not target_dir and target == posixpath.join(cache_dir, cache_key)
                and name in {cache_key, "cl100k_base.tiktoken"})), (
        "mcp: COPY tokenizer должен заполнить TIKTOKEN_CACHE_DIR правильным именем кеша"
    )
    chunking = _source_tree("mcp/chunking.py")
    assert any(isinstance(node, ast.Call) and ast.unparse(node.func) == "tiktoken.get_encoding"
               and node.args and isinstance(node.args[0], ast.Constant) and node.args[0].value == "cl100k_base"
               for node in ast.walk(chunking)), "сверьте кеш со словарём, который запрашивает chunking.py"


def _ignore_rules(text):
    roots = {"common", "mcp", "workers", "scripts", "deploy"}
    raw = [line.strip() for line in text.splitlines() if line.strip() and not line.lstrip().startswith("#")]
    rules = [posixpath.normpath(line.removeprefix("!").lstrip("/")) for line in raw]
    assert raw and raw[0] == "**", "контекст сборки должен исключать всё по умолчанию (** первым)"
    for i, pattern in enumerate(rules):
        if not raw[i].startswith("!"):
            continue
        if pattern in roots:
            assert (i + 1 < len(rules) and not raw[i + 1].startswith("!")
                    and rules[i + 1] in {f"{pattern}/*", f"{pattern}/**"}), (
                f"контекст: !{pattern}/ открывает и дочерние файлы, сначала исключите их явно"
            )
        else:
            assert _root_source(pattern) or pattern in {
                "common/*.py", "mcp/*.py", "workers/*.py", "deploy/requirements-*.txt"
            }, "контекст: исключение из deny-by-default не является разрешённым исходником"
    return list(zip((line.startswith("!") for line in raw), rules))


def _glob_parts(pattern, path):
    if not pattern:
        return not path
    if pattern[0] == "**":
        return any(_glob_parts(pattern[1:], path[i:]) for i in range(len(path) + 1))
    return bool(path and fnmatch.fnmatchcase(path[0], pattern[0]) and _glob_parts(pattern[1:], path[1:]))


def _included(rules, path):
    # Для используемого подмножества glob: последнее совпадение с файлом или его предком.
    parts = path.split("/")
    included = True
    for allow, pattern in rules:
        if any(_glob_parts(pattern.split("/"), parts[:i]) for i in range(1, len(parts) + 1)):
            included = allow
    return included


CONTEXT_PROBES = {
    ".env", ".env.local", "mcp/.env.py", "workers/.env.production", "scripts/.env",
    "root.key", "common/private.pem", "workers/node.p12", "mcp/credentials.json", "deploy/pki/key.pem",
    "config/agents.yaml", "deploy/agents.yaml", "deploy/neo4j.cypher", "deploy/clickhouse.ddl",
    "scripts/data/graph_v2.yaml", "packs/synthetic.yaml", "data/l1.db", "wheelhouse/example.whl",
    "tests/test_isolated_packaging.py", "common/__pycache__/ids.pyc",
}


def _assert_context(rules, sources):
    leaks = {path for path in CONTEXT_PROBES if _included(rules, path)}
    assert not leaks, f"контекст пропускает конфиги/данные/ключи: {sorted(leaks)}"
    missing = {src for src in sources if not _included(rules, src)}
    assert not missing, f"контекст исключает источники COPY: {sorted(missing)}"


def test_context_whitelists_copy_sources_without_configs_keys_or_env():
    rules = _ignore_rules(_artifact("deploy/Dockerfile.dockerignore"))
    stages = _docker(_artifact(DOCKER))
    sources = {src for _, instructions in stages.values() for src in _copies(instructions)[0].values()}
    _assert_context(rules, sources)


def _assert_profiles(path, text):
    from agents import load_profiles
    from yaml import SafeLoader, YAMLError, compose, safe_load
    from yaml.nodes import MappingNode

    def unique_keys(node, depth):
        if depth and isinstance(node, MappingNode):
            keys = [key.value for key, _ in node.value if key.tag == "tag:yaml.org,2002:str"]
            return (len(keys) == len(set(keys)) == len(node.value)
                    and all(unique_keys(val, depth - 1) for _, val in node.value))
        return True

    try:
        doc = safe_load(text)
        unique = unique_keys(compose(text, Loader=SafeLoader), 3)
    except YAMLError:
        pytest.fail("agents.yaml: некорректный YAML", pytrace=False)
    if not unique:
        pytest.fail("agents.yaml: повторяющиеся или нестроковые ключи")
    names = {"viewer": "read", "editor": "write", "admin": "admin"}
    token_vars = {name: f"I22_TOKEN_{name.upper()}" for name in names}
    if not isinstance(doc, dict) or set(doc) != {"agents"} or not isinstance(doc["agents"], dict):
        pytest.fail("agents.yaml: ожидается только раздел agents")
    if set(doc["agents"]) != names.keys() or any(not isinstance(p, dict) or p.get("token_env") != token_vars[name]
                                                  for name, p in doc["agents"].items()):
        pytest.fail("agents.yaml: только viewer/editor/admin и их имена I22_TOKEN_*, без значений")
    env = {var: f"synthetic-only-{name}" for name, var in token_vars.items()}
    try:
        profiles = load_profiles(str(ROOT / path), env)
        inactive = load_profiles(str(ROOT / path), {})
    except ValueError:
        pytest.fail("agents.yaml: agents.load_profiles отклонил объявленные поля", pytrace=False)
    assert set(profiles) == names.keys() and not inactive
    for name, (agent, token) in profiles.items():
        assert (agent.name, agent.scope, token) == (name, names[name], env[token_vars[name]])
        if name == "viewer":
            assert not agent.share_personal
        else:
            assert agent.approval == "queue"


def test_packaged_profiles_load_with_synthetic_tokens():
    path = "deploy/agents.yaml"
    _assert_profiles(path, _artifact(path))


def test_profiles_control_rejects_plain_token_without_changing_permissions(monkeypatch):
    from io import StringIO

    import agents

    text = """agents:
  viewer: {token_env: I22_TOKEN_VIEWER, scope: read, approval: client, trust: low, share_personal: false}
  editor: {token_env: I22_TOKEN_EDITOR, scope: write, approval: queue, trust: medium, share_personal: false}
  admin: {token_env: I22_TOKEN_ADMIN, scope: admin, approval: queue, trust: high, share_personal: false}
"""
    monkeypatch.setattr(agents, "open", lambda *_args, **_kwargs: StringIO(text), raising=False)
    _assert_profiles("deploy/agents.yaml", text)
    with pytest.raises(pytest.fail.Exception, match="имена I22_TOKEN"):
        _assert_profiles("deploy/agents.yaml", text.replace("I22_TOKEN_EDITOR", "synthetic-literal"))


DDL = {"deploy/neo4j.cypher": "CYPHER", "deploy/clickhouse.ddl": "SQL"}
DDL_TOKEN = re.compile(r"//[^\n]*|--[^\n]*|/\*[\s\S]*?\*/|'(?:''|[^'])*'|`[^`]*`|[\w.]+|[^\s]")


def _ddl_statements(text):
    statements, current = [], []
    for token in DDL_TOKEN.findall(text):
        if token.startswith(("//", "--", "/*")):
            continue
        if token == ";":
            if current:
                statements.append(tuple(current))
                current = []
        else:
            current.append(token)
    assert not current, "DDL: отсутствие завершающей ';'"
    return statements


def _fresh_schema(marker):
    script = _text("scripts/init_schemas.sh")
    ddl = script.split(f"<<{marker}\n", 1)[1].split(f"\n{marker}\n", 1)[0]
    statements = _ddl_statements(ddl.replace(r"\`", "`").replace("$DIM", "1024"))
    # Старые установки обновляются ALTER, но пустая схема получает все колонки в CREATE.
    return [s for s in statements if s[0] != "ALTER"]


def _assert_fresh_schema(marker, text):
    actual = _ddl_statements(text)
    expected = _fresh_schema(marker)
    if marker == "CYPHER":
        actual, expected = sorted(actual), sorted(expected)
    assert actual == expected, f"{marker}: DDL новой схемы должен совпадать с bootstrap и EMBED_DIM=1024"


@pytest.mark.parametrize("path,marker", DDL.items())
def test_fresh_projection_schema(path, marker):
    _assert_fresh_schema(marker, _artifact(path))


def test_wheelhouse_origin_and_requirement_flag_have_independent_controls():
    run = ("--network=none --mount=type=bind,from=wheelhouse,target=/wheels "
           "python -m pip install --no-index --find-links=/wheels -c constraints.txt -r requirements.txt")
    _assert_offline(run)
    with pytest.raises(AssertionError, match="не локальный wheelhouse"):
        _assert_offline(run.replace("from=wheelhouse", "from=tokenizer"))
    files = {"/app/constraints.txt": "constraints.txt", "/app/requirements.txt": "deploy/requirements-enrich.txt"}
    assert "cryptography" in _requested("enrich", run, files)
    with pytest.raises(AssertionError, match="не получил -r"):
        _requested("enrich", run.replace(" -r requirements.txt", ""), files)
    with pytest.raises(AssertionError, match="не запрашивает.*cryptography"):
        _assert_packages("enrich", {"confluent-kafka", "pyyaml"}, _import_closure("enrich")[1])


def test_context_negative_control_keeps_copy_but_exposes_nested_env():
    rules = "**\n!common/*.py\n**/.env*\n"
    _assert_context(_ignore_rules(rules), {"common/ids.py"})
    with pytest.raises(AssertionError, match=r"mcp/\.env\.py"):
        _assert_context(_ignore_rules("**\n!common/*.py\n!mcp/*.py\n"), {"common/ids.py"})


def test_fresh_schema_control_loses_inline_column_despite_other_ddl():
    fresh = ";\n".join(" ".join(stmt) for stmt in _fresh_schema("SQL")) + ";\n"
    _assert_fresh_schema("SQL", fresh)
    broken = fresh.replace("created_by LowCardinality ( String ) DEFAULT '' ,", "", 1)
    assert broken != fresh
    with pytest.raises(AssertionError, match="DDL новой схемы"):
        _assert_fresh_schema("SQL", broken)

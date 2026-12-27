"""Общая логика обогащения графа (T3.1/T3.2): целевой набор сущностей из
graph_v2.yaml и паков, матчеры упоминаний, рёбра MENTIONS и NEXT.

Одна реализация на полную пересборку (scripts/enrich_graph.py) и на
инкрементальный worker-enrich: только так инкрементальные рёбра совпадают
с тем, что построила бы пересборка (enrich.sh plan → 0 изменений).
"""
import os
import re
from collections import defaultdict

import yaml

from common.ids import make_id, normalize

REL_BATCH = 500


def load_packs(packs_dir):
    packs = {}
    for f in os.listdir(packs_dir):
        if f.endswith((".yaml", ".yml")):
            with open(os.path.join(packs_dir, f), encoding="utf-8") as stream:
                d = yaml.safe_load(stream)
            packs[d["name"]] = {
                "kinds": {k["id"] for k in d.get("entity_kinds", [])},
                "rels": {r["id"]: r for r in d.get("relations", [])},
            }
    return packs


def _as_list(x):
    return [x] if isinstance(x, str) else list(x or [])


# ------------------------------------------------------------------ сущности

def plan_entities(spec, packs, entities, ent_edges, src_by_key, prune_edges=False):
    """Целевой набор сущностей + события. Возвращает (target, events, report)."""
    errors = []

    target = {}  # name -> dict(id, pack, kind, name, aliases, summary, source_ids, match, scope)
    for e in entities:
        # Два одноимённых узла нельзя однозначно адресовать через YAML.
        if e["name"] in target:
            errors.append(f"неоднозначное имя сущности: {e['name']}")
            continue
        target[e["name"]] = {
            "id": e["id"], "pack": e["pack"] or "solution-architecture", "kind": e["kind"],
            "name": e["name"], "aliases": e["aliases"] or [], "summary": e["summary"] or "",
            "source_ids": set(e["sources"]), "old_id": e["id"], "match": None, "scope": "all",
            "backfill_pack": e["pack"] is None, "migrated": False,
        }

    for m in spec.get("migrate", []):
        cur = target.get(m["name"])
        if cur is None:
            errors.append(f"migrate: нет сущности '{m['name']}' в графе")
            continue
        cur["pack"], cur["kind"], cur["migrated"] = m["pack"], m["kind"], True
        cur["source_ids"] |= {src_by_key[k] for k in m.get("add_src", [])}
        for k in ("match", "scope"):
            if k in m:
                cur[k] = m[k]

    seen = set()
    for n in spec.get("entities", []):
        if n["name"] in seen:
            errors.append(f"entities: '{n['name']}' описана дважды")
            continue
        seen.add(n["name"])
        srcs = _as_list(n.get("src"))
        pack = n.get("pack") or spec["sources"][srcs[0]]["pack"]
        cur = target.get(n["name"])
        if cur is not None:
            # Уже в графе (повторный запуск): сверяем как существующую —
            # тот же pack/kind даст тот же id, и upsert не понадобится.
            cur.update(pack=pack, kind=n["kind"], migrated=True,
                       match=n.get("match"), scope=n.get("scope", "all"))
            cur["source_ids"] |= {src_by_key[k] for k in srcs}
            continue
        target[n["name"]] = {
            "id": None, "pack": pack, "kind": n["kind"], "name": n["name"],
            "aliases": n.get("aliases", []), "summary": n.get("summary", ""),
            "source_ids": {src_by_key[k] for k in srcs}, "old_id": None,
            "match": n.get("match"), "scope": n.get("scope", "all"),
            "backfill_pack": False, "migrated": True,
        }

    for t in target.values():
        if t["pack"] not in packs:
            errors.append(f"{t['name']}: пак '{t['pack']}' не найден")
        elif t["kind"] not in packs[t["pack"]]["kinds"]:
            errors.append(f"{t['name']}: kind '{t['kind']}' не описан в паке {t['pack']}")
        # Немигрируемые сохраняют свой id как есть — пересчёт мог бы разойтись
        # со способом, которым их когда-то заливали.
        if t["migrated"]:
            t["id"] = make_id(t["pack"], t["kind"], normalize(t["name"]))

    # связи: полный целевой список, проверка по словарю пака from-конца
    want_edges = set()
    for fr, rel, to in spec.get("relations", []):
        a, b = target.get(fr), target.get(to)
        if a is None or b is None:
            errors.append(f"relations: нет сущности '{fr if a is None else to}' ({fr} {rel} {to})")
            continue
        rdef = packs.get(a["pack"], {}).get("rels", {}).get(rel)
        if rdef is None:
            errors.append(f"relations: '{rel}' не описан в паке {a['pack']} ({fr} → {to})")
            continue
        if a["kind"] not in _as_list(rdef.get("from")) or b["kind"] not in _as_list(rdef.get("to")):
            errors.append(f"relations: {fr}[{a['kind']}] {rel} {to}[{b['kind']}] — kind не допускается паком")
            continue
        want_edges.add((a["id"], rel, b["id"]))

    changed = [t for t in target.values() if t["old_id"] != t["id"]]
    upserts = changed + [t for t in target.values() if t["old_id"] == t["id"] and t["backfill_pack"]]
    old_ids = [t["old_id"] for t in changed if t["old_id"]]
    # Рёбра старых id исчезнут вместе с узлами (DETACH DELETE) — сравниваем
    # только с рёбрами узлов, которые переживут миграцию.
    old_set = set(old_ids)
    have_edges = {(e["from"], e["rel"], e["to"]) for e in ent_edges
                  if e["from"] not in old_set and e["to"] not in old_set}
    add_edges = want_edges - have_edges
    # Удалять связи, которых нет в YAML, — только явно: после миграции человек
    # добавляет связи через kb_link, и повторный запуск не должен их стирать.
    drop_edges = (have_edges - want_edges) if prune_edges else set()

    report = {
        "entities_total": len(target),
        "entities_new": sum(1 for t in changed if not t["old_id"]),
        "entities_migrated": sum(1 for t in changed if t["old_id"]),
        "entities_pack_backfill": len(upserts) - len(changed),
        "entity_edges_target": len(want_edges),
        "entity_edges_add": len(add_edges),
        "entity_edges_drop": len(drop_edges),
        "errors": errors,
    }
    events = []
    for i in range(0, len(upserts), 100):
        events.append({"entities": [{
            "entity_id": t["id"], "pack": t["pack"], "kind": t["kind"], "name": t["name"],
            "aliases": t["aliases"], "summary": t["summary"], "source_ids": sorted(t["source_ids"]),
        } for t in upserts[i:i + 100]]})
    rels = [{"from": f, "rel": r, "to": t, "props": {"origin": "llm"}} for f, r, t in sorted(add_edges)]
    events += [{"relations": rels[i:i + REL_BATCH]} for i in range(0, len(rels), REL_BATCH)]
    if drop_edges:
        events.append({"delete_relations": [{"from": f, "rel": r, "to": t} for f, r, t in sorted(drop_edges)]})
    if old_ids:
        events.append({"op": "delete", "delete_ids": old_ids})
    return target, events, report


# ------------------------------------------------------------------ упоминания

_CYR = re.compile(r"[а-яё]", re.I)


def _term_regex(term: str) -> str:
    """Имя → регэксп с грубой русской морфологией: у кириллических слов длиной
    от 4 букв отбрасываем окончание и разрешаем до трёх любых букв
    («лицо» → «лиц» + до трёх букв: ловит «лица», «лицом»)."""
    words = term.split()
    parts = []
    for w in words:
        esc = re.escape(w)
        if _CYR.search(w) and len(w) >= 4:
            stem = w[:-2] if len(w) >= 7 else w[:-1]
            parts.append(re.escape(stem) + r"\w{0,3}")
        elif not _CYR.search(w) and w.isalpha() and len(w) >= 4:
            parts.append(esc + r"(?:s|es)?")
        else:
            parts.append(esc)
    return r"(?<!\w)" + r"\s+".join(parts) + r"(?!\w)"


def entity_matcher(t):
    """Возвращает (regex_ci, regex_cs): регистронезависимый для имён и алиасов,
    регистрозависимый для аббревиатур (UML, ADR, OCL) — иначе 'adr' найдётся в 'address'."""
    if t.get("match"):
        # Явный match регистронезависим; регистрозависимые части (аббревиатуры,
        # имена альф Essence) пишутся в YAML как (?-i:...).
        return re.compile(t["match"], re.I), None
    ci_terms, cs_terms = [], []
    for term in [t["name"], *t["aliases"]]:
        term = re.sub(r"\s*\(.*?\)\s*", " ", term).strip()  # «Зависимость (UML)» → «Зависимость»
        if not term:
            continue
        if re.fullmatch(r"[A-Z0-9/\-]{2,6}", term):
            cs_terms.append(r"(?<!\w)" + re.escape(term) + r"(?!\w)")
        elif len(term) >= 4:
            ci_terms.append(_term_regex(term))
    ci = re.compile("|".join(ci_terms), re.I) if ci_terms else None
    cs = re.compile("|".join(cs_terms)) if cs_terms else None
    return ci, cs


def plan_mentions(target, chunks):
    edges, hits = {}, {}
    for t in target.values():
        ci, cs = entity_matcher(t)
        own = t["source_ids"]
        n_own = n_all = 0
        for c in chunks:
            # Оглавление/указатель упоминают всё подряд: MENTIONS от них — шум (A9).
            if c.get("quality", "ok") != "ok":
                continue
            if t["scope"] == "own" and c["source_id"] not in own:
                continue
            n = (len(ci.findall(c["text"])) if ci else 0) + (len(cs.findall(c["text"])) if cs else 0)
            if n:
                edges[(c["chunk_id"], "MENTIONS", t["id"])] = {"w": float(min(n, 20)), "origin": "match"}
                n_all += 1
                n_own += c["source_id"] in own
        hits[t["name"]] = (n_own, n_all)
    return edges, hits


def plan_next(chunks):
    by_src = defaultdict(list)
    for c in chunks:
        by_src[c["source_id"]].append(c)
    edges = {}
    for lst in by_src.values():
        lst.sort(key=lambda c: c["chunk_index"])
        for a, b in zip(lst, lst[1:]):
            if b["chunk_index"] == a["chunk_index"] + 1:
                edges[(a["chunk_id"], "NEXT", b["chunk_id"])] = None
    return edges

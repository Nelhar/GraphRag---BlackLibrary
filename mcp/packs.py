"""Загрузка доменных паков. Ядро ничего не знает про домен — только читает
packs/*.yaml и валидирует по ним kind/rel на границе write-инструментов.

Правка пака не требует пересборки: читаем при создании реестра,
кэш сбрасывается через reload() (после docker compose restart mcp не нужен,
но метод оставлен на случай горячей правки без рестарта).
"""
import logging
import os
import threading

import yaml

log = logging.getLogger("mcp.packs")


class Pack:
    def __init__(self, data: dict):
        self.name = data["name"]
        self.description = data.get("description", "")
        self.entity_kinds = {k["id"]: k for k in data.get("entity_kinds", [])}
        self.relations = {r["id"]: r for r in data.get("relations", [])}
        self.claim_guidance = data.get("claim_guidance", "")
        self.templates = data.get("templates", [])

    def has_kind(self, kind: str) -> bool:
        return kind in self.entity_kinds

    def relation(self, rel: str) -> dict | None:
        return self.relations.get(rel)


class PackRegistry:
    def __init__(self, packs_dir: str):
        self.packs_dir = packs_dir
        self._lock = threading.Lock()
        self._packs: dict[str, Pack] = {}
        self.reload()

    def reload(self):
        packs = {}
        if os.path.isdir(self.packs_dir):
            for fname in sorted(os.listdir(self.packs_dir)):
                if not fname.endswith((".yaml", ".yml")):
                    continue
                path = os.path.join(self.packs_dir, fname)
                try:
                    with open(path, encoding="utf-8") as fh:
                        data = yaml.safe_load(fh)
                    pack = Pack(data)
                    packs[pack.name] = pack
                except Exception as exc:  # noqa: BLE001
                    log.error("не удалось загрузить пак %s: %s", path, exc)
        with self._lock:
            self._packs = packs
        log.info("паки загружены: %s", list(packs.keys()))

    def get(self, name: str) -> Pack | None:
        with self._lock:
            return self._packs.get(name)

    def names(self) -> list[str]:
        with self._lock:
            return list(self._packs.keys())

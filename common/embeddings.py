"""Клиент эмбеддингов Ollama — общий для MCP (эмбеддинг запроса: ровно один раз,
передаётся в обе ветки) и воркеров (батчево: одна батчевая вставка дешевле, чем
N обращений по одному чанку)."""
import logging
import os

import httpx


class Embedder:
    def __init__(self, base_url: str, model: str, dim: int, timeout: float = 120.0):
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.dim = dim
        self._client = httpx.Client(timeout=timeout)

    # Батч воркера — до 64 событий по ~40 чанков: одним вызовом это тысячи
    # текстов и риск упереться в таймаут. Режем на подпакеты.
    SUB_BATCH = 64

    def embed_batch(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for i in range(0, len(texts), self.SUB_BATCH):
            out.extend(self._embed(texts[i:i + self.SUB_BATCH]))
        return out

    def _embed(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        resp = self._client.post(
            f"{self.base_url}/api/embed",
            json={"model": self.model, "input": texts},
        )
        resp.raise_for_status()
        data = resp.json()
        vectors = data.get("embeddings")
        if vectors is None or len(vectors) != len(texts):
            raise RuntimeError(f"ollama вернул {len(vectors) if vectors else 0} векторов на {len(texts)} текстов")
        for v in vectors:
            if len(v) != self.dim:
                raise RuntimeError(f"ollama вернул размерность {len(v)}, ожидалось EMBED_DIM={self.dim}")
        return vectors

    def embed_one(self, text: str) -> list[float]:
        return self.embed_batch([text])[0]

    def close(self):
        self._client.close()


def check_model_digest(base_url: str, model: str) -> None:
    """Сверка digest модели с EMBED_MODEL_DIGEST (инвариант 2).

    Тег `:latest` в Ollama плавающий: после `ollama pull` та же bge-m3 может
    оказаться другими весами той же размерности — проверка размерности это не
    ловит, а новые векторы молча становятся несравнимы со старыми (аудит A4).
    Расхождение — исключение: сервис уходит в рестарт, verify.sh это покажет."""
    expected = os.environ.get("EMBED_MODEL_DIGEST", "").strip()
    if not expected:
        if os.environ.get("BL_PERSONAL_ISOLATED") == "1":
            raise RuntimeError("EMBED_MODEL_DIGEST обязателен при BL_PERSONAL_ISOLATED=1")
        logging.getLogger("embeddings").warning(
            "EMBED_MODEL_DIGEST не задан — digest модели %s не проверяется", model)
        return
    tags = httpx.get(f"{base_url.rstrip('/')}/api/tags", timeout=30).json().get("models", [])
    want = model if ":" in model else f"{model}:latest"
    found = next((m for m in tags if m.get("name") in (model, want)), None)
    if found is None:
        raise RuntimeError(f"модель {model} не найдена в Ollama — ollama pull {model}")
    if found.get("digest") != expected:
        raise RuntimeError(
            f"digest модели {model} = {found.get('digest')}, ожидался EMBED_MODEL_DIGEST={expected}. "
            "Векторы новой модели несравнимы со старыми: верните модель или переиндексируйте "
            "(README.md)."
        )

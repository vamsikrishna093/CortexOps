from __future__ import annotations

import hashlib

import requests


class HashVectorStore:
    def embed_text(self, text: str, dimensions: int = 16) -> list[float]:
        digest = hashlib.sha256(text.encode("utf-8")).digest()
        chunk_size = max(1, len(digest) // dimensions)
        vector: list[float] = []
        for index in range(dimensions):
            chunk = digest[index * chunk_size : (index + 1) * chunk_size]
            if not chunk:
                vector.append(0.0)
                continue
            vector.append(sum(chunk) / (255.0 * len(chunk)))
        return vector


class OllamaVectorStore:
    def __init__(
        self,
        base_url: str,
        model: str,
        timeout_seconds: float,
        fallback_store: HashVectorStore | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.timeout_seconds = timeout_seconds
        self.fallback_store = fallback_store or HashVectorStore()

    def embed_text(self, text: str) -> list[float]:
        clean_text = text.strip()
        if not clean_text:
            return self.fallback_store.embed_text("empty")

        try:
            response = requests.post(
                f"{self.base_url}/api/embed",
                json={"model": self.model, "input": clean_text},
                timeout=self.timeout_seconds,
            )
            response.raise_for_status()
            payload = response.json()
            embeddings = payload.get("embeddings")
            if embeddings and isinstance(embeddings, list):
                first_embedding = embeddings[0]
                if isinstance(first_embedding, list) and first_embedding:
                    return [float(value) for value in first_embedding]
        except requests.RequestException:
            pass

        return self.fallback_store.embed_text(clean_text)
"""Qdrant-backed semantic retrieval with lazy sentence-transformer embeddings."""

from __future__ import annotations

import asyncio
from functools import lru_cache
from typing import Any

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

from shared.utils.logging import get_logger
from shared.utils.pii_masker import mask_pii

log = get_logger("rag.service")


@lru_cache(maxsize=1)
def _get_embedding_model(model_name: str):  # type: ignore[return]
    from sentence_transformers import SentenceTransformer  # type: ignore[import]
    return SentenceTransformer(model_name)


class RAGService:
    def __init__(
        self,
        qdrant_url: str,
        collection_name: str,
        embedding_model: str,
        top_k: int = 5,
    ) -> None:
        self._url = qdrant_url
        self._collection = collection_name
        self._model_name = embedding_model
        self._top_k = top_k
        self._client: AsyncQdrantClient | None = None

    async def connect(self) -> None:
        self._client = AsyncQdrantClient(url=self._url)
        await self._ensure_collection()
        log.info("qdrant_connected", url=self._url, collection=self._collection)

    async def disconnect(self) -> None:
        if self._client:
            await self._client.close()

    def _c(self) -> AsyncQdrantClient:
        assert self._client is not None
        return self._client

    async def _ensure_collection(self) -> None:
        collections = await self._c().get_collections()
        names = [c.name for c in collections.collections]
        if self._collection not in names:
            model = _get_embedding_model(self._model_name)
            dim = model.get_sentence_embedding_dimension()
            await self._c().create_collection(
                collection_name=self._collection,
                vectors_config=VectorParams(size=dim, distance=Distance.COSINE),
            )
            log.info("qdrant_collection_created", collection=self._collection, dim=dim)

    async def embed_text(self, text: str) -> list[float]:
        model = _get_embedding_model(self._model_name)
        vector = await asyncio.to_thread(model.encode, text, normalize_embeddings=True)
        return vector.tolist()  # type: ignore[return-value]

    async def retrieve(self, query: str, filters: dict[str, Any] | None = None) -> list[str]:
        """Return top-K relevant text chunks for the given query."""
        safe_query = mask_pii(query)
        vector = await self.embed_text(safe_query)

        from qdrant_client.models import Filter, FieldCondition, MatchValue

        qdrant_filter = None
        if filters:
            conditions = [
                FieldCondition(key=k, match=MatchValue(value=v))
                for k, v in filters.items()
            ]
            qdrant_filter = Filter(must=conditions)

        results = await self._c().search(
            collection_name=self._collection,
            query_vector=vector,
            limit=self._top_k,
            query_filter=qdrant_filter,
            with_payload=True,
        )
        return [
            str(hit.payload.get("text", ""))
            for hit in results
            if hit.payload
        ]

    async def upsert_document(
        self,
        doc_id: str,
        text: str,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Embed and index a document chunk."""
        vector = await self.embed_text(text)
        payload: dict[str, Any] = {"text": text, **(metadata or {})}
        point = PointStruct(id=doc_id, vector=vector, payload=payload)
        await self._c().upsert(collection_name=self._collection, points=[point])
        log.info("rag_document_upserted", doc_id=doc_id)

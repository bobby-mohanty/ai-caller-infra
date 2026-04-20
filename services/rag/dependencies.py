"""RAG service dependency injection."""

from __future__ import annotations

import os
from functools import lru_cache

from services.rag.rag_service import RAGService


@lru_cache
def get_rag_service() -> RAGService:
    return RAGService(
        qdrant_url=os.environ["QDRANT_URL"],
        collection_name=os.getenv("QDRANT_COLLECTION", "offer-docs"),
        embedding_model=os.getenv("EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2"),
        top_k=int(os.getenv("RAG_TOP_K", "5")),
    )

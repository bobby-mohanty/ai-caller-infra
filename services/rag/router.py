"""RAG service REST endpoints."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from services.rag.dependencies import get_rag_service
from services.rag.rag_service import RAGService

router = APIRouter()


class RetrieveRequest(BaseModel):
    query: str = Field(max_length=2048)
    filters: dict[str, Any] | None = None


class UpsertRequest(BaseModel):
    doc_id: str
    text: str = Field(max_length=8192)
    metadata: dict[str, Any] | None = None


@router.post("/retrieve")
async def retrieve(
    req: RetrieveRequest,
    rag: RAGService = Depends(get_rag_service),
) -> dict[str, list[str]]:
    chunks = await rag.retrieve(req.query, req.filters)
    return {"chunks": chunks}


@router.post("/upsert", status_code=201)
async def upsert(
    req: UpsertRequest,
    rag: RAGService = Depends(get_rag_service),
) -> dict[str, str]:
    await rag.upsert_document(req.doc_id, req.text, req.metadata)
    return {"status": "indexed"}

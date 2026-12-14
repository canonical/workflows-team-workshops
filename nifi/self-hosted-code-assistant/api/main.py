"""Chunk-ingestion and retrieval API for the NiFi Self-hosted LLM Workshop."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import uuid
from pathlib import PurePosixPath
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("nifi-self-host-llm-rag")

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434").rstrip("/")
QDRANT_URL = os.getenv("QDRANT_URL", "http://qdrant:6333").rstrip("/")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "nomic-embed-text")
COLLECTION = os.getenv("QDRANT_COLLECTION", "technical-docs")
TOP_K = int(os.getenv("RAG_TOP_K", "5"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "180"))
MAX_CHUNK_BYTES = int(os.getenv("MAX_CHUNK_BYTES", str(128 * 1024)))

app = FastAPI(
    title="NiFi Self-hosted LLM Workshop API",
    description="Accepts NiFi-created document chunks, embeds them, stores them in Qdrant, and retrieves context for Continue.",
    version="2.0.0",
)

# NiFi's InvokeHTTP processor is configured with one concurrent task. The lock
# also protects collection creation if another request arrives at the same time.
_collection_lock = asyncio.Lock()


class ContextRequest(BaseModel):
    query: str = Field(default="", max_length=12000)
    # Continue's HTTP context provider may send fullInput. We intentionally do
    # not use, persist, or forward it; workspace code stays in Continue/Ollama.
    fullInput: str | None = None


async def _request_json(
    method: str,
    url: str,
    *,
    json_body: Any | None = None,
    timeout: float | None = None,
) -> dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=timeout or REQUEST_TIMEOUT) as client:
            response = await client.request(method, url, json=json_body)
            response.raise_for_status()
            return response.json() if response.content else {}
    except httpx.HTTPStatusError as exc:
        detail = exc.response.text[:1000]
        raise HTTPException(
            status_code=502,
            detail=f"Upstream service returned HTTP {exc.response.status_code}: {detail}",
        ) from exc
    except (httpx.HTTPError, ValueError) as exc:
        raise HTTPException(status_code=502, detail=f"Upstream service request failed: {exc}") from exc


async def _embed(text: str) -> list[float]:
    data = await _request_json(
        "POST",
        f"{OLLAMA_URL}/api/embed",
        json_body={"model": EMBEDDING_MODEL, "input": text},
    )
    embeddings = data.get("embeddings")
    if not isinstance(embeddings, list) or len(embeddings) != 1:
        raise HTTPException(status_code=502, detail="Ollama returned an unexpected embedding response")
    vector = embeddings[0]
    if not isinstance(vector, list) or not vector or not all(isinstance(v, (int, float)) for v in vector):
        raise HTTPException(status_code=502, detail="Ollama returned an invalid embedding vector")
    return [float(value) for value in vector]


def _collection_vector_size(info: dict[str, Any]) -> int | None:
    vectors = info.get("result", {}).get("config", {}).get("params", {}).get("vectors", {})
    if isinstance(vectors, dict):
        size = vectors.get("size")
        return int(size) if size is not None else None
    return None


async def _ensure_collection(vector_size: int) -> None:
    async with _collection_lock:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.get(f"{QDRANT_URL}/collections/{COLLECTION}")
            if response.status_code == 200:
                existing_size = _collection_vector_size(response.json())
                if existing_size is not None and existing_size != vector_size:
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Qdrant collection uses {existing_size}-dimensional vectors, but the selected "
                            f"embedding model returns {vector_size}. Run `just teardown` and `just setup` "
                            "after changing embedding models."
                        ),
                    )
                return
            if response.status_code != 404:
                raise HTTPException(
                    status_code=502,
                    detail=f"Qdrant collection check failed: {response.text[:500]}",
                )

            create = await client.put(
                f"{QDRANT_URL}/collections/{COLLECTION}",
                json={"vectors": {"size": vector_size, "distance": "Cosine"}},
            )
            # A concurrent creator may win between GET and PUT. Re-read and
            # validate the resulting collection rather than failing blindly.
            if create.status_code == 409:
                check = await client.get(f"{QDRANT_URL}/collections/{COLLECTION}")
                check.raise_for_status()
                existing_size = _collection_vector_size(check.json())
                if existing_size != vector_size:
                    raise HTTPException(status_code=409, detail="Qdrant collection vector size does not match Ollama.")
                return
            if create.is_error:
                raise HTTPException(status_code=502, detail=f"Qdrant collection creation failed: {create.text[:500]}")


@app.get("/health")
async def health() -> JSONResponse:
    """Check that Ollama and Qdrant are reachable from the API pod."""
    checks: dict[str, str] = {}
    async with httpx.AsyncClient(timeout=5) as client:
        for name, url in (("ollama", f"{OLLAMA_URL}/api/tags"), ("qdrant", f"{QDRANT_URL}/collections")):
            try:
                response = await client.get(url)
                response.raise_for_status()
                checks[name] = "ok"
            except httpx.HTTPError as exc:
                checks[name] = f"unavailable: {exc}"
    ready = all(value == "ok" for value in checks.values())
    return JSONResponse(
        status_code=200 if ready else 503,
        content={"status": "ok" if ready else "degraded", "checks": checks},
    )


@app.get("/stats")
async def stats() -> dict[str, Any]:
    """Show how many chunks are currently indexed."""
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            response = await client.get(f"{QDRANT_URL}/collections/{COLLECTION}")
            if response.status_code == 404:
                return {"collection": COLLECTION, "points_count": 0, "status": "not-created"}
            response.raise_for_status()
            result = response.json().get("result", {})
            return {
                "collection": COLLECTION,
                "points_count": result.get("points_count", 0),
                "vectors_count": result.get("vectors_count"),
                "status": result.get("status"),
            }
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Could not read Qdrant statistics: {exc}") from exc


@app.post("/ingest/reset")
async def reset_index() -> dict[str, Any]:
    """Clear the workshop collection before a full re-ingestion run."""
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.delete(f"{QDRANT_URL}/collections/{COLLECTION}")
            if response.status_code == 404:
                return {"collection": COLLECTION, "reset": False, "message": "Collection did not exist yet."}
            response.raise_for_status()
            logger.info("Reset Qdrant collection %s", COLLECTION)
            return {"collection": COLLECTION, "reset": True}
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"Could not reset Qdrant collection: {exc}") from exc


@app.post("/ingest/chunk")
async def ingest_chunk(
    request: Request,
    x_document_id: str = Header(alias="X-Document-Id", min_length=1, max_length=255),
    x_chunk_index: int = Header(alias="X-Chunk-Index", ge=1),
    x_chunk_count: int = Header(alias="X-Chunk-Count", ge=1),
) -> dict[str, Any]:
    """Embed and store one chunk created by NiFi's SplitText processor."""
    if x_chunk_index > x_chunk_count:
        raise HTTPException(status_code=400, detail="X-Chunk-Index cannot exceed X-Chunk-Count")

    # Use only a filename, never a caller-supplied path, as the source identity.
    source = PurePosixPath(x_document_id.replace("\\", "/")).name
    if not source or source in {".", ".."}:
        raise HTTPException(status_code=400, detail="X-Document-Id must contain a filename")

    raw = await request.body()
    if not raw or not raw.strip():
        raise HTTPException(status_code=400, detail="The submitted chunk is empty")
    if len(raw) > MAX_CHUNK_BYTES:
        raise HTTPException(status_code=413, detail=f"Chunk exceeds the {MAX_CHUNK_BYTES}-byte workshop limit")
    chunk = raw.decode("utf-8", errors="replace").strip()

    vector = await _embed(chunk)
    await _ensure_collection(len(vector))

    digest = hashlib.sha256(chunk.encode("utf-8")).hexdigest()
    # Stable IDs make retries idempotent: resubmitting a chunk overwrites the
    # same source/index point instead of creating duplicates.
    point_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{source}:{x_chunk_index}"))
    point = {
        "id": point_id,
        "vector": vector,
        "payload": {
            "source": source,
            "chunk_index": x_chunk_index,
            "chunk_count": x_chunk_count,
            "text": chunk,
            "content_sha256": digest,
        },
    }
    await _request_json(
        "PUT",
        f"{QDRANT_URL}/collections/{COLLECTION}/points?wait=true",
        json_body={"points": [point]},
    )
    logger.info("Indexed chunk %s/%s from %s", x_chunk_index, x_chunk_count, source)
    return {
        "source": source,
        "chunk_index": x_chunk_index,
        "chunk_count": x_chunk_count,
        "embedding_model": EMBEDDING_MODEL,
        "point_id": point_id,
    }


@app.post("/context")
async def context(request: ContextRequest) -> list[dict[str, str]]:
    """Return relevant chunks in Continue HTTP Context Provider format."""
    query = request.query.strip()
    if not query:
        return []

    query_vector = await _embed(query)
    await _ensure_collection(len(query_vector))
    data = await _request_json(
        "POST",
        f"{QDRANT_URL}/collections/{COLLECTION}/points/query",
        json_body={"query": query_vector, "limit": TOP_K, "with_payload": True},
    )
    results = data.get("result", {}).get("points", [])
    items: list[dict[str, str]] = []
    for point in results:
        payload = point.get("payload") or {}
        source = str(payload.get("source", "unknown document"))
        score = point.get("score")
        chunk = str(payload.get("text", ""))
        if not chunk:
            continue
        description = (
            f"Retrieved documentation chunk (similarity: {score:.3f})"
            if isinstance(score, (int, float))
            else "Retrieved documentation chunk"
        )
        items.append({"name": source, "description": description, "content": f"Source: {source}\n\n{chunk}"})
    return items

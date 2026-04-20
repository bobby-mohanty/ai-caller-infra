"""vLLM fallback client — calls locally-hosted Mistral or Llama 3 via OpenAI-compatible API."""

from __future__ import annotations

import os
import time

import httpx

from shared.utils.logging import get_logger

log = get_logger("llm.vllm")

_VLLM_BASE_URL = os.getenv("VLLM_BASE_URL", "http://vllm-service:8000")
_VLLM_MODEL = os.getenv("VLLM_MODEL", "mistralai/Mistral-7B-Instruct-v0.3")
_TIMEOUT_S = 8.0


class VLLMClient:
    """OpenAI-compatible client for a vLLM inference server."""

    def __init__(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=_VLLM_BASE_URL,
            timeout=_TIMEOUT_S,
        )

    async def generate(
        self,
        messages: list[dict[str, str]],
        max_tokens: int = 256,
        temperature: float = 0.4,
    ) -> tuple[str, int, int]:
        """Returns (response_text, input_tokens, output_tokens)."""
        t_start = time.monotonic()
        payload = {
            "model": _VLLM_MODEL,
            "messages": messages,
            "max_tokens": max_tokens,
            "temperature": temperature,
            "stream": False,
        }
        try:
            resp = await self._client.post("/v1/chat/completions", json=payload)
            resp.raise_for_status()
            data = resp.json()
            latency = int((time.monotonic() - t_start) * 1000)
            choice = data["choices"][0]["message"]["content"].strip()
            usage = data.get("usage", {})
            log.info(
                "vllm_response",
                latency_ms=latency,
                model=_VLLM_MODEL,
                input_tokens=usage.get("prompt_tokens", 0),
                output_tokens=usage.get("completion_tokens", 0),
            )
            return (
                choice,
                usage.get("prompt_tokens", 0),
                usage.get("completion_tokens", 0),
            )
        except Exception as exc:
            log.error("vllm_error", error=str(exc))
            raise

    async def aclose(self) -> None:
        await self._client.aclose()

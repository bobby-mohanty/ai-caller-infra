"""Google Gemini API client for LLM inference."""

from __future__ import annotations

import os
import time
from typing import Any

import google.generativeai as genai

from shared.utils.logging import get_logger

log = get_logger("llm.gemini")

_MODEL = os.getenv("GEMINI_MODEL", "gemini-1.5-flash")


class GeminiClient:
    def __init__(self, api_key: str) -> None:
        genai.configure(api_key=api_key)
        self._model = genai.GenerativeModel(
            model_name=_MODEL,
            generation_config={
                "max_output_tokens": 512,
                "temperature": 0.4,
                "top_p": 0.95,
            },
            safety_settings=[
                {"category": "HARM_CATEGORY_HARASSMENT", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": "BLOCK_NONE"},
                {"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": "BLOCK_NONE"},
            ],
        )

    async def generate(
        self,
        messages: list[dict[str, str]],
        max_tokens: int = 256,
        temperature: float = 0.4,
    ) -> tuple[str, int, int]:
        """Returns (response_text, input_tokens, output_tokens)."""
        import asyncio

        contents = [
            {"role": m["role"] if m["role"] != "system" else "user", "parts": [m["content"]]}
            for m in messages
        ]
        t_start = time.monotonic()
        response = await asyncio.to_thread(
            self._model.generate_content, contents
        )
        latency = int((time.monotonic() - t_start) * 1000)
        text = response.text.strip()
        usage = response.usage_metadata
        log.info(
            "gemini_response",
            latency_ms=latency,
            input_tokens=usage.prompt_token_count if usage else 0,
            output_tokens=usage.candidates_token_count if usage else 0,
        )
        return (
            text,
            usage.prompt_token_count if usage else 0,
            usage.candidates_token_count if usage else 0,
        )

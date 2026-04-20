"""Audio Bridge — WebSocket server that connects mod_audio_fork to Kafka.

FreeSWITCH's mod_audio_fork sends raw LINEAR16 PCM over a WebSocket connection.
This bridge:
  1. Receives audio frames → publishes to call.audio.stream.in
  2. Subscribes to call.audio.stream.out → sends TTS audio back to FreeSWITCH
"""

from __future__ import annotations

import asyncio
import base64
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from services.audio_bridge.bridge_handler import AudioBridgeHandler
from shared.utils.logging import get_logger

log = get_logger("audio_bridge")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    log.info("audio_bridge_started")
    yield
    log.info("audio_bridge_stopped")


app = FastAPI(title="Audio Bridge", version="1.0.0", lifespan=lifespan)


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.websocket("/ws/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: str) -> None:
    """WebSocket endpoint called by FreeSWITCH mod_audio_fork.

    URL format expected in dialplan: ws://audio-bridge:8084/ws/<session_id>
    """
    await websocket.accept()
    log.info("ws_connected", session_id=session_id)
    handler = AudioBridgeHandler(session_id=session_id, websocket=websocket)
    try:
        await handler.run()
    except WebSocketDisconnect:
        log.info("ws_disconnected", session_id=session_id)
    except Exception as exc:
        log.error("ws_error", session_id=session_id, error=str(exc))
    finally:
        await handler.close()


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8084")),
        workers=1,
        loop="uvloop",
        ws_ping_interval=10,
        ws_ping_timeout=30,
    )

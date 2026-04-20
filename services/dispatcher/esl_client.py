"""Async FreeSWITCH ESL (Event Socket Library) client for originating outbound calls."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from shared.utils.logging import get_logger

log = get_logger("dispatcher.esl")

_EOL = b"\n"
_MSG_SEPARATOR = b"\n\n"


@dataclass
class ESLResponse:
    headers: dict[str, str]
    body: str

    @property
    def is_ok(self) -> bool:
        return self.headers.get("Reply-Text", "").startswith("+OK")

    @property
    def reply_text(self) -> str:
        return self.headers.get("Reply-Text", "")


class FreeSwitchESLClient:
    """Minimal async ESL client that speaks the plain text protocol.

    Uses asyncio streams — no threads, fully non-blocking.
    """

    def __init__(self, host: str, port: int, password: str) -> None:
        self._host = host
        self._port = port
        self._password = password
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected = False

    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self._host, self._port)
        # FreeSWITCH sends Content-Type: auth/request on connect
        await self._read_response()
        await self._send_command(f"auth {self._password}")
        resp = await self._read_response()
        if not resp.is_ok:
            raise RuntimeError(f"ESL auth failed: {resp.reply_text}")
        self._connected = True
        log.info("esl_connected", host=self._host, port=self._port)

    async def disconnect(self) -> None:
        if self._writer:
            self._writer.close()
            await self._writer.wait_closed()
        self._connected = False
        log.info("esl_disconnected")

    async def originate_call(
        self,
        call_session_id: str,
        phone_number: str,
        caller_id: str,
        cluster_ws_url: str,
    ) -> str:
        """Originate an outbound call and return the FreeSWITCH channel UUID.

        The dialplan bridges the call to a Python WebSocket server that handles
        the audio fork to the STT/TTS Kafka pipeline.
        """
        # sofia/gateway/outbound-gw/<number> — resolved E.164 from Vault token
        originate_str = (
            f"{{origination_uuid={call_session_id},"
            f"origination_caller_id_number={caller_id},"
            f"ai_cluster_ws={cluster_ws_url},"
            f"ai_call_session_id={call_session_id}}}"
            f"sofia/gateway/outbound-gw-1/{phone_number} "
            f"&socket(127.0.0.1:8084 async full)"
        )
        await self._send_command(f"api originate {originate_str}")
        resp = await self._read_response()
        if not resp.is_ok:
            raise RuntimeError(f"ESL originate failed: {resp.reply_text}")

        # +OK <uuid>
        uuid = resp.reply_text.split(" ", 1)[1].strip()
        log.info("esl_call_originated", uuid=uuid, call_session_id=call_session_id)
        return uuid

    async def hangup_call(self, freeswitch_uuid: str, cause: str = "NORMAL_CLEARING") -> None:
        await self._send_command(f"api uuid_kill {freeswitch_uuid} {cause}")
        await self._read_response()

    async def _send_command(self, command: str) -> None:
        assert self._writer is not None
        self._writer.write(command.encode() + _MSG_SEPARATOR)
        await self._writer.drain()

    async def _read_response(self) -> ESLResponse:
        assert self._reader is not None
        raw_headers: dict[str, str] = {}
        while True:
            line = await self._reader.readline()
            decoded = line.decode().strip()
            if not decoded:
                break
            if ": " in decoded:
                k, v = decoded.split(": ", 1)
                raw_headers[k] = v

        body = ""
        content_length = int(raw_headers.get("Content-Length", "0"))
        if content_length:
            body = (await self._reader.read(content_length)).decode()

        return ESLResponse(headers=raw_headers, body=body)


class ESLPool:
    """Round-robin pool of ESL connections to a single FreeSWITCH cluster."""

    def __init__(self, host: str, port: int, password: str, pool_size: int = 10) -> None:
        self._clients: list[FreeSwitchESLClient] = [
            FreeSwitchESLClient(host, port, password) for _ in range(pool_size)
        ]
        self._index = 0
        self._lock = asyncio.Lock()

    async def connect_all(self) -> None:
        await asyncio.gather(*[c.connect() for c in self._clients])

    async def disconnect_all(self) -> None:
        await asyncio.gather(*[c.disconnect() for c in self._clients])

    async def get(self) -> FreeSwitchESLClient:
        async with self._lock:
            client = self._clients[self._index % len(self._clients)]
            self._index += 1
        return client

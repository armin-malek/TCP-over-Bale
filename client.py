import asyncio
import base64
import contextlib
import io
import ipaddress
import json
import os
import time
import struct
import tempfile
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Dict, Optional

from aiobale import Client, Dispatcher
from aiobale.enums import ChatType
from aiobale.types import FileInput, Message


def load_env_file(path: str = ".env") -> None:
    if not os.path.exists(path):
        return

    with open(path, "r", encoding="utf-8") as env_file:
        for raw_line in env_file:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip("'").strip('"')

            if key and key not in os.environ:
                os.environ[key] = value


load_env_file()


PROTOCOL_VERSION = 1
MESSAGE_TYPE = "tunnel"
MESSAGE_FROM_CLIENT = "client"
MESSAGE_FROM_SERVER = "server"
DEFAULT_CHUNK_BYTES = 1800
DEFAULT_ATTACHMENT_THRESHOLD = 32 * 1024
DEFAULT_ATTACHMENT_MAX_BYTES = 8 * 1024 * 1024
DEFAULT_SEND_FLUSH_MS = 40
DEFAULT_DEBUG_FLAGS = "events,timing"
DEFAULT_STATS_INTERVAL_MS = 2000
DEFAULT_PING_INTERVAL_MS = 5000
DEFAULT_DOWNLOAD_RETRY_ATTEMPTS = 3
DEFAULT_DOWNLOAD_RETRY_DELAY_MS = 750
DEFAULT_RESEND_CACHE_SIZE = 512

CHAT_ID = os.getenv("CHAT_ID", 1299301837)
SOCKS_HOST = os.getenv("SOCKS_HOST", "127.0.0.1")
SOCKS_PORT = int(os.getenv("SOCKS_PORT", "1080"))
MESSAGE_CHUNK_BYTES = max(256, int(os.getenv("MESSAGE_CHUNK_BYTES", str(DEFAULT_CHUNK_BYTES))))
ATTACHMENT_THRESHOLD_BYTES = max(
    MESSAGE_CHUNK_BYTES + 1,
    int(os.getenv("ATTACHMENT_THRESHOLD_BYTES", str(DEFAULT_ATTACHMENT_THRESHOLD))),
)
ATTACHMENT_MAX_BYTES = max(
    ATTACHMENT_THRESHOLD_BYTES,
    int(os.getenv("ATTACHMENT_MAX_BYTES", str(DEFAULT_ATTACHMENT_MAX_BYTES))),
)
SEND_FLUSH_MS = max(1, int(os.getenv("SEND_FLUSH_MS", str(DEFAULT_SEND_FLUSH_MS))))
DEBUG_FLAGS = {
    flag.strip().lower()
    for flag in os.getenv("TUNNEL_DEBUG", DEFAULT_DEBUG_FLAGS).split(",")
    if flag.strip()
}
STATS_INTERVAL_MS = max(250, int(os.getenv("STATS_INTERVAL_MS", str(DEFAULT_STATS_INTERVAL_MS))))
PING_INTERVAL_MS = max(500, int(os.getenv("PING_INTERVAL_MS", str(DEFAULT_PING_INTERVAL_MS))))
DOWNLOAD_RETRY_ATTEMPTS = max(
    1,
    int(os.getenv("DOWNLOAD_RETRY_ATTEMPTS", str(DEFAULT_DOWNLOAD_RETRY_ATTEMPTS))),
)
DOWNLOAD_RETRY_DELAY_MS = max(
    0,
    int(os.getenv("DOWNLOAD_RETRY_DELAY_MS", str(DEFAULT_DOWNLOAD_RETRY_DELAY_MS))),
)
RESEND_CACHE_SIZE = max(16, int(os.getenv("RESEND_CACHE_SIZE", str(DEFAULT_RESEND_CACHE_SIZE))))
OPEN_TIMEOUT = float(os.getenv("OPEN_TIMEOUT", "30"))
STARTUP_DELAY = float(os.getenv("STARTUP_DELAY", "3"))

if not CHAT_ID:
    raise RuntimeError("CHAT_ID is required")


dp = Dispatcher()
client = Client(dp)


class SessionClosedError(Exception):
    pass


def debug_enabled(flag: str) -> bool:
    normalized = flag.lower()
    return "all" in DEBUG_FLAGS or "*" in DEBUG_FLAGS or normalized in DEBUG_FLAGS


def log_debug(flag: str, message: str) -> None:
    if debug_enabled(flag):
        print(f"[{flag}] {message}")


def log_timing(label: str, started_at: float, extra: str = "") -> None:
    if debug_enabled("timing"):
        elapsed_ms = (time.perf_counter() - started_at) * 1000
        suffix = f" {extra}" if extra else ""
        print(f"[timing] {label} took {elapsed_ms:.1f}ms{suffix}")


@dataclass
class TunnelConnection:
    cid: str
    writer: asyncio.StreamWriter
    open_event: asyncio.Event = field(default_factory=asyncio.Event)
    close_event: asyncio.Event = field(default_factory=asyncio.Event)
    opened: bool = False
    open_error: Optional[str] = None
    recv_seq: int = 0
    send_seq: int = 0
    recv_buffer: Dict[int, bytes] = field(default_factory=dict)
    closed: bool = False
    outbound_buffer: bytearray = field(default_factory=bytearray)
    outbound_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    flush_task: Optional[asyncio.Task] = None
    remote_close_reason: Optional[str] = None
    remote_last_seq: Optional[int] = None
    outbound_started_at: Optional[float] = None
    sent_frames: OrderedDict[int, bytes] = field(default_factory=OrderedDict)
    resend_requested: set[int] = field(default_factory=set)


class BaleTunnelClient:
    def __init__(self, bale_client: Client, chat_id: str):
        self.client = bale_client
        self.chat_id = chat_id
        self.connections: Dict[str, TunnelConnection] = {}
        self.send_lock = asyncio.Lock()
        self.download_lock = asyncio.Lock()
        self.total_tx_bytes = 0
        self.total_rx_bytes = 0
        self.last_stats_tx_bytes = 0
        self.last_stats_rx_bytes = 0
        self.last_stats_at = time.perf_counter()
        self.last_ping_rtt_ms: Optional[float] = None
        self.pending_pings: Dict[str, float] = {}

    async def send_payload(self, payload: dict) -> None:
        message = json.dumps(
            {
                "v": PROTOCOL_VERSION,
                "type": MESSAGE_TYPE,
                "from": MESSAGE_FROM_CLIENT,
                **payload,
            },
            separators=(",", ":"),
        )
        async with self.send_lock:
            try:
                started_at = time.perf_counter()
                log_debug(
                    "events",
                    "send payload "
                    f"kind={payload.get('kind')} cid={payload.get('cid')} "
                    f"seq={payload.get('seq')} last_seq={payload.get('last_seq')}",
                )
                await self.client.send_message(message, self.chat_id, ChatType.BOT)
                log_timing(
                    "send_message",
                    started_at,
                    f"kind={payload.get('kind')} cid={payload.get('cid')}",
                )
            except Exception as error:
                print(
                    f"send_message failed for kind={payload.get('kind')} "
                    f"cid={payload.get('cid')}: {error}"
                )
                raise

    async def send_document_payload(self, payload: dict, data: bytes) -> None:
        caption = json.dumps(
            {
                "v": PROTOCOL_VERSION,
                "type": MESSAGE_TYPE,
                "from": MESSAGE_FROM_CLIENT,
                **payload,
            },
            separators=(",", ":"),
        )

        temp_path = None
        try:
            with tempfile.NamedTemporaryFile(
                prefix="bale-tunnel-",
                suffix=".bin",
                delete=False,
            ) as temp_file:
                temp_file.write(data)
                temp_path = temp_file.name

            async with self.send_lock:
                started_at = time.perf_counter()
                log_debug(
                    "files",
                    f"sending data_file cid={payload.get('cid')} seq={payload.get('seq')} "
                    f"size={len(data)}"
                )
                await self.client.send_document(
                    FileInput(temp_path),
                    self.chat_id,
                    ChatType.BOT,
                    caption=caption,
                )
                log_timing(
                    "send_document",
                    started_at,
                    f"cid={payload.get('cid')} seq={payload.get('seq')} size={len(data)}",
                )
        finally:
            if temp_path:
                with contextlib.suppress(FileNotFoundError):
                    os.remove(temp_path)

    def create_connection(self, writer: asyncio.StreamWriter) -> TunnelConnection:
        connection = TunnelConnection(cid=str(uuid.uuid4()), writer=writer)
        self.connections[connection.cid] = connection
        return connection

    def cache_sent_frame(self, connection: TunnelConnection, seq: int, data: bytes) -> None:
        connection.sent_frames[seq] = bytes(data)
        connection.sent_frames.move_to_end(seq)
        while len(connection.sent_frames) > RESEND_CACHE_SIZE:
            connection.sent_frames.popitem(last=False)

    async def send_inline_frame(self, connection: TunnelConnection, seq: int, data: bytes) -> None:
        await self.send_payload(
            {
                "kind": "data",
                "cid": connection.cid,
                "seq": seq,
                "data": base64.b64encode(data).decode("ascii"),
            }
        )

    async def send_data_file_frame(self, connection: TunnelConnection, seq: int, data: bytes) -> None:
        await self.send_document_payload(
            {
                "kind": "data_file",
                "cid": connection.cid,
                "seq": seq,
                "size": len(data),
            },
            data,
        )

    async def resend_cached_frame(self, connection: TunnelConnection, seq: int) -> None:
        data = connection.sent_frames.get(seq)
        if data is None:
            log_debug("resend", f"missing resend cache cid={connection.cid} seq={seq}")
            return

        log_debug("resend", f"resend frame cid={connection.cid} seq={seq} size={len(data)}")
        if len(data) >= ATTACHMENT_THRESHOLD_BYTES:
            await self.send_data_file_frame(connection, seq, data)
        else:
            await self.send_inline_frame(connection, seq, data)

    async def request_resend(self, connection: TunnelConnection, seq: int, reason: str) -> None:
        if connection.closed or seq < 0 or seq in connection.resend_requested:
            return

        connection.resend_requested.add(seq)
        log_debug("resend", f"request resend cid={connection.cid} seq={seq} reason={reason}")
        await self.send_payload(
            {
                "kind": "resend_request",
                "cid": connection.cid,
                "seq": seq,
                "reason": reason,
            }
        )

    async def open_connection(self, connection: TunnelConnection, host: str, port: int) -> bool:
        await self.send_payload(
            {
                "kind": "open",
                "cid": connection.cid,
                "host": host,
                "port": port,
            }
        )

        try:
            await asyncio.wait_for(connection.open_event.wait(), timeout=OPEN_TIMEOUT)
        except asyncio.TimeoutError:
            connection.open_error = "open_timeout"
            await self.close_connection(connection, "open_timeout")
            return False

        return connection.opened

    async def send_data(self, connection: TunnelConnection, data: bytes) -> None:
        if connection.closed:
            return

        self.total_tx_bytes += len(data)
        await self.buffer_outbound_data(connection, data)

    async def buffer_outbound_data(self, connection: TunnelConnection, data: bytes) -> None:
        flush_now = False

        async with connection.outbound_lock:
            if not connection.outbound_buffer:
                connection.outbound_started_at = time.perf_counter()
            connection.outbound_buffer.extend(data)
            log_debug(
                "buffer",
                f"buffer outbound cid={connection.cid} add={len(data)} "
                f"buffer={len(connection.outbound_buffer)}"
            )

            if len(connection.outbound_buffer) >= ATTACHMENT_THRESHOLD_BYTES:
                flush_now = True
                task = connection.flush_task
                connection.flush_task = None
                if task and not task.done():
                    task.cancel()
            elif connection.flush_task is None or connection.flush_task.done():
                connection.flush_task = asyncio.create_task(self.flush_outbound_later(connection))

        if flush_now:
            await self.flush_outbound_buffer(connection)

    async def flush_outbound_later(self, connection: TunnelConnection) -> None:
        try:
            log_debug("buffer", f"schedule delayed flush cid={connection.cid} after={SEND_FLUSH_MS}ms")
            await asyncio.sleep(SEND_FLUSH_MS / 1000)
            log_debug("buffer", f"run delayed flush cid={connection.cid}")
            await self.flush_outbound_buffer(connection)
        except asyncio.CancelledError:
            log_debug("buffer", f"cancel delayed flush cid={connection.cid}")

    async def flush_outbound_buffer(self, connection: TunnelConnection) -> None:
        while True:
            async with connection.outbound_lock:
                if connection.closed or not connection.outbound_buffer:
                    connection.flush_task = None
                    log_debug(
                        "buffer",
                        f"flush outbound done cid={connection.cid} "
                        f"closed={connection.closed} buffer={len(connection.outbound_buffer)}"
                    )
                    return

                chunk = bytes(connection.outbound_buffer[:ATTACHMENT_MAX_BYTES])
                del connection.outbound_buffer[: len(chunk)]
                log_debug(
                    "buffer",
                    f"flush outbound cid={connection.cid} chunk={len(chunk)} "
                    f"remaining={len(connection.outbound_buffer)}"
                )
                started_at = connection.outbound_started_at
                connection.outbound_started_at = time.perf_counter() if connection.outbound_buffer else None

                if connection.outbound_buffer:
                    connection.flush_task = asyncio.create_task(self.flush_outbound_later(connection))
                else:
                    connection.flush_task = None

            if started_at is not None:
                log_timing(
                    "buffer_wait",
                    started_at,
                    f"cid={connection.cid} chunk={len(chunk)}",
                )
            await self.send_blob(connection, chunk)

    async def send_blob(self, connection: TunnelConnection, data: bytes) -> None:
        seq = connection.send_seq
        self.cache_sent_frame(connection, seq, data)
        log_debug(
            "buffer",
            f"send blob cid={connection.cid} seq={seq} size={len(data)} "
            f"mode={'file' if len(data) >= ATTACHMENT_THRESHOLD_BYTES else 'inline'}"
        )
        if len(data) >= ATTACHMENT_THRESHOLD_BYTES:
            await self.send_data_file_frame(connection, seq, data)
            connection.send_seq += 1
            return

        offset = 0
        while offset < len(data):
            chunk = data[offset : offset + MESSAGE_CHUNK_BYTES]
            offset += len(chunk)
            chunk_seq = connection.send_seq
            self.cache_sent_frame(connection, chunk_seq, chunk)
            await self.send_inline_frame(connection, chunk_seq, chunk)
            connection.send_seq += 1

    async def close_connection(
        self,
        connection: TunnelConnection,
        reason: str = "client_closed",
        notify_remote: bool = True,
    ) -> None:
        if connection.closed:
            return

        log_debug(
            "close",
            f"close connection cid={connection.cid} reason={reason} "
            f"notify_remote={notify_remote} send_seq={connection.send_seq} recv_seq={connection.recv_seq}"
        )
        await self.flush_outbound_buffer(connection)
        connection.closed = True
        self.connections.pop(connection.cid, None)

        task = connection.flush_task
        connection.flush_task = None
        if task and not task.done():
            task.cancel()

        if notify_remote:
            with contextlib.suppress(Exception):
                await self.send_payload(
                    {
                        "kind": "close",
                        "cid": connection.cid,
                        "reason": reason,
                        "last_seq": connection.send_seq - 1,
                    }
                )

        connection.open_event.set()
        connection.close_event.set()

        if not connection.writer.is_closing():
            connection.writer.close()
            with contextlib.suppress(Exception):
                await connection.writer.wait_closed()

    async def handle_message(self, message: Message) -> None:
        payload = self.extract_payload(message)
        if not payload:
            log_debug("events", "ignore message without tunnel payload")
            return

        if (
            payload.get("type") != MESSAGE_TYPE
            or payload.get("v") != PROTOCOL_VERSION
            or payload.get("from") != MESSAGE_FROM_SERVER
        ):
            log_debug("events", f"ignore non-tunnel payload keys={list(payload.keys())}")
            return

        kind = payload.get("kind")

        if kind == "pong":
            ping_id = payload.get("ping_id")
            started_at = self.pending_pings.pop(str(ping_id), None)
            if started_at is not None:
                self.last_ping_rtt_ms = (time.perf_counter() - started_at) * 1000
                log_debug("stats", f"pong ping_id={ping_id} rtt={self.last_ping_rtt_ms:.1f}ms")
            return

        cid = payload.get("cid")
        if not cid:
            return

        connection = self.connections.get(cid)
        if not connection:
            log_debug("events", f"ignore payload for missing cid={cid} kind={payload.get('kind')}")
            return

        log_debug("events", f"handle message kind={kind} cid={cid} seq={payload.get('seq')}")

        if kind == "opened":
            connection.opened = True
            connection.open_event.set()
            return

        if kind == "open_error":
            connection.opened = False
            connection.open_error = payload.get("error", "open_failed")
            connection.open_event.set()
            return

        if kind == "resend_request":
            try:
                seq = int(payload["seq"])
            except (KeyError, ValueError, TypeError):
                return
            await self.resend_cached_frame(connection, seq)
            return

        if kind == "data":
            try:
                seq = int(payload["seq"])
                raw = base64.b64decode(payload["data"])
            except (KeyError, ValueError, TypeError):
                return

            log_debug("events", f"received inline data cid={cid} seq={seq} size={len(raw)}")
            connection.resend_requested.discard(seq)
            self.total_rx_bytes += len(raw)
            connection.recv_buffer[seq] = raw
            await self.flush_buffer(connection)
            return

        if kind == "data_file":
            try:
                seq = int(payload["seq"])
                if connection.closed:
                    raise SessionClosedError("connection already closed")
                log_debug("files", f"receiving data_file cid={cid} seq={seq}")
                raw = await self.download_document_bytes(message, connection)
                log_debug("files", f"downloaded data_file cid={cid} seq={seq} size={len(raw)}")
            except SessionClosedError as error:
                log_debug("files", f"skip data_file cid={cid} seq={payload.get('seq')} reason={error}")
                return
            except (KeyError, ValueError, TypeError):
                return
            except Exception as error:
                log_debug("files", f"download failed cid={cid} seq={payload.get('seq')} error={error}")
                with contextlib.suppress(Exception):
                    await self.request_resend(connection, int(payload.get("seq", -1)), "download_failed")
                return

            connection.resend_requested.discard(seq)
            self.total_rx_bytes += len(raw)
            connection.recv_buffer[seq] = raw
            await self.flush_buffer(connection)
            return

        if kind == "close":
            connection.remote_close_reason = payload.get("reason", "remote_closed")
            try:
                connection.remote_last_seq = int(payload.get("last_seq"))
            except (TypeError, ValueError):
                connection.remote_last_seq = connection.recv_seq - 1
            log_debug(
                "close",
                f"received close cid={cid} reason={connection.remote_close_reason} "
                f"last_seq={connection.remote_last_seq} recv_seq={connection.recv_seq}"
            )

            await self.maybe_finish_remote_close(connection)

    def extract_payload(self, message: Message) -> Optional[dict]:
        raw_payload = None

        if getattr(message, "text", None):
            raw_payload = message.text
        elif getattr(message, "document", None):
            raw_payload = self.extract_document_caption(message)

        if not raw_payload:
            return None

        try:
            return json.loads(raw_payload)
        except json.JSONDecodeError:
            return None

    def extract_document_caption(self, message: Message) -> Optional[str]:
        with contextlib.suppress(AttributeError):
            if message.content and message.content.document and message.content.document.caption:
                return message.content.document.caption.content
        return None

    async def download_document_bytes(self, message: Message, connection: TunnelConnection) -> bytes:
        if connection.closed:
            raise SessionClosedError("closed before download start")

        last_error: Optional[Exception] = None
        for attempt in range(1, DOWNLOAD_RETRY_ATTEMPTS + 1):
            log_debug(
                "files",
                f"download start file_id={message.document.file_id} "
                f"access_hash={message.document.access_hash} attempt={attempt}/{DOWNLOAD_RETRY_ATTEMPTS}"
            )
            try:
                async with self.download_lock:
                    if connection.closed:
                        raise SessionClosedError("closed before download lock")
                    started_at = time.perf_counter()
                    log_debug("files", f"download lock acquired file_id={message.document.file_id}")
                    download_result = await self.client.download_file(
                        message.document.file_id,
                        message.document.access_hash,
                    )
                    if connection.closed:
                        raise SessionClosedError("closed after download")
                    log_timing(
                        "download_file",
                        started_at,
                        f"file_id={message.document.file_id} attempt={attempt}",
                    )
                    log_debug(
                        "files",
                        f"download finished file_id={message.document.file_id} "
                        f"result_type={type(download_result).__name__} result={download_result}"
                    )
                return self.coerce_download_result(download_result)
            except SessionClosedError:
                raise
            except Exception as error:
                last_error = error
                log_debug(
                    "files",
                    f"download retry cid={connection.cid} file_id={message.document.file_id} "
                    f"attempt={attempt} error={error}"
                )
                if attempt < DOWNLOAD_RETRY_ATTEMPTS and not connection.closed:
                    await asyncio.sleep(DOWNLOAD_RETRY_DELAY_MS / 1000)

        if last_error is None:
            raise RuntimeError("download failed without explicit error")
        raise last_error

    def coerce_download_result(self, download_result: object) -> bytes:
        if isinstance(download_result, (bytes, bytearray)):
            return bytes(download_result)

        if isinstance(download_result, io.BytesIO):
            return download_result.getvalue()

        if hasattr(download_result, "read"):
            current_position = None
            with contextlib.suppress(Exception):
                current_position = download_result.tell()
                download_result.seek(0)

            data = download_result.read()

            if current_position is not None:
                with contextlib.suppress(Exception):
                    download_result.seek(current_position)

            if isinstance(data, str):
                return data.encode()
            return bytes(data)

        try:
            with open(download_result, "rb") as file_handle:
                return file_handle.read()
        finally:
            with contextlib.suppress(FileNotFoundError, TypeError):
                os.remove(download_result)

    async def flush_buffer(self, connection: TunnelConnection) -> None:
        log_debug(
            "events",
            f"flush recv start cid={connection.cid} recv_seq={connection.recv_seq} "
            f"buffered={sorted(connection.recv_buffer.keys())[:5]}"
        )
        while connection.recv_seq in connection.recv_buffer:
            chunk = connection.recv_buffer.pop(connection.recv_seq)
            current_seq = connection.recv_seq
            connection.recv_seq += 1

            try:
                log_debug(
                    "events",
                    f"write local cid={connection.cid} seq={current_seq} size={len(chunk)}"
                )
                connection.writer.write(chunk)
                await connection.writer.drain()
            except Exception:
                await self.close_connection(connection, "local_write_error")
                return

        await self.maybe_finish_remote_close(connection)

    async def maybe_finish_remote_close(self, connection: TunnelConnection) -> None:
        if connection.closed or connection.remote_close_reason is None:
            return

        last_seq = connection.remote_last_seq
        if last_seq is None:
            return

        log_debug(
            "close",
            f"check remote close cid={connection.cid} recv_seq={connection.recv_seq} "
            f"last_seq={last_seq}"
        )
        if connection.recv_seq > last_seq:
            log_debug("close", f"finish remote close cid={connection.cid}")
            await self.close_connection(
                connection,
                connection.remote_close_reason,
                notify_remote=False,
            )
            return

        await self.request_resend(connection, connection.recv_seq, "close_gap")

    async def send_ping(self) -> None:
        ping_id = str(uuid.uuid4())
        self.pending_pings[ping_id] = time.perf_counter()
        await self.send_payload(
            {
                "kind": "ping",
                "ping_id": ping_id,
            }
        )

    async def stats_loop(self) -> None:
        while True:
            await asyncio.sleep(STATS_INTERVAL_MS / 1000)
            now = time.perf_counter()
            elapsed = max(0.001, now - self.last_stats_at)
            tx_delta = self.total_tx_bytes - self.last_stats_tx_bytes
            rx_delta = self.total_rx_bytes - self.last_stats_rx_bytes
            tx_rate = tx_delta / elapsed
            rx_rate = rx_delta / elapsed
            self.last_stats_tx_bytes = self.total_tx_bytes
            self.last_stats_rx_bytes = self.total_rx_bytes
            self.last_stats_at = now
            if debug_enabled("stats"):
                ping_text = (
                    f"{self.last_ping_rtt_ms:.1f}ms"
                    if self.last_ping_rtt_ms is not None
                    else "n/a"
                )
                print(
                    "[stats] "
                    f"up={format_bytes_per_second(tx_rate)} "
                    f"down={format_bytes_per_second(rx_rate)} "
                    f"total_up={format_bytes(self.total_tx_bytes)} "
                    f"total_down={format_bytes(self.total_rx_bytes)} "
                    f"ping={ping_text} active={len(self.connections)}"
                )

    async def ping_loop(self) -> None:
        while True:
            await asyncio.sleep(PING_INTERVAL_MS / 1000)
            with contextlib.suppress(Exception):
                await self.send_ping()


def format_bytes(num_bytes: float) -> str:
    units = ["B", "KB", "MB", "GB"]
    value = float(num_bytes)
    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.1f}{unit}"
        value /= 1024
    return f"{value:.1f}GB"


def format_bytes_per_second(num_bytes_per_second: float) -> str:
    return f"{format_bytes(num_bytes_per_second)}/s"


tunnel = BaleTunnelClient(client, CHAT_ID)


@dp.message()
async def on_message(message: Message) -> None:
    await tunnel.handle_message(message)


async def read_exactly(reader: asyncio.StreamReader, size: int) -> bytes:
    data = await reader.readexactly(size)
    return data


async def read_socks_request(reader: asyncio.StreamReader) -> tuple[str, int]:
    header = await read_exactly(reader, 4)
    version, command, _, address_type = header

    if version != 5:
        raise ValueError("invalid socks version")

    if command != 1:
        raise NotImplementedError("only CONNECT is supported")

    if address_type == 1:
        host = str(ipaddress.IPv4Address(await read_exactly(reader, 4)))
    elif address_type == 3:
        domain_length = (await read_exactly(reader, 1))[0]
        host = (await read_exactly(reader, domain_length)).decode("utf-8")
    elif address_type == 4:
        host = str(ipaddress.IPv6Address(await read_exactly(reader, 16)))
    else:
        raise ValueError("unsupported address type")

    port = struct.unpack("!H", await read_exactly(reader, 2))[0]
    return host, port


def build_socks_reply(reply_code: int, bind_host: str = "0.0.0.0", bind_port: int = 0) -> bytes:
    try:
        packed_host = ipaddress.ip_address(bind_host).packed
    except ValueError:
        packed_host = b"\x00\x00\x00\x00"
        bind_host = "0.0.0.0"

    if ":" in bind_host and len(packed_host) == 16:
        address_type = 4
    else:
        address_type = 1
        packed_host = packed_host[:4]

    return b"".join(
        [
            b"\x05",
            bytes([reply_code]),
            b"\x00",
            bytes([address_type]),
            packed_host,
            struct.pack("!H", bind_port),
        ]
    )


def failure_code(error: Optional[str]) -> int:
    normalized = (error or "").lower()
    if normalized in {"connect_timeout", "connection_refused", "econnrefused"}:
        return 5
    if normalized in {"network_unreachable", "enetunreach"}:
        return 3
    if normalized in {
        "host_unreachable",
        "dns_failure",
        "enotfound",
        "eai_again",
        "ehostunreach",
    }:
        return 4
    return 1


async def pump_local_to_remote(
    reader: asyncio.StreamReader,
    connection: TunnelConnection,
) -> None:
    try:
        while not connection.closed:
            chunk = await reader.read(4096)
            if not chunk:
                break

            await tunnel.send_data(connection, chunk)
    except Exception:
        await tunnel.close_connection(connection, "local_read_error")
        return

    await tunnel.close_connection(connection, "local_eof")


async def handle_socks_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    connection = tunnel.create_connection(writer)

    try:
        version, method_count = await read_exactly(reader, 2)
        if version != 5:
            raise ValueError("invalid socks greeting")

        methods = await read_exactly(reader, method_count)
        if 0 not in methods:
            writer.write(b"\x05\xff")
            await writer.drain()
            return

        writer.write(b"\x05\x00")
        await writer.drain()

        host, port = await read_socks_request(reader)
        opened = await tunnel.open_connection(connection, host, port)

        if not opened:
            print(f"open failed for {host}:{port}: {connection.open_error}")
            writer.write(build_socks_reply(failure_code(connection.open_error)))
            await writer.drain()
            return

        sockname = writer.get_extra_info("sockname") or ("0.0.0.0", 0)
        writer.write(build_socks_reply(0, sockname[0], sockname[1]))
        await writer.drain()

        await pump_local_to_remote(reader, connection)
    except asyncio.IncompleteReadError:
        await tunnel.close_connection(connection, "client_disconnect")
    except NotImplementedError:
        writer.write(build_socks_reply(7))
        await writer.drain()
        await tunnel.close_connection(connection, "unsupported_command")
    except Exception:
        with contextlib.suppress(Exception):
            writer.write(build_socks_reply(1))
            await writer.drain()
        await tunnel.close_connection(connection, "client_error")
    finally:
        await tunnel.close_connection(connection, "session_end")


async def main() -> None:
    print("starting aiobale userbot...")
    await client.start(run_in_background=True)
    await asyncio.sleep(STARTUP_DELAY)
    print("aiobale userbot is ready")
    asyncio.create_task(tunnel.stats_loop())
    asyncio.create_task(tunnel.ping_loop())

    server = await asyncio.start_server(handle_socks_client, SOCKS_HOST, SOCKS_PORT)
    sockets = server.sockets or []
    bound = ", ".join(str(sock.getsockname()) for sock in sockets)
    print(f"socks5 proxy listening on {bound}")

    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

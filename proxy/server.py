"""Async HTTP/1.1 reverse proxy with a bounded, ownership-checked buffer pool.

Per connection the proxy runs two pump coroutines:

* ``read_pump`` turns the downstream request body into fixed-size pool blocks
  and queues :class:`BlockEntry` objects, pausing the client transport above
  the per-connection high watermark.
* ``upstream_pump`` owns the upstream socket lifecycle, replays buffered
  blocks on retry, releases blocks as soon as they are safe to recycle, and
  forwards the response back to the client.

Every block is referenced by exactly one live lease. Cancellation, upstream
failure and soft restart all funnel through one teardown path that discards
the connection's entries and reaps any lease still owned by the connection,
so a referenced block can never be reallocated and no block is leaked.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from dataclasses import dataclass
from typing import Optional

from .buffer_pool import BufferPool, Lease

log = logging.getLogger("proxy")

_EOF = object()
_HEADER_END = b"\r\n\r\n"


@dataclass(eq=False)
class BlockEntry:
    lease: Lease
    length: int
    conn_id: int
    released: bool = False

    def payload(self) -> bytes:
        return self.lease.read()

    def discard(self) -> bool:
        if self.released:
            return False
        self.lease.release()
        self.released = True
        return True


@dataclass
class ConnState:
    conn_id: int
    buffered: int = 0
    paused: bool = False
    transport: Optional[asyncio.BaseTransport] = None


@dataclass
class ProxyConfig:
    listen_host: str = "127.0.0.1"
    listen_port: int = 9000
    upstream_host: str = "127.0.0.1"
    upstream_port: int = 9100
    admin_host: str = "127.0.0.1"
    admin_port: int = 9200
    block_size: int = 64 * 1024
    block_count: int = 16
    high_watermark: int = 512 * 1024
    low_watermark: int = 128 * 1024
    retry_budget: int = 1
    replay_budget_bytes: Optional[int] = None
    replay_budget_blocks: int = 2
    acquire_timeout: float = 30.0
    bug: Optional[str] = None


class ChunkedDecoder:
    """Incremental chunked-transfer decoder over an asyncio StreamReader."""

    def __init__(self, reader: asyncio.StreamReader):
        self._reader = reader
        self._buf = bytearray()
        self._chunk_remaining = 0
        self._finished = False

    async def read(self, size: int) -> bytes:
        out = bytearray()
        while len(out) < size and not self._finished:
            if self._chunk_remaining == 0:
                size_line = await self._reader.readuntil(b"\r\n")
                chunk_size = int(size_line.split(b";", 1)[0].strip(), 16)
                if chunk_size == 0:
                    await self._reader.readuntil(b"\r\n")
                    self._finished = True
                    break
                self._chunk_remaining = chunk_size
            take = min(size - len(out), self._chunk_remaining)
            data = await self._reader.readexactly(take)
            out.extend(data)
            self._chunk_remaining -= len(data)
            if self._chunk_remaining == 0:
                await self._reader.readuntil(b"\r\n")
        return bytes(out)


def _parse_headers(blob: bytes) -> tuple[bytes, dict[str, str], bool]:
    head, _, _ = blob.partition(_HEADER_END)
    lines = head.split(b"\r\n")
    request_line = lines[0]
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        if sep:
            headers[name.decode().strip().lower()] = value.decode().strip()
    has_body = (
        "content-length" in headers
        or "chunked" in headers.get("transfer-encoding", "").lower()
    )
    return request_line, headers, has_body


class ProxyServer:
    def __init__(self, config: ProxyConfig, pool: Optional[BufferPool] = None):
        self.config = config
        self.pool = pool or BufferPool(config.block_size, config.block_count)
        self._server: Optional[asyncio.Server] = None
        self._admin_server: Optional[asyncio.Server] = None
        self._conn_tasks: dict[int, asyncio.Task] = {}
        self._next_conn_id = 0
        self._restart_lock = asyncio.Lock()
        self._stopping = asyncio.Event()
        self._request_count = 0
        self._active_connections = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client, self.config.listen_host,
            self.config.listen_port)
        self._admin_server = await asyncio.start_server(
            self._handle_admin, self.config.admin_host,
            self.config.admin_port)
        log.info("proxy listening on %s:%s -> %s:%s (admin %s:%s)",
                 self.config.listen_host, self.config.listen_port,
                 self.config.upstream_host, self.config.upstream_port,
                 self.config.admin_host, self.config.admin_port)

    async def serve_forever(self) -> None:
        await self._stopping.wait()

    async def shutdown(self) -> None:
        self._stopping.set()
        for task in list(self._conn_tasks.values()):
            task.cancel()
        if self._server:
            self._server.close()
        if self._admin_server:
            self._admin_server.close()
        if self._server:
            await self._server.wait_closed()
        if self._admin_server:
            await self._admin_server.wait_closed()
        for task in list(self._conn_tasks.values()):
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

    async def restart(self) -> dict:
        """Soft restart: stop accepting, tear down conns, prove pool empties."""
        async with self._restart_lock:
            old_server = self._server
            old_server.close()
            await old_server.wait_closed()
            for task in list(self._conn_tasks.values()):
                task.cancel()
            for task in list(self._conn_tasks.values()):
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
            before = self.pool.stats()
            await self.pool.drain(timeout=5.0)
            self.pool.audit()
            self._server = await asyncio.start_server(
                self._handle_client, self.config.listen_host,
                self.config.listen_port)
            after = self.pool.stats()
            return {
                "restarted": True,
                "leased_before_drain": before.leased_blocks,
                "leased_after_drain": after.leased_blocks,
                "reaped": before.leased_blocks - after.leased_blocks,
            }

    def stats(self) -> dict:
        s = self.pool.stats()
        return {
            "pool": s.__dict__,
            "active_connections": self._active_connections,
            "requests": self._request_count,
        }

    async def _handle_admin(self, reader: asyncio.StreamReader,
                            writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            command = line.decode().strip().upper()
            if command == "STATS":
                payload = json.dumps(self.stats())
            elif command == "RESTART":
                payload = json.dumps(await self.restart())
            elif command == "SHUTDOWN":
                payload = json.dumps({"shutting_down": True})
                writer.write(payload.encode() + b"\n")
                await writer.drain()
                writer.close()
                await self.shutdown()
                return
            else:
                payload = json.dumps({"error": f"unknown command {command}"})
            writer.write(payload.encode() + b"\n")
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass

    async def _handle_client(self, reader: asyncio.StreamReader,
                             writer: asyncio.StreamWriter) -> None:
        self._next_conn_id += 1
        conn_id = self._next_conn_id
        self._active_connections += 1
        state = ConnState(conn_id=conn_id, transport=writer.transport)
        entry_q: asyncio.Queue = asyncio.Queue()
        all_entries: set[BlockEntry] = set()
        task = asyncio.current_task()
        self._conn_tasks[conn_id] = task
        try:
            try:
                header_blob = await reader.readuntil(_HEADER_END)
            except asyncio.IncompleteReadError:
                return
            request_line, headers, has_body = _parse_headers(header_blob)
            self._request_count += 1
            if "100-continue" in headers.get("expect", "").lower():
                writer.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                await writer.drain()
            read_task = asyncio.create_task(
                self._read_pump(reader, entry_q, all_entries, state,
                                headers, has_body),
                name=f"read-{conn_id}")
            up_task = asyncio.create_task(
                self._upstream_pump(header_blob, entry_q, all_entries,
                                    state, writer),
                name=f"upstream-{conn_id}")
            results = await asyncio.gather(
                read_task, up_task, return_exceptions=True)
            for result in results:
                if isinstance(result, (asyncio.CancelledError, OSError,
                                       asyncio.IncompleteReadError,
                                       EOFError)):
                    continue
                if isinstance(result, Exception):
                    raise result
            # The response is fully written to the transport buffer; give the
            # event loop a chance to flush it before teardown closes the
            # socket, otherwise large responses are truncated at the client.
            await writer.drain()
            if writer.can_write_eof():
                writer.write_eof()
                await writer.drain()
        except (asyncio.CancelledError, ConnectionError,
                asyncio.IncompleteReadError, EOFError):
            pass
        except Exception:
            log.exception("connection %s failed", conn_id)
        finally:
            await self._teardown(conn_id, entry_q, all_entries, state,
                                 writer)
            self._conn_tasks.pop(conn_id, None)
            self._active_connections -= 1

    async def _teardown(self, conn_id: int, entry_q: asyncio.Queue,
                        all_entries: set[BlockEntry], state: ConnState,
                        writer: asyncio.StreamWriter) -> None:
        while True:
            try:
                item = entry_q.get_nowait()
            except asyncio.QueueEmpty:
                break
            if isinstance(item, BlockEntry):
                all_entries.add(item)
        for entry in list(all_entries):
            if entry.discard():
                state.buffered -= entry.length
        reaped = self.pool.reap_owner(conn_id)
        if reaped:
            log.warning("reaped %s orphaned leases on connection %s",
                        reaped, conn_id)
        if state.paused:
            try:
                state.transport.resume_reading()
            except (OSError, RuntimeError):
                pass
        writer.close()
        with contextlib.suppress(OSError, asyncio.CancelledError):
            await writer.wait_closed()
        self.pool.audit()

    async def _read_pump(self, reader: asyncio.StreamReader,
                         entry_q: asyncio.Queue,
                         all_entries: set[BlockEntry], state: ConnState,
                         headers: dict[str, str], has_body: bool) -> None:
        conn_id = state.conn_id
        block_size = self.config.block_size
        chunked = "chunked" in headers.get("transfer-encoding", "").lower()
        remaining = int(headers.get("content-length", "0")) if not chunked \
            else -1
        decoder = ChunkedDecoder(reader) if chunked else None
        try:
            while True:
                if chunked:
                    data = await decoder.read(block_size)
                    if not data:
                        break
                elif has_body and remaining > 0:
                    data = await reader.read(min(block_size, remaining))
                    if not data:
                        raise asyncio.IncompleteReadError(b"", remaining)
                    remaining -= len(data)
                else:
                    break
                view = memoryview(data)
                while view:
                    lease = await self.pool.acquire(
                        conn_id, timeout=self.config.acquire_timeout)
                    n = lease.write(view[:block_size])
                    view = view[n:]
                    entry = BlockEntry(lease=lease, length=n,
                                       conn_id=conn_id)
                    all_entries.add(entry)
                    state.buffered += n
                    await entry_q.put(entry)
                    self._maybe_pause(state)
            await entry_q.put(_EOF)
        except BaseException:
            await entry_q.put(_EOF)
            raise

    def _maybe_pause(self, state: ConnState) -> None:
        if not state.paused and state.buffered >= self.config.high_watermark:
            state.transport.pause_reading()
            state.paused = True

    def _maybe_resume(self, state: ConnState) -> None:
        if state.paused and state.buffered <= self.config.low_watermark:
            state.transport.resume_reading()
            state.paused = False

    async def _upstream_pump(self, header_blob: bytes,
                             entry_q: asyncio.Queue,
                             all_entries: set[BlockEntry],
                             state: ConnState,
                             client_writer: asyncio.StreamWriter) -> None:
        cfg = self.config
        # Independent byte copies retained for a possible upstream reconnect.
        # The pool blocks themselves are released as soon as they are written,
        # so retry bookkeeping can never pin the shared pool or deadlock
        # concurrent connections. The replay buffer is hard-bounded.
        replay_chunks: list[bytes] = []
        retained_bytes = 0
        replay_budget = cfg.replay_budget_bytes or (
            cfg.block_size * cfg.replay_budget_blocks)
        retry_allowed = cfg.retry_budget > 0
        attempts = 0
        responded = False
        up_reader = up_writer = None
        saw_eof = False

        def release_entry(entry: BlockEntry) -> None:
            if entry.discard():
                all_entries.discard(entry)
                state.buffered -= entry.length
                self._maybe_resume(state)

        try:
            while True:
                try:
                    up_reader, up_writer = await asyncio.open_connection(
                        cfg.upstream_host, cfg.upstream_port)
                    up_writer.write(header_blob)
                    await up_writer.drain()
                    for chunk in replay_chunks:
                        up_writer.write(chunk)
                    await up_writer.drain()
                    if saw_eof:
                        if up_writer.can_write_eof():
                            up_writer.write_eof()
                        await up_writer.drain()
                    body_finished = False
                    if not saw_eof:
                        while not body_finished:
                            item = await entry_q.get()
                            if item is _EOF:
                                saw_eof = True
                                body_finished = True
                                if up_writer.can_write_eof():
                                    up_writer.write_eof()
                                await up_writer.drain()
                                break
                            entry: BlockEntry = item
                            payload = entry.payload()
                            up_writer.write(payload)
                            # Coalesce writes; only apply backpressure when
                            # the transport buffer grows past the high
                            # watermark instead of forcing a round trip per
                            # block.
                            if up_writer.transport.get_write_buffer_size() > \
                                    cfg.high_watermark:
                                await up_writer.drain()
                            can_replay = (
                                retry_allowed
                                and retained_bytes + entry.length
                                <= replay_budget)
                            if can_replay:
                                replay_chunks.append(payload)
                                retained_bytes += entry.length
                            # The block is recycled immediately regardless of
                            # replay retention; the copy owns the replay.
                            if not can_replay:
                                retry_allowed = False
                            release_entry(entry)
                    resp_head = await up_reader.readuntil(_HEADER_END)
                    responded = True
                    replay_chunks.clear()
                    retained_bytes = 0
                    client_writer.write(resp_head)
                    await client_writer.drain()
                    while True:
                        chunk = await up_reader.read(65536)
                        if not chunk:
                            return
                        client_writer.write(chunk)
                        await client_writer.drain()
                except (OSError, asyncio.IncompleteReadError,
                        EOFError) as exc:
                    if up_writer is not None:
                        up_writer.close()
                        up_reader = up_writer = None
                    if retry_allowed and not responded and \
                            attempts < cfg.retry_budget:
                        attempts += 1
                        log.info("upstream attempt %s failed (%s); retrying",
                                 attempts, exc)
                        continue
                    client_writer.write(
                        b"HTTP/1.1 502 Bad Gateway\r\n"
                        b"Content-Length: 0\r\nConnection: close\r\n\r\n")
                    await client_writer.drain()
                    raise
        finally:
            replay_chunks.clear()
            if up_writer is not None:
                up_writer.close()

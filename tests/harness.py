"""Shared in-process harness: starts upstream + proxy on random loopback ports."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
from typing import Optional

from proxy.buffer_pool import BufferPool
from proxy.buggy_pool import BuggyBufferPool
from proxy.server import ProxyConfig, ProxyServer
from proxy.upstream import handle as upstream_handle, reset_flaky_state


def _free_port() -> int:
    import socket
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Harness:
    def __init__(self, block_size: int = 32 * 1024, block_count: int = 8,
                 bug: Optional[str] = None, retry_budget: int = 1,
                 high_watermark: int = 128 * 1024,
                 low_watermark: int = 64 * 1024,
                 acquire_timeout: float = 10.0,
                 replay_budget_blocks: Optional[int] = None,
                 replay_budget_bytes: Optional[int] = None):
        self.block_size = block_size
        self.block_count = block_count
        self.bug = bug
        self.retry_budget = retry_budget
        self.high_watermark = high_watermark
        self.low_watermark = low_watermark
        self.acquire_timeout = acquire_timeout
        self.replay_budget_blocks = replay_budget_blocks
        self.replay_budget_bytes = replay_budget_bytes
        self.proxy: Optional[ProxyServer] = None
        self.proxy_server = None
        self.upstream_server = None
        self.admin_addr = None
        self.proxy_addr = None

    async def __aenter__(self) -> "Harness":
        listen_port = _free_port()
        upstream_port = _free_port()
        admin_port = _free_port()
        reset_flaky_state()
        self.upstream_server = await asyncio.start_server(
            upstream_handle, "127.0.0.1", upstream_port)
        if self.bug:
            flags = {
                "reuse-referenced": dict(stale_write_allowed=True,
                                         zero_on_release=False),
                "leak-on-cancel": dict(leak_on_cancel=True),
                "stall-on-hwm": dict(stall_once_exhausted=True),
                "no-zero": dict(zero_on_release=False),
            }[self.bug]
            pool = BuggyBufferPool(self.block_size, self.block_count,
                                   **flags)
        else:
            pool = BufferPool(self.block_size, self.block_count)
        config = ProxyConfig(
            listen_host="127.0.0.1", listen_port=listen_port,
            upstream_host="127.0.0.1", upstream_port=upstream_port,
            admin_host="127.0.0.1", admin_port=admin_port,
            block_size=self.block_size, block_count=self.block_count,
            high_watermark=self.high_watermark,
            low_watermark=self.low_watermark,
            retry_budget=self.retry_budget,
            acquire_timeout=self.acquire_timeout,
            replay_budget_bytes=self.replay_budget_bytes,
            replay_budget_blocks=(self.replay_budget_blocks
                                  if self.replay_budget_blocks is not None
                                  else 1),
            bug=self.bug)
        self.proxy = ProxyServer(config, pool)
        await self.proxy.start()
        self.proxy_addr = ("127.0.0.1", listen_port)
        self.admin_addr = ("127.0.0.1", admin_port)
        return self

    async def __aexit__(self, *exc) -> None:
        await self.proxy.shutdown()
        self.upstream_server.close()
        await self.upstream_server.wait_closed()

    async def admin(self, command: str) -> dict:
        reader, writer = await asyncio.open_connection(*self.admin_addr)
        writer.write(command.encode() + b"\n")
        await writer.drain()
        line = await reader.readline()
        writer.close()
        with contextlib.suppress(OSError):
            await writer.wait_closed()
        return json.loads(line)

    def stats(self) -> dict:
        pass

    async def stats_async(self) -> dict:
        return await self.admin("STATS")


def request_bytes(target: str, body: bytes,
                  extra_headers: Optional[dict[str, str]] = None) -> bytes:
    headers = {
        "Host": "validator.local",
        "Content-Length": str(len(body)),
        "Connection": "close",
    }
    if extra_headers:
        headers.update(extra_headers)
    head = f"POST {target} HTTP/1.1\r\n".encode()
    head += b"".join(
        f"{k}: {v}\r\n".encode() for k, v in headers.items())
    return head + b"\r\n" + body


def parse_response(blob: bytes) -> tuple[dict[str, str], bytes]:
    head, _, body = blob.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status_parts = lines[0].split(b" ", 2)
    headers = {"status": status_parts[1].decode()}
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        if sep:
            headers[name.decode().strip().lower()] = value.decode().strip()
    if "content-length" in headers:
        body = body[:int(headers["content-length"])]
    return headers, body


async def raw_post(addr, request: bytes, *, slow_delay: float = 0.0,
                   chunk_size: int = 32768) -> bytes:
    reader, writer = await asyncio.open_connection(*addr)
    if slow_delay:
        for start in range(0, len(request), chunk_size):
            writer.write(request[start:start + chunk_size])
            await writer.drain()
            await asyncio.sleep(slow_delay)
    else:
        writer.write(request)
        await writer.drain()
    head = await reader.readuntil(b"\r\n\r\n")
    header_lines = head.split(b"\r\n")
    length = 0
    for line in header_lines[1:]:
        name, sep, value = line.partition(b":")
        if sep and name.decode().strip().lower() == "content-length":
            length = int(value.strip())
    body = bytearray()
    while len(body) < length:
        chunk = await reader.read(min(65536, length - len(body)))
        if not chunk:
            break
        body.extend(chunk)
    writer.close()
    with contextlib.suppress(OSError):
        await writer.wait_closed()
    return head + bytes(body)


async def post_with_cancel(addr, request: bytes, cancel_after: int,
                           hold: float = 0.2) -> None:
    """Send part of a request, cancel, then close the client socket."""
    reader, writer = await asyncio.open_connection(*addr)
    writer.write(request[:cancel_after])
    await writer.drain()
    await asyncio.sleep(hold)
    writer.close()
    with contextlib.suppress(OSError, asyncio.CancelledError):
        await writer.wait_closed()


def digest(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()

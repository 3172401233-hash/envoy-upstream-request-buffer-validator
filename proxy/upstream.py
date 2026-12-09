"""Configurable test upstream used by the validator scenarios.

Modes selected by the request path:

* ``/echo``      -> echoes the exact request body back, with digest headers
* ``/slow``      -> reads one small chunk per delay to force proxy buffering
* ``/drop``      -> closes the connection mid-request (retry scenario)
* ``/flaky``     -> drops once per process, succeeds on the next attempt
* ``/chunked``   -> accepts a chunked request body and echoes it
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging

log = logging.getLogger("upstream")

HEADER_END = b"\r\n\r\n"
_flaky_failed: set[str] = set()


def reset_flaky_state() -> None:
    _flaky_failed.clear()


def _parse(blob: bytes) -> tuple[bytes, dict[str, str]]:
    head, _, _ = blob.partition(HEADER_END)
    lines = head.split(b"\r\n")
    target = lines[0].split(b" ")[1].decode()
    headers = {}
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        if sep:
            headers[name.decode().strip().lower()] = value.decode().strip()
    return target, headers


async def handle(reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter) -> None:
    peer = writer.get_extra_info("peername")
    try:
        header_blob = await reader.readuntil(HEADER_END)
        target, headers = _parse(header_blob)
        chunked = "chunked" in headers.get("transfer-encoding", "").lower()
        content_length = int(headers.get("content-length", "0"))
        digest = hashlib.sha256()
        received = 0

        if target.startswith("/drop"):
            partial = min(content_length or 4096, 1024)
            if partial:
                await reader.readexactly(partial)
            writer.close()
            return

        if target.startswith("/flaky") and target not in _flaky_failed:
            # Fail immediately after headers, before consuming any body. This
            # is the clean retry case: nothing has been read upstream yet.
            _flaky_failed.add(target)
            writer.close()
            return

        delay = 0.02 if target.startswith("/slow") else 0.0
        step = 8192 if delay else 65536

        if chunked:
            body = bytearray()
            buf = bytearray()
            while True:
                size_line = await reader.readuntil(b"\r\n")
                chunk_size = int(size_line.split(b";", 1)[0].strip(), 16)
                if chunk_size == 0:
                    await reader.readuntil(b"\r\n")
                    break
                chunk = await reader.readexactly(chunk_size)
                await reader.readuntil(b"\r\n")
                body.extend(chunk)
                digest.update(chunk)
                received += len(chunk)
                if delay:
                    await asyncio.sleep(delay)
            payload = bytes(body)
        else:
            payload_chunks: list[bytes] = []
            while received < content_length:
                chunk = await reader.read(
                    min(step, content_length - received))
                if not chunk:
                    break
                payload_chunks.append(chunk)
                digest.update(chunk)
                received += len(chunk)
                if delay:
                    await asyncio.sleep(delay)
            payload = b"".join(payload_chunks)

        response_headers = (
            b"HTTP/1.1 200 OK\r\n"
            b"Connection: close\r\n"
            b"Content-Length: " + str(len(payload)).encode() + b"\r\n"
            b"X-Body-Sha256: " + digest.hexdigest().encode() + b"\r\n"
            b"X-Body-Length: " + str(received).encode() + b"\r\n\r\n")
        writer.write(response_headers)
        writer.write(payload)
        await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionError, EOFError):
        pass
    except Exception:
        log.exception("upstream request failed from %s", peer)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (OSError, asyncio.CancelledError):
            pass


async def serve(host: str, port: int) -> None:
    server = await asyncio.start_server(handle, host, port)
    log.info("upstream listening on %s:%s", host, port)
    async with server:
        await server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9100)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(serve(args.host, args.port))


if __name__ == "__main__":
    main()

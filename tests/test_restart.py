"""Soft in-process restart and hard subprocess restart recovery.

Covers the "process restart leaves half-packet buffers with no owner"
scenario from two angles:

* soft restart through the admin API proves every lease is drained and
  audited before the proxy accepts new connections;
* hard restart spawns the real proxy as a subprocess, kills it while an
  upload is in flight, restarts it on the same ports and proves the fresh
  process serves a clean request with a zeroed, fully available pool.
"""

import asyncio
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

from tests.harness import (Harness, parse_response, raw_post, request_bytes)

ROOT = Path(__file__).resolve().parent.parent


class SoftRestartTests(unittest.IsolatedAsyncioTestCase):

    async def test_admin_restart_drains_and_audits_pool(self) -> None:
        body = os.urandom(128 * 1024)
        async with Harness(block_size=32 * 1024, block_count=4) as h:
            result = await h.admin("RESTART")
            self.assertTrue(result["restarted"])
            self.assertEqual(result["leased_after_drain"], 0)
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)
            response = await raw_post(
                h.proxy_addr, request_bytes("/echo", body))
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(echoed, body)
            h.proxy.pool.audit()


@unittest.skipUnless(os.name == "posix", "subprocess signals require POSIX")
class HardRestartTests(unittest.IsolatedAsyncioTestCase):

    @staticmethod
    def _free_port() -> int:
        import socket
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]

    async def test_subprocess_kill_and_restart_recovers_cleanly(self) -> None:
        upstream_port = self._free_port()
        proxy_port = self._free_port()
        admin_port = self._free_port()

        upstream = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "proxy.upstream",
            "--host", "127.0.0.1", "--port", str(upstream_port),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        def spawn_proxy() -> subprocess.Popen:
            return subprocess.Popen(
                [sys.executable, "-m", "proxy.main",
                 "--listen-host", "127.0.0.1",
                 "--listen-port", str(proxy_port),
                 "--upstream-host", "127.0.0.1",
                 "--upstream-port", str(upstream_port),
                 "--admin-host", "127.0.0.1",
                 "--admin-port", str(admin_port),
                 "--block-size", "32768", "--block-count", "4"],
                cwd=ROOT,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        proxy = spawn_proxy()
        try:
            await self._wait_port(proxy_port)

            # In-flight upload interrupted by a hard kill (SIGKILL mimics a
            # crash; the OS releases all process memory including any
            # half-packet buffers).
            body = os.urandom(200 * 1024)
            upload = asyncio.create_task(raw_post(
                ("127.0.0.1", proxy_port),
                request_bytes("/slow", body),
                slow_delay=0.02, chunk_size=8192))
            await asyncio.sleep(0.1)
            proxy.kill()
            proxy.wait()
            with self.assertRaises((ConnectionError, OSError)):
                await upload

            # Restart on identical ports and prove a clean request succeeds.
            proxy = spawn_proxy()
            try:
                await self._wait_port(proxy_port)
                response = await raw_post(
                    ("127.0.0.1", proxy_port),
                    request_bytes("/echo", body))
                headers, echoed = parse_response(response)
                self.assertEqual(headers["status"], "200")
                self.assertEqual(echoed, body)

                stats = await self._admin_stats(admin_port)
                self.assertEqual(stats["pool"]["leased_blocks"], 0)
                self.assertEqual(
                    stats["pool"]["total_bytes_cap"], 4 * 32768)
                self.assertEqual(stats["requests"], 1)
            finally:
                proxy.terminate()
                proxy.wait()
        finally:
            upstream.terminate()
            await upstream.wait()

    @staticmethod
    async def _wait_port(port: int, timeout: float = 5.0) -> None:
        import socket
        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), 0.2):
                    return
            except OSError:
                await asyncio.sleep(0.05)
        raise TimeoutError(f"proxy on {port} did not start")

    @staticmethod
    async def _admin_stats(admin_port: int) -> dict:
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", admin_port)
        writer.write(b"STATS\n")
        await writer.drain()
        line = await reader.readline()
        writer.close()
        with __import__("contextlib").suppress(OSError):
            await writer.wait_closed()
        return json.loads(line)


if __name__ == "__main__":
    unittest.main()

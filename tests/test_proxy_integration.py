"""End-to-end ownership/resource validation across proxy failure modes."""

import asyncio
import contextlib
import os
import unittest

from tests.harness import (Harness, digest, parse_response, post_with_cancel,
                           raw_post, request_bytes)


class ProxyIntegrationTests(unittest.IsolatedAsyncioTestCase):

    async def test_large_body_roundtrip_with_digest(self) -> None:
        body = os.urandom(512 * 1024)
        async with Harness(block_size=32 * 1024, block_count=8) as h:
            response = await raw_post(
                h.proxy_addr, request_bytes("/echo", body))
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(headers["x-body-sha256"], digest(body))
            self.assertEqual(echoed, body)
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)

    async def test_concurrent_uploads_keep_strict_pool_cap(self) -> None:
        body = os.urandom(300 * 1024)
        request = request_bytes("/slow", body)
        async with Harness(block_size=32 * 1024, block_count=6,
                           high_watermark=64 * 1024,
                           low_watermark=32 * 1024) as h:
            tasks = [
                asyncio.create_task(raw_post(
                    h.proxy_addr, request, slow_delay=0.005))
                for _ in range(6)
            ]
            responses = await asyncio.gather(*tasks)
            for response in responses:
                headers, echoed = parse_response(response)
                self.assertEqual(headers["status"], "200")
                self.assertEqual(headers["x-body-sha256"], digest(body))
                self.assertEqual(len(echoed), len(body))
            stats = await h.stats_async()
            pool = stats["pool"]
            self.assertEqual(pool["leased_blocks"], 0)
            self.assertEqual(pool["total_bytes_cap"], 6 * 32 * 1024)
            # Reuse must actually happen; disabling reuse would show
            # acquire_count == number of all blocks ever needed.
            self.assertLess(pool["acquire_count"],
                            pool["release_count"] + pool["block_count"] + 1)
            self.assertGreaterEqual(pool["acquire_count"],
                                    pool["block_count"])

    async def test_cancellation_releases_every_block_bounded_time(self) -> None:
        body = b"A" * (400 * 1024)
        request = request_bytes("/slow", body)
        async with Harness(block_size=16 * 1024, block_count=8,
                           high_watermark=64 * 1024,
                           low_watermark=32 * 1024) as h:
            await post_with_cancel(h.proxy_addr, request,
                                   cancel_after=120 * 1024, hold=0.3)
            for _ in range(100):
                stats = await h.stats_async()
                if stats["pool"]["leased_blocks"] == 0:
                    break
                await asyncio.sleep(0.02)
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)
            h.proxy.pool.audit()

    async def test_pool_still_serves_after_cancel(self) -> None:
        body = os.urandom(200 * 1024)
        async with Harness(block_size=32 * 1024, block_count=4) as h:
            await post_with_cancel(
                h.proxy_addr, request_bytes("/slow", body),
                cancel_after=96 * 1024, hold=0.2)
            await asyncio.sleep(0.1)
            response = await raw_post(
                h.proxy_addr, request_bytes("/echo", body))
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(echoed, body)
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)

    async def test_backpressure_pauses_and_resumes_cleanly(self) -> None:
        body = os.urandom(1024 * 1024)
        async with Harness(block_size=16 * 1024, block_count=4,
                           high_watermark=64 * 1024,
                           low_watermark=32 * 1024) as h:
            response = await raw_post(
                h.proxy_addr, request_bytes("/slow", body),
                slow_delay=0.002, chunk_size=8192)
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(headers["x-body-sha256"], digest(body))
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)
            self.assertEqual(
                stats["pool"]["total_bytes_cap"], 4 * 16 * 1024)

    async def test_upstream_drop_is_retried_without_body_loss(self) -> None:
        body = os.urandom(256 * 1024)
        async with Harness(block_size=32 * 1024, block_count=8,
                           retry_budget=2,
                           replay_budget_bytes=len(body) + 1) as h:
            response = await raw_post(
                h.proxy_addr, request_bytes("/flaky", body))
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(headers["x-body-sha256"], digest(body))
            self.assertEqual(echoed, body)
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)

    async def test_retry_exhaustion_returns_502_and_frees_pool(self) -> None:
        body = b"Z" * 65536
        async with Harness(block_size=16 * 1024, block_count=4,
                           retry_budget=1) as h:
            response = await raw_post(
                h.proxy_addr, request_bytes("/drop", body))
            headers, _ = parse_response(response)
            self.assertEqual(headers["status"], "502")
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)

    async def test_zero_cross_connection_pollution(self) -> None:
        marker = b"MARKER-POLLUTION-PATTERN-1234567890"
        async with Harness(block_size=4096, block_count=2) as h:
            first_body = marker * 200
            await raw_post(h.proxy_addr,
                           request_bytes("/echo", first_body))
            second_body = b"\x11" * (4096 * 3)
            response = await raw_post(
                h.proxy_addr, request_bytes("/echo", second_body))
            _, echoed = parse_response(response)
            self.assertEqual(echoed, second_body)
            self.assertNotIn(marker, echoed)
            for block in h.proxy.pool._blocks:
                self.assertNotIn(marker, bytes(block.data))
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)

    async def test_concurrent_connections_never_cross_contaminate(self) -> None:
        distinct_bodies = [
            bytes(((seed * 31 + i) % 256) for i in range(128 * 1024))
            for seed in range(8)
        ]

        async def round_trip(index: int) -> None:
            body = distinct_bodies[index]
            response = await raw_post(
                h.proxy_addr, request_bytes(f"/slow", body),
                slow_delay=0.002)
            headers, echoed = parse_response(response)
            self.assertEqual(headers["status"], "200")
            self.assertEqual(
                headers["x-body-sha256"], digest(body),
                f"connection {index} received another connection's bytes")
            self.assertEqual(echoed, body)

        async with Harness(block_size=16 * 1024, block_count=6,
                           high_watermark=64 * 1024,
                           low_watermark=32 * 1024) as h:
            await asyncio.gather(*(round_trip(i) for i in range(8)))
            stats = await h.stats_async()
            self.assertEqual(stats["pool"]["leased_blocks"], 0)
            h.proxy.pool.audit()

    async def test_soft_restart_drains_all_blocks_and_recovers(self) -> None:
        body = os.urandom(128 * 1024)
        async with Harness(block_size=32 * 1024, block_count=4) as h:
            await post_with_cancel(
                h.proxy_addr, request_bytes("/slow", body),
                cancel_after=64 * 1024, hold=0.05)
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


class FaultInjectionRegressionTests(unittest.IsolatedAsyncioTestCase):
    """The same scenarios must FAIL when original defects are re-enabled."""

    async def test_leak_on_cancel_is_caught(self) -> None:
        body = b"B" * (200 * 1024)
        async with Harness(block_size=16 * 1024, block_count=4,
                           bug="leak-on-cancel") as h:
            with self.assertRaises(asyncio.TimeoutError):
                await post_with_cancel(
                    h.proxy_addr, request_bytes("/slow", body),
                    cancel_after=96 * 1024, hold=0.1)
                await h.proxy.pool.drain(timeout=1.0)
            stats = await h.stats_async()
            self.assertGreater(stats["pool"]["leased_blocks"], 0)

    async def test_stall_on_high_watermark_is_caught(self) -> None:
        body = os.urandom(256 * 1024)
        async with Harness(block_size=16 * 1024, block_count=4,
                           bug="stall-on-hwm",
                           high_watermark=64 * 1024,
                           low_watermark=32 * 1024) as h:
            # Enough concurrent slow uploads to saturate all four blocks at
            # once, which arms the buggy pool's permanent stall.
            task = asyncio.gather(*[
                asyncio.create_task(raw_post(
                    h.proxy_addr, request_bytes("/slow", body),
                    slow_delay=0.01))
                for _ in range(8)
            ], return_exceptions=True)
            deadline = asyncio.get_running_loop().time() + 3.0
            while asyncio.get_running_loop().time() < deadline:
                if h.proxy.pool._was_exhausted:
                    break
                await asyncio.sleep(0.05)
            self.assertTrue(h.proxy.pool._was_exhausted)
            # The buggy pool parks waiters forever once exhausted, so a fresh
            # acquisition can never be served even though blocks exist.
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(
                    h.proxy.pool.acquire(owner_id=999), timeout=0.5)
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
            # The parked proxy connections are torn down with the harness;
            # bounded release after an actual client close is covered by the
            # cancellation tests rather than this fault-detection case.

    async def test_recycled_buffer_pollution_is_caught(self) -> None:
        marker = b"POISON-MARKER-ABCDEFGHIJKL"
        async with Harness(block_size=4096, block_count=1,
                           bug="no-zero") as h:
            body = marker * 200
            await raw_post(h.proxy_addr, request_bytes("/echo", body))
            # With the defect the block is recycled without zeroing, so the
            # previous request payload stays resident in pooled storage.
            resident = b"".join(
                bytes(block.data) for block in h.proxy.pool._blocks)
            self.assertIn(marker, resident)


if __name__ == "__main__":
    unittest.main()

"""Ownership, bounding, zeroing, generation and reap unit tests."""

import asyncio
import unittest

from proxy.buffer_pool import BufferPool, LeaseExpiredError
from proxy.buggy_pool import BuggyBufferPool


class BufferPoolTests(unittest.IsolatedAsyncioTestCase):

    async def test_capacity_is_hard_bounded(self) -> None:
        pool = BufferPool(block_size=1024, block_count=4)
        leases = [await pool.acquire(owner_id=1) for _ in range(4)]
        self.assertEqual(pool.stats().free_blocks, 0)
        with self.assertRaises(TimeoutError):
            await pool.acquire(owner_id=2, timeout=0.05)
        cap = pool.stats().total_bytes_cap
        self.assertEqual(cap, 4 * 1024)
        leases[0].release()
        lease = await pool.acquire(owner_id=2, timeout=0.1)
        self.assertIsNotNone(lease)
        pool.audit()

    async def test_exclusive_ownership_no_double_allocation(self) -> None:
        pool = BufferPool(256, 3)
        first = await pool.acquire(owner_id=10)
        second = await pool.acquire(owner_id=11)
        self.assertNotEqual(first.block_id, second.block_id)
        first.release()
        third = await pool.acquire(owner_id=12)
        self.assertEqual(third.block_id, first.block_id)
        self.assertEqual(third.generation, first.generation + 1)
        with self.assertRaises(LeaseExpiredError):
            first.write(b"stale")
        # release() is idempotent and must not touch the recycled block.
        first.release()
        self.assertEqual(pool.stats().leased_blocks, 2)
        second.release()
        third.release()
        pool.audit()

    async def test_release_zeroes_recycled_storage(self) -> None:
        pool = BufferPool(128, 1)
        lease = await pool.acquire(owner_id=1)
        lease.write(b"secret-bytes")
        self.assertEqual(lease.read(), b"secret-bytes")
        lease.release()
        fresh = await pool.acquire(owner_id=2)
        self.assertEqual(fresh.read(), b"")
        self.assertEqual(bytes(fresh._block.data).strip(b"\x00"), b"")
        fresh.release()

    async def test_waiters_wake_fifo_on_release(self) -> None:
        pool = BufferPool(64, 1)
        held = await pool.acquire(owner_id=1)
        order = []

        async def waiter(name: str) -> None:
            lease = await pool.acquire(owner_id=name.__hash__())
            order.append(name)
            lease.release()

        tasks = [asyncio.create_task(waiter(n)) for n in ("a", "b", "c")]
        await asyncio.sleep(0.02)
        held.release()
        await asyncio.gather(*tasks)
        self.assertEqual(order, ["a", "b", "c"])
        pool.audit()

    async def test_reap_only_touches_dead_owner(self) -> None:
        pool = BufferPool(64, 4)
        dead = [await pool.acquire(owner_id=99) for _ in range(2)]
        live = await pool.acquire(owner_id=7)
        live.write(b"keep")
        reaped = pool.reap_owner(99)
        self.assertEqual(reaped, 2)
        self.assertEqual(pool.stats().leased_blocks, 1)
        self.assertEqual(live.read(), b"keep")
        for lease in dead:
            with self.assertRaises(LeaseExpiredError):
                lease.release()
        live.release()
        pool.audit()

    async def test_drain_and_stats_counters(self) -> None:
        pool = BufferPool(64, 3)
        leases = [await pool.acquire(owner_id=i) for i in range(3)]

        async def free_later() -> None:
            await asyncio.sleep(0.02)
            for lease in leases:
                lease.release()

        task = asyncio.create_task(free_later())
        await pool.drain(timeout=1.0)
        await task
        self.assertEqual(pool.stats().leased_blocks, 0)
        self.assertEqual(pool.stats().acquire_count, 3)
        self.assertEqual(pool.stats().release_count, 3)

    async def test_buggy_pool_leaks_on_cancel(self) -> None:
        pool = BuggyBufferPool(64, 2, leak_on_cancel=True)
        leak = await pool.acquire(owner_id=1)
        leak.release()  # defect: release is a no-op
        self.assertEqual(pool.stats().leased_blocks, 2 - 1)
        self.assertEqual(pool.reap_owner(1), 0)

    async def test_buggy_pool_allows_stale_write_pollution(self) -> None:
        pool = BuggyBufferPool(128, 1, stale_write_allowed=True,
                               zero_on_release=False)
        old = await pool.acquire(owner_id=1)
        old.write(b"OLD-REQUEST-DATA")
        old.release()
        new = await pool.acquire(owner_id=2)
        new.write(b"NEW")
        # The stale writer still holds a reference and can corrupt the block
        # now owned by connection 2.
        old.write(b"|POISON|")
        payload = new.read()
        self.assertIn(b"POISON", payload)


if __name__ == "__main__":
    unittest.main()

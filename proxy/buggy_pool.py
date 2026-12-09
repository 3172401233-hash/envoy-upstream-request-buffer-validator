"""Fault-injecting pool that reproduces the original production defects.

This pool is used only by the regression tests to prove that the validator
catches each class of bug. It deliberately weakens the ownership rules of
:class:`proxy.buffer_pool.BufferPool`:

* ``stale_write_allowed`` mimics a buffer that is still being written by an
  async upstream writer after it was reallocated to another connection:
  generation checks are bypassed and bytes land in recycled storage.
* ``zero_on_release=False`` leaves previous request bytes in recycled blocks,
  reproducing cross-connection data pollution.
* ``leak_on_cancel`` turns release into a no-op, reproducing half-packet
  buffers that nobody frees after cancellation / restart.
* ``stall_once_exhausted`` permanently parks every waiter after the pool has
  been full once, reproducing a proxy that never resumes forwarding after a
  high-watermark pause.
"""

from __future__ import annotations

import asyncio

from .buffer_pool import BufferPool, Lease


class BuggyLease(Lease):
    def __init__(self, *args, stale_write_allowed: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self._stale_write_allowed = stale_write_allowed

    def write(self, data: bytes) -> int:
        if self._stale_write_allowed:
            block = self._block
            room = len(block.data) - block.view_len
            n = min(room, len(data))
            if n:
                block.data[block.view_len:block.view_len + n] = data[:n]
                block.view_len += n
            return n
        return super().write(data)


class BuggyBufferPool(BufferPool):
    def __init__(self, block_size: int, block_count: int,
                 zero_on_release: bool = True,
                 stale_write_allowed: bool = False,
                 leak_on_cancel: bool = False,
                 stall_once_exhausted: bool = False):
        super().__init__(block_size, block_count,
                         zero_on_release=zero_on_release)
        self._stale_write_allowed = stale_write_allowed
        self._leak_on_cancel = leak_on_cancel
        self._stall_once_exhausted = stall_once_exhausted
        self._was_exhausted = False
        self._loop = asyncio.get_running_loop()

    async def acquire(self, owner_id: int, timeout=None) -> Lease:
        if self._stall_once_exhausted and self._was_exhausted:
            # Defect: the high-watermark resume path is broken. The first
            # time the pool saturates, every later acquisition parks forever,
            # so the proxy stops forwarding even after blocks are freed.
            stall = self._loop.create_future()
            try:
                await stall
            except asyncio.CancelledError:
                # Teardown must still be able to cancel a parked waiter.
                raise
        if not self._free:
            self._was_exhausted = True
        base = await super().acquire(owner_id, timeout=timeout)
        return BuggyLease(base._pool, base._block, base._generation,
                          owner_id,
                          stale_write_allowed=self._stale_write_allowed)

    def _release(self, lease: Lease) -> None:
        if self._leak_on_cancel:
            # Defect: cancelled/restarted connections never return blocks.
            return
        if self._stale_write_allowed:
            block = lease._block
            if self._zero_on_release:
                block.data[:] = b"\x00" * self.block_size
            block.view_len = 0
            block.leased = False
            block.owner = None
            if block not in self._free:
                self._free.append(block)
            self._release_count += 1
            self._wake_one()
            return
        super()._release(lease)

    def reap_owner(self, owner_id: int) -> int:
        if self._leak_on_cancel:
            return 0
        return super().reap_owner(owner_id)

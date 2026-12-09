"""Fixed-capacity byte-block buffer pool with exclusive lease ownership.

Ownership rules enforced here:

* A block is handed out through exactly one :class:`Lease` at a time.
* A lease carries a monotonically increasing generation, so a stale writer
  holding an old lease can never write into or release a block that has been
  recycled for another connection.
* Blocks are zeroed on release so recycled storage cannot carry bytes from a
  previous request into a new one.
* Total pooled memory is bounded by ``block_size * block_count``; ``acquire``
  waits instead of growing the pool.
* Every live lease is registered with an owner id; a crashed coroutine's
  leases are reaped without ever touching leases that are still referenced.
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from typing import Optional


class LeaseExpiredError(RuntimeError):
    """Raised when a stale lease is used after its block was reallocated."""


@dataclass
class _Block:
    block_id: int
    data: bytearray
    generation: int = 0
    leased: bool = False
    owner: Optional[int] = None
    view_len: int = 0


@dataclass
class PoolStats:
    block_size: int
    block_count: int
    free_blocks: int
    leased_blocks: int
    acquire_count: int
    release_count: int
    lease_waiters: int
    reap_count: int
    total_bytes_cap: int


class Lease:
    """Exclusive, generation-checked handle to one pool block."""

    def __init__(self, pool: "BufferPool", block: _Block, generation: int,
                 owner_id: int):
        self._pool = pool
        self._block = block
        self._generation = generation
        self._owner_id = owner_id
        self._released = False

    @property
    def block_id(self) -> int:
        return self._block.block_id

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def owner_id(self) -> int:
        return self._owner_id

    @property
    def alive(self) -> bool:
        return self._block.generation == self._generation and not self._released

    def write(self, data) -> int:
        """Append ``data`` to the block; fails loudly on a stale lease."""
        if not self.alive:
            raise LeaseExpiredError(
                f"stale write on block {self._block.block_id} "
                f"(lease gen {self._generation}, current "
                f"gen {self._block.generation})")
        room = len(self._block.data) - self._block.view_len
        n = min(room, len(data))
        if n:
            start = self._block.view_len
            self._block.data[start:start + n] = data[:n]
            self._block.view_len += n
        return n

    def read(self) -> bytes:
        if not self.alive:
            raise LeaseExpiredError(
                f"stale read on block {self._block.block_id}")
        return bytes(self._block.data[:self._block.view_len])

    def release(self) -> None:
        if self._released:
            return
        self._pool._release(self)
        self._released = True

    def __enter__(self) -> "Lease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


class BufferPool:
    """Bounded pool of fixed-size byte blocks with strict ownership."""

    def __init__(self, block_size: int, block_count: int,
                 zero_on_release: bool = True):
        if block_size <= 0 or block_count <= 0:
            raise ValueError("block_size and block_count must be positive")
        self.block_size = block_size
        self.block_count = block_count
        self._zero_on_release = zero_on_release
        self._blocks = [
            _Block(block_id=i, data=bytearray(block_size))
            for i in range(block_count)
        ]
        self._free: list[_Block] = list(self._blocks)
        self._waiters: deque[asyncio.Future] = deque()
        self._acquire_count = 0
        self._release_count = 0
        self._reap_count = 0
        self._lock = asyncio.Lock()

    async def acquire(self, owner_id: int,
                      timeout: Optional[float] = None) -> Lease:
        """Wait for a free block and return an exclusive lease."""
        loop = asyncio.get_running_loop()
        # Fast path: the event loop is single-threaded, so popping an
        # available block needs no lock and avoids lock churn on the hot
        # streaming path. Only an empty pool takes the lock and parks.
        if self._free and not self._waiters:
            block = self._free.pop()
            block.leased = True
            block.owner = owner_id
            block.generation += 1
            block.view_len = 0
            self._acquire_count += 1
            return Lease(self, block, block.generation, owner_id)
        deadline = None if timeout is None else loop.time() + timeout
        while True:
            async with self._lock:
                if self._free:
                    block = self._free.pop()
                    block.leased = True
                    block.owner = owner_id
                    block.generation += 1
                    block.view_len = 0
                    self._acquire_count += 1
                    return Lease(self, block, block.generation, owner_id)
                future: asyncio.Future = loop.create_future()
                self._waiters.append(future)
            remaining = None
            if deadline is not None:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError("buffer pool acquire timed out")
            try:
                await asyncio.wait_for(future, timeout=remaining)
            finally:
                if not future.done():
                    try:
                        self._waiters.remove(future)
                    except ValueError:
                        pass

    def _release(self, lease: Lease) -> None:
        block = lease._block
        if block.generation != lease._generation:
            raise LeaseExpiredError(
                f"stale release on block {block.block_id}")
        if not block.leased or block.owner != lease._owner_id:
            raise LeaseExpiredError(
                f"block {block.block_id} is not leased to "
                f"{lease._owner_id}")
        if self._zero_on_release:
            self._zero_used(block)
        block.view_len = 0
        block.leased = False
        block.owner = None
        self._free.append(block)
        self._release_count += 1
        if self._waiters:
            self._wake_one()

    @staticmethod
    def _zero_used(block: _Block) -> None:
        # Only the bytes actually written carry request data, so clearing
        # that range is sufficient to prevent cross-connection leakage while
        # avoiding a full-block memory write on every release.
        if block.view_len:
            block.data[:block.view_len] = b"\x00" * block.view_len

    def _wake_one(self) -> None:
        while self._waiters:
            future = self._waiters.popleft()
            if not future.done():
                future.set_result(None)
                return

    def reap_owner(self, owner_id: int) -> int:
        """Release everything still leased to a dead owner.

        Only leases whose current owner matches are touched; blocks that have
        already been released and recycled to another connection are left
        alone because their owner/generation no longer match.
        """
        reaped = 0
        for block in self._blocks:
            if block.leased and block.owner == owner_id:
                if self._zero_on_release:
                    self._zero_used(block)
                block.view_len = 0
                block.leased = False
                block.owner = None
                self._free.append(block)
                self._release_count += 1
                reaped += 1
                self._reap_count += 1
        for _ in range(reaped):
            self._wake_one()
        return reaped

    def audit(self) -> None:
        """Raise if pool invariants are violated (used by tests)."""
        leased = [b for b in self._blocks if b.leased]
        free = [b for b in self._blocks if not b.leased]
        if len(leased) + len(free) != self.block_count:
            raise AssertionError("block count mismatch")
        if sorted(b.block_id for b in self._free) != sorted(
                b.block_id for b in free):
            raise AssertionError("free list diverges from block state")
        seen: set[int] = set()
        for block in leased:
            if block.owner is None:
                raise AssertionError(
                    f"leased block {block.block_id} has no owner")
            if block.block_id in seen:
                raise AssertionError(
                    f"block {block.block_id} leased twice")
            seen.add(block.block_id)

    def stats(self) -> PoolStats:
        leased = sum(1 for b in self._blocks if b.leased)
        return PoolStats(
            block_size=self.block_size,
            block_count=self.block_count,
            free_blocks=self.block_count - leased,
            leased_blocks=leased,
            acquire_count=self._acquire_count,
            release_count=self._release_count,
            lease_waiters=len(self._waiters),
            reap_count=self._reap_count,
            total_bytes_cap=self.block_size * self.block_count,
        )

    async def drain(self, timeout: float = 5.0) -> None:
        """Wait until all leases are returned (used by restart/shutdown)."""

        async def _until_empty() -> None:
            while any(b.leased for b in self._blocks):
                await asyncio.sleep(0.005)

        await asyncio.wait_for(_until_empty(), timeout=timeout)

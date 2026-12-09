"""Entry point wiring :class:`ProxyServer` to a CLI and signal lifecycle."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal

from .buggy_pool import BuggyBufferPool
from .buffer_pool import BufferPool
from .server import ProxyConfig, ProxyServer

BUG_FLAGS = {
    # original defect: recycled buffer written by a stale async writer
    "reuse-referenced": dict(stale_write_allowed=True,
                             zero_on_release=False),
    # original defect: half-packet buffers never freed after cancel/restart
    "leak-on-cancel": dict(leak_on_cancel=True),
    # original defect: high-watermark pause never resumes
    "stall-on-hwm": dict(stall_once_exhausted=True),
    # original defect: previous request bytes survive into recycled blocks
    "no-zero": dict(zero_on_release=False),
}


def build_pool(args: argparse.Namespace) -> BufferPool:
    if args.bug:
        if args.bug not in BUG_FLAGS:
            raise SystemExit(f"unknown bug flag: {args.bug}")
        return BuggyBufferPool(args.block_size, args.block_count,
                               **BUG_FLAGS[args.bug])
    return BufferPool(args.block_size, args.block_count)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bounded-buffer HTTP proxy")
    parser.add_argument("--listen-host", default="127.0.0.1")
    parser.add_argument("--listen-port", type=int, default=9000)
    parser.add_argument("--upstream-host", default="127.0.0.1")
    parser.add_argument("--upstream-port", type=int, default=9100)
    parser.add_argument("--admin-host", default="127.0.0.1")
    parser.add_argument("--admin-port", type=int, default=9200)
    parser.add_argument("--block-size", type=int, default=64 * 1024)
    parser.add_argument("--block-count", type=int, default=16)
    parser.add_argument("--high-watermark", type=int, default=512 * 1024)
    parser.add_argument("--low-watermark", type=int, default=128 * 1024)
    parser.add_argument("--retry-budget", type=int, default=1)
    parser.add_argument("--acquire-timeout", type=float, default=30.0)
    parser.add_argument("--bug", choices=sorted(BUG_FLAGS), default=None)
    return parser.parse_args()


async def amain() -> None:
    args = parse_args()
    config = ProxyConfig(
        listen_host=args.listen_host,
        listen_port=args.listen_port,
        upstream_host=args.upstream_host,
        upstream_port=args.upstream_port,
        admin_host=args.admin_host,
        admin_port=args.admin_port,
        block_size=args.block_size,
        block_count=args.block_count,
        high_watermark=args.high_watermark,
        low_watermark=args.low_watermark,
        retry_budget=args.retry_budget,
        acquire_timeout=args.acquire_timeout,
        bug=args.bug,
    )
    pool = build_pool(args)
    server = ProxyServer(config, pool)
    await server.start()
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    def _signal() -> None:
        stop.set()

    for sig in ("SIGINT", "SIGTERM"):
        try:
            loop.add_signal_handler(getattr(signal, sig), _signal)
        except NotImplementedError:
            pass

    async def _wait_stop() -> None:
        await stop.wait()
        await server.shutdown()

    await _wait_stop()


def main() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(amain())


if __name__ == "__main__":
    main()

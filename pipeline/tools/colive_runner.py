"""
pipeline/tools/colive_runner.py
T14 lever (4) v2: in-process replacement for stream_drain.py's cross-process
polling, which was live-validated 2026-07-30 to be architecturally broken --
DuckDB's single-writer file lock means a second OS process cannot even open a
read-only connection while another process holds a read-write one, so no
lever-(4) upstream/downstream pairing across separate processes can ever
overlap (see pending_task.md's T14 entry for the direct reproduction).

`pipe run-many` already proved (T14, 2026-07-17) that multiple coroutines in
ONE process, each on its own conn.cursor() of a single shared connection, can
read/write the same DuckDB file concurrently without hitting that lock. What
plain run-many is missing for a true producer/consumer pairing like
segment.vad_cut -> pregate.snr is that every node's discover() is a one-time
snapshot at the top of its run_*() call: a downstream node started alongside
a producer that hasn't written anything yet just finds an empty backlog and
returns immediately, never seeing rows the producer commits afterward.

This module's fix: run the upstream coroutine once as a background asyncio
Task, and re-invoke the downstream coroutine factory on a poll interval
(constructing a FRESH coroutine each time -- a coroutine object can only be
awaited once) for as long as the upstream Task is still alive, then do one
final downstream pass after it completes to drain anything that landed at
the very end.

This only overlaps real wall-clock work if the coroutines involved actually
`await` somewhere in their hot loop -- a coroutine that runs a fully
synchronous stretch (e.g. blocking on `concurrent.futures.Future.result()`
instead of `await asyncio.wrap_future(...)`) monopolizes the single-threaded
event loop and starves every other task sharing it, colive's poll included.
segment.vad_cut and pregate.snr were both fixed for this alongside colive's
introduction -- see their run_* functions in pipeline/nodes/segment.py.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Awaitable, Callable


async def run_colive(
    *,
    upstream_coro: Awaitable,
    downstream_coro_factory: Callable[[], Awaitable],
    poll_interval_s: float,
    log_path: Path | None = None,
) -> dict:
    """upstream_coro: a single coroutine/awaitable, run exactly once as a
    background Task. downstream_coro_factory: zero-arg callable returning a
    fresh awaitable each call -- invoked once per poll while upstream is
    still running, plus exactly one final call after it finishes."""
    log_file = None
    if log_path:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_file = log_path.open("a", encoding="utf-8")

    def log(msg: str) -> None:
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        line = f"{stamp} {msg}"
        print(line)
        if log_file:
            log_file.write(line + "\n")
            log_file.flush()

    try:
        upstream_task = asyncio.ensure_future(upstream_coro)
        polls: list[dict] = []
        poll_n = 0
        log("colive: upstream launched, entering poll loop")
        while not upstream_task.done():
            await asyncio.wait({upstream_task}, timeout=poll_interval_s)
            if upstream_task.done():
                break
            poll_n += 1
            log(f"Poll {poll_n}: draining downstream (upstream still running)")
            result = await downstream_coro_factory()
            polls.append({"poll": poll_n, "result": result})
            log(f"Poll {poll_n} result: {result}")

        upstream_result = await upstream_task
        log(f"Upstream finished: {upstream_result} -- final drain")
        final_result = await downstream_coro_factory()
        log(f"Final drain result: {final_result}")

        return {
            "upstream_result": upstream_result,
            "polls": polls,
            "final_drain": final_result,
        }
    finally:
        if log_file:
            log_file.close()

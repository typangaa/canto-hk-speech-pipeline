"""
T14 lever (4) v2 -- pipeline/tools/colive_runner.py and the event-loop-yielding
fix in segment.vad_cut / pregate.snr that makes it possible.

Live-validated 2026-07-30: `chain stream` (T14 lever 4, cross-process polling)
fails outright -- DuckDB's single-writer file lock means a second OS process
can't even open a read-only connection while another process holds a
read-write one. `run-many` already proved multiple coroutines sharing ONE
connection (via .cursor()) can read/write concurrently within a single
process, but that alone isn't enough: segment.vad_cut and pregate.snr used to
block the event loop synchronously for their entire ThreadPoolExecutor batch
(`fut.result()` / `pool.map()`, no `await` inside the hot loop), so pairing
them with anything else via asyncio.gather() ran sequentially in practice,
just disguised as "concurrent". These tests prove: (1) colive_runner's poll
engine drains downstream repeatedly while upstream is alive, and (2) the two
node functions now genuinely yield control mid-batch instead of monopolizing
the loop.
"""
import asyncio
import time

import duckdb
import pytest

import pipeline.nodes.segment as segment
from pipeline.catalog.catalog import init_schema
from pipeline.tools.colive_runner import run_colive


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


# ---------------------------------------------------------------------------
# run_colive() -- pure poll engine, no DB/DAG-node involvement
# ---------------------------------------------------------------------------

async def _slow_upstream(ticks: list, n_sleeps: int, sleep_s: float):
    for _ in range(n_sleeps):
        await asyncio.sleep(sleep_s)
    return {"processed": n_sleeps}


def test_run_colive_polls_downstream_while_upstream_runs():
    ticks: list = []
    drain_calls: list = []

    async def downstream_factory():
        drain_calls.append(len(drain_calls))
        return {"drained": len(drain_calls)}

    async def scenario():
        upstream = _slow_upstream(ticks, n_sleeps=6, sleep_s=0.03)
        return await run_colive(
            upstream_coro=upstream,
            downstream_coro_factory=downstream_factory,
            poll_interval_s=0.05,
        )

    result = asyncio.run(scenario())
    assert result["upstream_result"] == {"processed": 6}
    # At least one mid-run poll happened (upstream ran ~0.18s at 0.05s polls).
    assert len(result["polls"]) >= 1
    # Exactly one extra call beyond the mid-run polls: the final drain pass.
    assert len(drain_calls) == len(result["polls"]) + 1
    assert result["final_drain"] == {"drained": len(drain_calls)}


def test_run_colive_still_does_final_drain_when_upstream_finishes_before_first_poll():
    drain_calls: list = []

    async def downstream_factory():
        drain_calls.append(1)
        return {"drained": True}

    async def scenario():
        async def fast_upstream():
            return {"processed": 0}

        return await run_colive(
            upstream_coro=fast_upstream(),
            downstream_coro_factory=downstream_factory,
            poll_interval_s=10,  # would never fire within the test
        )

    result = asyncio.run(scenario())
    assert result["polls"] == []
    assert len(drain_calls) == 1  # final drain still ran exactly once
    assert result["final_drain"] == {"drained": True}


def test_run_colive_propagates_upstream_exception():
    async def boom():
        raise RuntimeError("upstream failed")

    async def downstream_factory():
        return {}

    async def scenario():
        return await run_colive(
            upstream_coro=boom(),
            downstream_coro_factory=downstream_factory,
            poll_interval_s=10,
        )

    with pytest.raises(RuntimeError, match="upstream failed"):
        asyncio.run(scenario())


# ---------------------------------------------------------------------------
# segment.vad_cut / pregate.snr -- must yield control mid-batch, not
# monopolize the event loop for the whole ThreadPoolExecutor run
# ---------------------------------------------------------------------------

def _seed_diarize_backlog(conn, n: int):
    for i in range(n):
        raw_id = f"raw{i:03d}"
        conn.execute(
            "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
            "VALUES (?, 0, 0.0, 5.0, 'spk_0')",
            [raw_id],
        )


def _seed_pregate_backlog(conn, n: int):
    for i in range(n):
        seg_id = f"seg{i:03d}"
        conn.execute(
            "INSERT INTO segments (id, audio_path, source, duration_sec, raw_id) "
            "VALUES (?, ?, 'podcast', 5.0, ?)",
            [seg_id, f"/tmp/{seg_id}.flac", f"raw{i:03d}"],
        )


async def _run_with_ticker(coro, tick_interval_s: float):
    """Run `coro` concurrently with a ticker that increments a counter every
    `tick_interval_s`. Returns (coro_result, tick_count). A tick_count of 0
    means the event loop never got a chance to run the ticker -- i.e. `coro`
    monopolized the loop instead of yielding."""
    ticks = 0
    stop = False

    async def ticker():
        nonlocal ticks
        while not stop:
            await asyncio.sleep(tick_interval_s)
            ticks += 1

    ticker_task = asyncio.ensure_future(ticker())
    try:
        result = await coro
    finally:
        stop = True
        ticker_task.cancel()
        try:
            await ticker_task
        except asyncio.CancelledError:
            pass
    return result, ticks


def test_run_segment_vad_cut_yields_control_between_files(scratch_conn, monkeypatch):
    n_files = 12

    def _fake_vad_cut_one(**kwargs):
        time.sleep(0.03)  # real thread sleep -- simulates I/O/CPU work
        return {"error": None, "segment_rows": [], "turn_rows": [], "n_segments": 0}

    monkeypatch.setattr(segment, "_vad_cut_one", _fake_vad_cut_one)
    monkeypatch.setattr(segment, "_get_vad_model", lambda: None)
    _seed_diarize_backlog(scratch_conn, n_files)

    async def scenario():
        return await _run_with_ticker(
            segment.run_segment_vad_cut(conn=scratch_conn, n_threads=4),
            tick_interval_s=0.01,
        )

    result, ticks = asyncio.run(scenario())
    assert result["processed"] == n_files
    assert result["errors"] == 0
    # 12 files / 4 threads * ~0.03s = ~0.09s wall clock; a ticker firing every
    # 0.01s should get several chances if the loop truly wasn't blocked.
    assert ticks >= 2, (
        f"only {ticks} ticker fire(s) -- run_segment_vad_cut is monopolizing "
        "the event loop instead of yielding via asyncio.wrap_future()"
    )


def test_run_pregate_snr_yields_control_between_batches(scratch_conn, monkeypatch):
    n_segments = 12

    def _fake_pregate_one(seg_id, audio_path, min_snr, min_dnsmos, dnsmos_instance=None):
        time.sleep(0.03)
        return {
            "id": seg_id, "snr_db": 20.0, "dnsmos": 3.5,
            "pass": True, "fail_reason": None, "provenance": "pregate_snr",
        }

    monkeypatch.setattr(segment, "_pregate_one", _fake_pregate_one)
    _seed_pregate_backlog(scratch_conn, n_segments)

    async def scenario():
        return await _run_with_ticker(
            segment.run_pregate_snr(conn=scratch_conn, n_threads=4, batch_size=3, min_dnsmos=0),
            tick_interval_s=0.01,
        )

    result, ticks = asyncio.run(scenario())
    assert result["processed"] == n_segments
    assert result["passed"] == n_segments
    assert ticks >= 2, (
        f"only {ticks} ticker fire(s) -- run_pregate_snr is monopolizing "
        "the event loop instead of yielding via run_in_executor()"
    )


def test_vad_cut_and_pregate_snr_run_concurrently_via_colive(scratch_conn, monkeypatch):
    """End-to-end proof of the actual T14 use case: vad_cut (producer) and
    pregate.snr (consumer) sharing one DuckDB connection, with pregate.snr
    re-polled while vad_cut is still writing segments."""
    n_files = 6

    def _fake_vad_cut_one(**kwargs):
        raw_id = kwargs["raw_id"]
        time.sleep(0.02)
        seg_id = f"{raw_id}_seg00000"
        return {
            "error": None,
            "segment_rows": [{
                "id": seg_id, "raw_id": raw_id, "audio_path": f"/tmp/{seg_id}.flac",
                "source": "podcast", "duration_sec": 5.0,
            }],
            "turn_rows": [],
            "n_segments": 1,
        }

    def _fake_pregate_one(seg_id, audio_path, min_snr, min_dnsmos, dnsmos_instance=None):
        return {
            "id": seg_id, "snr_db": 20.0, "dnsmos": 3.5,
            "pass": True, "fail_reason": None, "provenance": "pregate_snr",
        }

    monkeypatch.setattr(segment, "_vad_cut_one", _fake_vad_cut_one)
    monkeypatch.setattr(segment, "_get_vad_model", lambda: None)
    monkeypatch.setattr(segment, "_pregate_one", _fake_pregate_one)
    _seed_diarize_backlog(scratch_conn, n_files)

    async def scenario():
        upstream_coro = segment.run_segment_vad_cut(conn=scratch_conn, n_threads=3)

        async def downstream_pass():
            return await segment.run_pregate_snr(conn=scratch_conn.cursor(), n_threads=2, batch_size=2, min_dnsmos=0)

        return await run_colive(
            upstream_coro=upstream_coro,
            downstream_coro_factory=downstream_pass,
            poll_interval_s=0.01,
        )

    result = asyncio.run(scenario())
    assert result["upstream_result"]["processed"] == n_files
    # Across the mid-run polls + final drain, every segment vad_cut wrote
    # must have been picked up by pregate.snr exactly once.
    total_pregated = sum(p["result"]["processed"] for p in result["polls"])
    total_pregated += result["final_drain"]["processed"]
    assert total_pregated == n_files
    pregate_rows = scratch_conn.execute("SELECT count(*) FROM pregate").fetchone()[0]
    assert pregate_rows == n_files

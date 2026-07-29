"""Speaker ID v2 Phase A1 (docs/SPEAKER_ID_V2_PLAN.md §4 A1 / §11.7).

    .venv/bin/python -m pipeline.tools.replay_vad_alignment [--limit N] [--dry-run]

Backfills ``segment_turns`` (and ``segments.start_sec``/``end_sec``) for recordings
that already have real ``diarization_turns`` (live pyannote output, from
``segment.diarize``) but were never linked to their already-cut ``segments`` rows,
because ``segment.vad_cut`` did not write ``segment_turns`` until Phase A2. Reads
``diarization_turns`` + ``segments``, REPLAYS ``segment.vad_cut``'s exact VAD-window
cutting loop (``_get_vad_segments_in_window``) to reconstruct which existing
``segments.id`` corresponds to which VAD window, and therefore which
``diarization_turns.speaker_tag`` -- WITHOUT decoding-then-writing any audio. This
tool never calls ``sf.write`` and never inserts into ``segments`` or ``raw_segments``.

Why replay is safe here (measured, not assumed -- see plan doc §11.7 for the full
adversarial verification): ``get_speech_timestamps()`` calls ``model.reset_states()``
as the first thing it does on every call (silero_vad's ``utils_vad.py``), so VAD
carries no state across calls or across threads -- a single-threaded replay run
today reproduces a multi-threaded original cut exactly. ``TARGET_SR``/``VAD_SR``/
``MIN_DUR``/``MAX_DUR`` and every VAD hyperparameter have never changed since they
were introduced (``git log -p``). This was empirically verified end-to-end on 12
real recordings before this tool was written: replayed segment count, and every
replayed window duration, matched the stored catalog values bit-exactly across all
3 ``segmented_at`` batches and all 3 raw container formats (.flac/.mp3/.m4a).

Three guards, enforced per-raw_id (a raw_id failing any of them is SKIPPED entirely
-- no partial writes for it -- and counted in the final report, never silently
dropped):

  1. replayed segment count == existing ``segments`` row count for that raw_id.
  2. every replayed window's duration matches its matched segment's
     ``duration_sec`` (tolerance 0.01s -- empirically bit-exact, but the tolerance
     absorbs the one-sample rounding ``_vad_cut_one`` itself allows between
     ``duration_sec`` and ``end_sec - start_sec``, see schema.sql's comment on
     those two columns).
  3. every replayed window's index resolves to a real ``segments.id`` (parsed from
     ``audio_path``'s ``_seg\\d+\\.(flac|wav)`` suffix) -- no gaps, no orphan indices.

A turn whose ``speaker_tag`` is ``None`` or the VAD-only-fallback sentinel
``SPEAKER_UNKNOWN`` produces zero ``segment_turns`` rows for its clips (same
contract as ``_scan_sidecar()`` / Phase A2's ``_vad_cut_one``) -- the clips still
count toward guard 1's total, they just carry no fabricated speaker identity.

Must NOT pass ``force_reload=True`` anywhere in the VAD load path: the
``torch.hub`` cache is pinned by filesystem mtime, not by git, and is the one
input to this whole procedure that isn't version-controlled.
"""
from __future__ import annotations

import argparse
import logging
import re
import time
from pathlib import Path

log = logging.getLogger(__name__)

SEG_INDEX_RE = re.compile(r"_seg(\d+)\.(?:flac|wav)$")

DISCOVER_SQL = """
    SELECT DISTINCT dt.raw_id
    FROM diarization_turns dt
    JOIN segments s ON s.raw_id = dt.raw_id
    LEFT JOIN segment_turns st ON st.id = s.id
    WHERE st.id IS NULL
    ORDER BY 1
"""

DUR_TOLERANCE = 0.01


def _seg_index(audio_path: str) -> int | None:
    m = SEG_INDEX_RE.search(audio_path)
    return int(m.group(1)) if m else None


def replay_one(
    raw_id: str,
    wav_path: str,
    source: str,
    turns: list[tuple],  # (turn_idx, start_sec, end_sec, speaker_tag) ordered
    existing_segments: list[tuple],  # (id, audio_path, duration_sec, recording_key) ordered by seg index
) -> dict:
    """Pure replay for one raw_id -- no DB writes, no file writes. Returns:

      {raw_id, ok: bool, reason: str|None, turn_rows: [...], start_end_updates: [...]}

    ``ok=False`` means a guard failed; ``turn_rows``/``start_end_updates`` are then
    empty and ``reason`` explains why. Caller decides what to do with a failure
    (this function never partially commits).
    """
    from pipeline.audio.bus import decode
    from pipeline.nodes.segment import (
        MAX_DUR,
        MIN_DUR,
        TARGET_SR,
        _audio_to_16k,
        _get_vad_segments_in_window,
    )

    by_index: dict[int, tuple] = {}
    for seg_id, audio_path, duration_sec, recording_key in existing_segments:
        idx = _seg_index(audio_path)
        if idx is not None:
            by_index[idx] = (seg_id, duration_sec, recording_key)

    try:
        wav48 = decode(str(wav_path), TARGET_SR)
    except Exception as exc:
        return {"raw_id": raw_id, "ok": False, "reason": f"decode failed: {exc}", "turn_rows": [], "start_end_updates": []}
    if wav48 is None or len(wav48) == 0:
        return {"raw_id": raw_id, "ok": False, "reason": "decode returned None/empty", "turn_rows": [], "start_end_updates": []}

    wav16 = _audio_to_16k(wav48)

    turn_rows: list[dict] = []
    start_end_updates: list[tuple] = []
    n_seg = 0

    for turn_idx, t_start, t_end, speaker_tag in turns:
        if t_end - t_start < MIN_DUR:
            continue
        vad_windows = _get_vad_segments_in_window(wav16, t_start, t_end)
        for v_start, v_end in vad_windows:
            dur = v_end - v_start
            if dur < MIN_DUR or dur > MAX_DUR:
                continue

            match = by_index.get(n_seg)
            if match is None:
                return {
                    "raw_id": raw_id, "ok": False,
                    "reason": f"guard 3 failed: no segments row for replayed index {n_seg}",
                    "turn_rows": [], "start_end_updates": [],
                }
            seg_id, duration_sec, recording_key = match
            v_start_r, v_end_r = round(v_start, 3), round(v_end, 3)
            if abs(round(dur, 3) - duration_sec) > DUR_TOLERANCE:
                return {
                    "raw_id": raw_id, "ok": False,
                    "reason": (
                        f"guard 2 failed: index {n_seg} replayed dur={dur:.3f} "
                        f"!= stored duration_sec={duration_sec}"
                    ),
                    "turn_rows": [], "start_end_updates": [],
                }

            start_end_updates.append((seg_id, v_start_r, v_end_r))
            if speaker_tag and speaker_tag != "SPEAKER_UNKNOWN":
                turn_rows.append({
                    "id": seg_id,
                    "recording_key": recording_key,
                    "speaker_tag": speaker_tag,
                    "start_sec": v_start_r,
                    "end_sec": v_end_r,
                    "provenance": "vad_replay",
                })
            n_seg += 1

    if n_seg != len(existing_segments):
        return {
            "raw_id": raw_id, "ok": False,
            "reason": f"guard 1 failed: replayed {n_seg} segments, catalog has {len(existing_segments)}",
            "turn_rows": [], "start_end_updates": [],
        }

    return {"raw_id": raw_id, "ok": True, "reason": None, "turn_rows": turn_rows, "start_end_updates": start_end_updates}


def run(conn, *, limit: int | None = None, dry_run: bool = False, n_threads: int | None = None) -> dict:
    """``replay_one()`` is pure CPU/file-I/O (decode + VAD, no DB access), so it
    runs inside a ThreadPoolExecutor exactly like ``run_segment_vad_cut()`` does
    for the original cut -- ``_get_vad_model()``'s existing ``threading.local()``
    per-thread model isolation (built for that node's 2026-07-03 concurrent-VAD
    segfault, see its module comment) is what makes this safe here too, with no
    changes needed. All DB writes stay serial on the single caller-supplied
    ``conn`` in the main thread, matching every other node in this codebase
    (DuckDB connections are not shared across threads for writes)."""
    import os
    from concurrent.futures import ThreadPoolExecutor

    from pipeline.catalog.catalog import upsert_rows

    raw_ids = [r[0] for r in conn.execute(DISCOVER_SQL).fetchall()]
    if limit:
        raw_ids = raw_ids[:limit]
    log.info(f"replay_vad_alignment: {len(raw_ids)} raw_ids to replay")
    if not raw_ids:
        return {"processed": 0, "ok": 0, "skipped": 0, "turns_written": 0, "failures": []}

    placeholders = ",".join("?" for _ in raw_ids)
    meta_rows = conn.execute(
        f"SELECT raw_id, wav_path, source FROM raw_files WHERE raw_id IN ({placeholders})",
        raw_ids,
    ).fetchall()
    meta_by_id = {r[0]: (r[1], r[2]) for r in meta_rows}

    turns_rows = conn.execute(
        f"""
        SELECT raw_id, turn_idx, start_sec, end_sec, speaker_tag
        FROM diarization_turns
        WHERE raw_id IN ({placeholders})
        ORDER BY raw_id, turn_idx
        """,
        raw_ids,
    ).fetchall()
    turns_by_id: dict[str, list[tuple]] = {}
    for raw_id, turn_idx, start_sec, end_sec, speaker_tag in turns_rows:
        turns_by_id.setdefault(raw_id, []).append((turn_idx, start_sec, end_sec, speaker_tag))

    seg_rows = conn.execute(
        f"""
        SELECT raw_id, id, audio_path, duration_sec, recording_key
        FROM segments
        WHERE raw_id IN ({placeholders})
        ORDER BY raw_id, audio_path
        """,
        raw_ids,
    ).fetchall()
    segs_by_id: dict[str, list[tuple]] = {}
    for raw_id, seg_id, audio_path, duration_sec, recording_key in seg_rows:
        segs_by_id.setdefault(raw_id, []).append((seg_id, audio_path, duration_sec, recording_key))
    for lst in segs_by_id.values():
        lst.sort(key=lambda t: _seg_index(t[1]) if _seg_index(t[1]) is not None else -1)

    ok_count = 0
    skipped = 0
    turns_written = 0
    failures: list[dict] = []
    t0 = time.time()

    def _work(raw_id: str) -> dict:
        if raw_id not in meta_by_id:
            return {"raw_id": raw_id, "ok": False, "reason": "no raw_files row", "turn_rows": [], "start_end_updates": []}
        wav_path, source = meta_by_id[raw_id]
        turns = turns_by_id.get(raw_id, [])
        existing_segments = segs_by_id.get(raw_id, [])
        return replay_one(raw_id, wav_path, source, turns, existing_segments)

    n_threads_actual = n_threads or min(16, (os.cpu_count() or 4) * 2)
    log.info(f"replay_vad_alignment: replaying with {n_threads_actual} threads ...")

    with ThreadPoolExecutor(max_workers=n_threads_actual) as pool:
        futures = {pool.submit(_work, raw_id): raw_id for raw_id in raw_ids}
        for i, fut in enumerate(futures, 1):
            raw_id = futures[fut]
            result = fut.result()

            if not result["ok"]:
                log.warning(f"replay_vad_alignment: SKIP {raw_id}: {result['reason']}")
                failures.append({"raw_id": raw_id, "reason": result["reason"]})
                skipped += 1
            else:
                ok_count += 1
                if not dry_run:
                    if result["turn_rows"]:
                        upsert_rows(conn, "segment_turns", result["turn_rows"], ["id"])
                    for seg_id, start_sec, end_sec in result["start_end_updates"]:
                        conn.execute(
                            "UPDATE segments SET start_sec = ?, end_sec = ? WHERE id = ?",
                            [start_sec, end_sec, seg_id],
                        )
                turns_written += len(result["turn_rows"])

            if i % 25 == 0 or i == len(raw_ids):
                rate = i / (time.time() - t0)
                log.info(f"replay_vad_alignment: {i}/{len(raw_ids)} ({rate:.1f}/s), {ok_count} ok, {skipped} skipped")

    return {
        "processed": len(raw_ids),
        "ok": ok_count,
        "skipped": skipped,
        "turns_written": turns_written,
        "failures": failures,
    }


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--dry-run", action="store_true", help="compute + report, write nothing")
    ap.add_argument("--threads", type=int, default=None, help="default: min(16, cpu_count*2), same as segment.vad_cut")
    args = ap.parse_args()

    from pipeline.catalog.catalog import connect

    conn = connect()
    result = run(conn, limit=args.limit, dry_run=args.dry_run, n_threads=args.threads)
    conn.close()

    print(f"processed={result['processed']} ok={result['ok']} skipped={result['skipped']} "
          f"turns_written={result['turns_written']}")
    if result["failures"]:
        print(f"\n{len(result['failures'])} raw_ids skipped (guard failures):")
        for f in result["failures"][:50]:
            print(f"  {f['raw_id']}: {f['reason']}")
        if len(result["failures"]) > 50:
            print(f"  ... and {len(result['failures']) - 50} more")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

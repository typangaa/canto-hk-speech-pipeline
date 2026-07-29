"""Speaker ID v2 Phase A5 (docs/SPEAKER_ID_V2_PLAN.md §4 A5).

    .venv/bin/python -m pipeline.tools.backfill_segment_turns [--limit N] [--dry-run]

Backfills ``segment_turns`` (+ ``segments.start_sec``/``end_sec``) for raw_ids that
A4 (``segment.diarize``) freshly diarized but whose legacy sidecar previously carried
no real speaker tags (``recording_turns_scan.provenance`` ``'no_real_tags'`` /
``'no_sidecar'`` -- that gap is exactly why they were in A4's GPU backlog). Roughly
8,035 raw_ids / 797k segments in scope (measured live, close to the plan's ~8,149
rec / ~806k seg estimate).

Unlike Phase A1's ``replay_vad_alignment.py`` (bit-exact VAD replay for segments cut
from raw_ids that already carry real tags), this population's segments were cut years
ago by the retired ``scripts/03_segment.py`` -- VAD hyperparameters may have drifted
since, so replay is not attempted here. Instead, per the plan doc: read each
recording's legacy ``{stem}_segments.jsonl`` sidecar (same file A2's ``_scan_sidecar``
reads, but capturing EVERY entry's ``start_sec``/``end_sec`` regardless of whether its
tag was real -- A2 only keeps real-tag entries since its job is tag assignment only,
but A5 needs timing for every segment so it can backfill ``segments.start_sec``/
``end_sec`` even when no turn ends up matching), match each entry by ``seg_path``
basename to a ``segments.id`` (same lookup A2 uses), then find the
``diarization_turns`` row for that raw_id with the largest overlap against
``[start_sec, end_sec)``. A segment is assigned a real ``SPEAKER_NN`` tag only when
the best-overlap turn covers >= ``OVERLAP_MIN_RATIO`` (0.5) of the segment's own
duration; a segment straddling a turn boundary (or covered by a SPEAKER_UNKNOWN turn,
or with no overlapping turn at all) is intentionally left with no ``segment_turns``
row rather than force-assigned to either side -- see plan doc §4 A5's own rationale.

Not idempotent-on-skip, by design (same trade-off as A1's guard-failed raw_ids):
``segment_turns`` only ever gets a row for a real tag match, so a segment that never
clears the overlap threshold has no way to record "already tried, no match" and will
be re-offered by ``DISCOVER_SQL`` on a future invocation. This is cheap here (no audio
decode, no GPU -- just a JSON sidecar read + an in-memory overlap scan), unlike A1
where re-attempting means re-decoding audio, so re-running to top up a partial pass is
fine. Run with ``--limit`` first per the plan's safety gate: if the reported turn-
assign rate is < 70%, stop and review the overlap threshold rather than proceeding to
a full run.
"""
from __future__ import annotations

import argparse
import json
import logging
import time
import uuid
from pathlib import Path

log = logging.getLogger(__name__)

OVERLAP_MIN_RATIO = 0.5

# raw_ids with real diarization_turns rows where at least one linked segment still
# has no segment_turns row. Anti-join is per-segment (not per-raw_id), so a raw_id
# stays in scope until every one of its segments has been resolved (assigned or
# left NULL after a real attempt this run -- see module docstring on non-idempotency
# of the skip path).
DISCOVER_SQL = """
    SELECT DISTINCT s.raw_id
    FROM segments s
    WHERE s.raw_id IS NOT NULL
      AND EXISTS (SELECT 1 FROM diarization_turns dt WHERE dt.raw_id = s.raw_id)
      AND NOT EXISTS (SELECT 1 FROM segment_turns st WHERE st.id = s.id)
    ORDER BY 1
"""


def _read_sidecar_all(recording_key: str, segments_root: Path) -> dict:
    """I/O task: read the legacy sidecar for *recording_key*, capturing EVERY
    parseable entry's start_sec/end_sec regardless of whether its speaker_tag was
    real -- unlike speaker.py's _scan_sidecar, which drops non-real-tag entries
    since A2's job is tag assignment only. Designed to run inside a
    ThreadPoolExecutor (pure file I/O, no DB access).

    Returns {"recording_key", "sidecar_found", "entries"} where `entries` maps
    seg_path basename -> {"start_sec", "end_sec"}."""
    source, stem = recording_key.split("/", 1)
    sidecar = segments_root / source / f"{stem}_segments.jsonl"
    if not sidecar.exists():
        return {"recording_key": recording_key, "sidecar_found": False, "entries": {}}

    entries: dict[str, dict] = {}
    try:
        for line in sidecar.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
            except Exception:
                continue
            seg_path = d.get("seg_path")
            start_sec = d.get("start_sec")
            end_sec = d.get("end_sec")
            if not seg_path or start_sec is None or end_sec is None:
                continue
            entries[Path(seg_path).name] = {"start_sec": start_sec, "end_sec": end_sec}
    except Exception as e:
        log.warning(f"backfill_segment_turns: failed to read sidecar {sidecar}: {e}")
        return {"recording_key": recording_key, "sidecar_found": True, "entries": {}}

    return {"recording_key": recording_key, "sidecar_found": True, "entries": entries}


def _best_overlap(start_sec: float, end_sec: float, turns: list[tuple]) -> tuple[str | None, float]:
    """turns: (turn_idx, t_start, t_end, speaker_tag) tuples for one raw_id, any
    order. Returns (speaker_tag, ratio) for the turn with the largest overlap ratio
    (overlap_length / segment_duration), deterministic tie-break by turn_idx order
    (first-seen wins on an exact tie). (None, 0.0) if nothing overlaps."""
    dur = end_sec - start_sec
    if dur <= 0:
        return None, 0.0
    best_tag: str | None = None
    best_ratio = 0.0
    for _turn_idx, t_start, t_end, speaker_tag in turns:
        overlap = min(end_sec, t_end) - max(start_sec, t_start)
        if overlap <= 0:
            continue
        ratio = overlap / dur
        if ratio > best_ratio:
            best_ratio = ratio
            best_tag = speaker_tag
    return best_tag, best_ratio


def _bulk_update_start_end(conn, updates: list[tuple]) -> None:
    """updates: list of (id, start_sec, end_sec). Vectorised UPDATE...FROM a
    registered DataFrame -- conn.executemany() is documented (catalog.py's
    upsert_rows) as 100x+ slower at six-figure row counts, so this mirrors
    upsert_rows' bulk-path technique instead of looping per-row UPDATEs."""
    if not updates:
        return
    import pandas as pd

    df = pd.DataFrame(updates, columns=["id", "start_sec", "end_sec"])
    view_name = f"_a5_start_end_{uuid.uuid4().hex}"
    try:
        conn.register(view_name, df)
        conn.execute(
            f"UPDATE segments SET start_sec = v.start_sec, end_sec = v.end_sec "
            f"FROM {view_name} v WHERE segments.id = v.id"
        )
    finally:
        conn.unregister(view_name)


def process_one(
    raw_id: str,
    recording_key: str,
    segments: list[tuple],  # (id, audio_path)
    turns: list[tuple],  # (turn_idx, start_sec, end_sec, speaker_tag)
    segments_root: Path,
) -> dict:
    """Pure computation for one raw_id -- no DB access. Returns:

      {raw_id, sidecar_found, n_segments, n_timed, n_assigned,
       turn_rows: [...], start_end_updates: [...]}
    """
    sc = _read_sidecar_all(recording_key, segments_root)
    entries = sc["entries"]

    turn_rows: list[dict] = []
    start_end_updates: list[tuple] = []
    n_timed = 0
    n_assigned = 0

    for seg_id, audio_path in segments:
        entry = entries.get(Path(audio_path).name)
        if entry is None:
            continue
        start_sec, end_sec = entry["start_sec"], entry["end_sec"]
        n_timed += 1
        start_end_updates.append((seg_id, start_sec, end_sec))

        tag, ratio = _best_overlap(start_sec, end_sec, turns)
        if tag and tag != "SPEAKER_UNKNOWN" and ratio >= OVERLAP_MIN_RATIO:
            turn_rows.append({
                "id": seg_id,
                "recording_key": recording_key,
                "speaker_tag": tag,
                "start_sec": start_sec,
                "end_sec": end_sec,
                "provenance": "diarize_turn_overlap",
            })
            n_assigned += 1

    return {
        "raw_id": raw_id,
        "sidecar_found": sc["sidecar_found"],
        "n_segments": len(segments),
        "n_timed": n_timed,
        "n_assigned": n_assigned,
        "turn_rows": turn_rows,
        "start_end_updates": start_end_updates,
    }


def run(conn, *, limit: int | None = None, dry_run: bool = False, batch_size: int = 200, n_threads: int | None = None) -> dict:
    import os
    from concurrent.futures import ThreadPoolExecutor

    from config.storage_layout import path as storage_path
    from pipeline.catalog.catalog import upsert_rows

    raw_ids = [r[0] for r in conn.execute(DISCOVER_SQL).fetchall()]
    if limit:
        raw_ids = raw_ids[:limit]
    log.info(f"backfill_segment_turns: {len(raw_ids)} raw_id(s) in scope")
    if not raw_ids:
        return {
            "raw_ids_processed": 0, "segments_processed": 0, "segments_timed": 0,
            "segments_assigned": 0, "sidecar_missing": 0,
        }

    segments_root = storage_path("segments_root")
    n_threads_actual = n_threads or min(16, (os.cpu_count() or 4) * 2)

    raw_ids_processed = 0
    segments_processed = 0
    segments_timed = 0
    segments_assigned = 0
    sidecar_missing = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=n_threads_actual) as pool:
        for batch in (raw_ids[i:i + batch_size] for i in range(0, len(raw_ids), batch_size)):
            placeholders = ",".join("?" for _ in batch)

            rk_rows = conn.execute(
                f"SELECT DISTINCT raw_id, recording_key FROM segments "
                f"WHERE raw_id IN ({placeholders}) AND recording_key IS NOT NULL",
                batch,
            ).fetchall()
            rk_by_raw_id: dict[str, str] = {}
            for raw_id, rk in rk_rows:
                rk_by_raw_id.setdefault(raw_id, rk)  # first wins; should be 1:1

            seg_rows = conn.execute(
                f"""
                SELECT s.raw_id, s.id, s.audio_path
                FROM segments s
                WHERE s.raw_id IN ({placeholders})
                  AND NOT EXISTS (SELECT 1 FROM segment_turns st WHERE st.id = s.id)
                """,
                batch,
            ).fetchall()
            segs_by_raw_id: dict[str, list[tuple]] = {}
            for raw_id, seg_id, audio_path in seg_rows:
                segs_by_raw_id.setdefault(raw_id, []).append((seg_id, audio_path))

            turn_rows_db = conn.execute(
                f"SELECT raw_id, turn_idx, start_sec, end_sec, speaker_tag "
                f"FROM diarization_turns WHERE raw_id IN ({placeholders})",
                batch,
            ).fetchall()
            turns_by_raw_id: dict[str, list[tuple]] = {}
            for raw_id, turn_idx, start_sec, end_sec, speaker_tag in turn_rows_db:
                turns_by_raw_id.setdefault(raw_id, []).append((turn_idx, start_sec, end_sec, speaker_tag))

            def _work(raw_id: str) -> dict:
                rk = rk_by_raw_id.get(raw_id)
                if rk is None:
                    return {
                        "raw_id": raw_id, "sidecar_found": False, "n_segments": 0,
                        "n_timed": 0, "n_assigned": 0, "turn_rows": [], "start_end_updates": [],
                    }
                return process_one(
                    raw_id, rk,
                    segs_by_raw_id.get(raw_id, []),
                    turns_by_raw_id.get(raw_id, []),
                    segments_root,
                )

            results = list(pool.map(_work, batch))

            batch_turn_rows: list[dict] = []
            batch_start_end: list[tuple] = []
            for r in results:
                raw_ids_processed += 1
                segments_processed += r["n_segments"]
                segments_timed += r["n_timed"]
                segments_assigned += r["n_assigned"]
                if not r["sidecar_found"]:
                    sidecar_missing += 1
                batch_turn_rows.extend(r["turn_rows"])
                batch_start_end.extend(r["start_end_updates"])

            if not dry_run:
                if batch_turn_rows:
                    upsert_rows(conn, "segment_turns", batch_turn_rows, ["id"])
                _bulk_update_start_end(conn, batch_start_end)

            rate = raw_ids_processed / (time.time() - t0)
            log.info(
                f"backfill_segment_turns: {raw_ids_processed}/{len(raw_ids)} raw_ids "
                f"({rate:.1f}/s), segments processed={segments_processed} "
                f"timed={segments_timed} assigned={segments_assigned}"
            )

    return {
        "raw_ids_processed": raw_ids_processed,
        "segments_processed": segments_processed,
        "segments_timed": segments_timed,
        "segments_assigned": segments_assigned,
        "sidecar_missing": sidecar_missing,
    }


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=None, help="limit to N raw_ids (sample test)")
    ap.add_argument("--dry-run", action="store_true", help="compute + report, write nothing")
    ap.add_argument("--threads", type=int, default=None, help="default: min(16, cpu_count*2)")
    ap.add_argument("--batch-size", type=int, default=200)
    args = ap.parse_args()

    from pipeline.catalog.catalog import connect

    conn = connect()
    result = run(conn, limit=args.limit, dry_run=args.dry_run, batch_size=args.batch_size, n_threads=args.threads)
    conn.close()

    timed_rate = result["segments_timed"] / result["segments_processed"] if result["segments_processed"] else 0.0
    assign_rate = result["segments_assigned"] / result["segments_processed"] if result["segments_processed"] else 0.0
    print(
        f"raw_ids_processed={result['raw_ids_processed']} "
        f"segments_processed={result['segments_processed']} "
        f"segments_timed={result['segments_timed']} ({timed_rate:.1%}) "
        f"segments_assigned={result['segments_assigned']} ({assign_rate:.1%}) "
        f"sidecar_missing={result['sidecar_missing']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

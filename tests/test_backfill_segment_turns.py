import json

import duckdb
import pytest

from pipeline.catalog.catalog import init_schema
from pipeline.tools.backfill_segment_turns import _best_overlap, process_one, run


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def _write_sidecar(root, source, stem, entries):
    d = root / source
    d.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(e, ensure_ascii=False) for e in entries]
    (d / f"{stem}_segments.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# _best_overlap() — pure overlap-ratio logic
# ---------------------------------------------------------------------------

def test_best_overlap_full_coverage():
    turns = [(0, 0.0, 10.0, "SPEAKER_00")]
    tag, ratio = _best_overlap(2.0, 5.0, turns)
    assert tag == "SPEAKER_00"
    assert ratio == 1.0


def test_best_overlap_partial_below_threshold():
    # segment [0, 10), turn only covers [0, 4) -> ratio 0.4
    turns = [(0, 0.0, 4.0, "SPEAKER_00")]
    tag, ratio = _best_overlap(0.0, 10.0, turns)
    assert tag == "SPEAKER_00"
    assert ratio == pytest.approx(0.4)


def test_best_overlap_no_overlap_at_all():
    turns = [(0, 100.0, 110.0, "SPEAKER_00")]
    tag, ratio = _best_overlap(0.0, 10.0, turns)
    assert tag is None
    assert ratio == 0.0


def test_best_overlap_picks_largest_among_multiple_turns():
    turns = [
        (0, 0.0, 3.0, "SPEAKER_00"),   # overlap [0,3) -> 3/10 = 0.3
        (1, 3.0, 9.0, "SPEAKER_01"),   # overlap [3,9) -> 6/10 = 0.6
    ]
    tag, ratio = _best_overlap(0.0, 10.0, turns)
    assert tag == "SPEAKER_01"
    assert ratio == pytest.approx(0.6)


def test_best_overlap_zero_duration_segment_is_safe():
    turns = [(0, 0.0, 10.0, "SPEAKER_00")]
    tag, ratio = _best_overlap(5.0, 5.0, turns)
    assert tag is None
    assert ratio == 0.0


# ---------------------------------------------------------------------------
# process_one() — sidecar read + overlap match, no DB access
# ---------------------------------------------------------------------------

def test_process_one_assigns_real_tag_and_backfills_start_end(tmp_path):
    _write_sidecar(tmp_path, "youtube", "rawA", [
        {"seg_path": "rawA_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0, "speaker_tag": "SPEAKER_UNKNOWN"},
    ])
    segments = [("s1", "rawA_seg00000.flac")]
    turns = [(0, 0.0, 5.0, "SPEAKER_00")]

    result = process_one("rawA", "youtube/rawA", segments, turns, tmp_path)

    assert result["sidecar_found"] is True
    assert result["n_segments"] == 1
    assert result["n_timed"] == 1
    assert result["n_assigned"] == 1
    assert result["turn_rows"] == [{
        "id": "s1", "recording_key": "youtube/rawA", "speaker_tag": "SPEAKER_00",
        "start_sec": 0.0, "end_sec": 5.0, "provenance": "diarize_turn_overlap",
    }]
    assert result["start_end_updates"] == [("s1", 0.0, 5.0)]


def test_process_one_below_threshold_backfills_start_end_but_no_turn_row(tmp_path):
    _write_sidecar(tmp_path, "youtube", "rawB", [
        {"seg_path": "rawB_seg00000.flac", "start_sec": 0.0, "end_sec": 10.0},
    ])
    segments = [("s1", "rawB_seg00000.flac")]
    # Only covers 40% of the segment -> below OVERLAP_MIN_RATIO (0.5)
    turns = [(0, 0.0, 4.0, "SPEAKER_00")]

    result = process_one("rawB", "youtube/rawB", segments, turns, tmp_path)

    assert result["n_timed"] == 1
    assert result["n_assigned"] == 0
    assert result["turn_rows"] == []
    assert result["start_end_updates"] == [("s1", 0.0, 10.0)]


def test_process_one_speaker_unknown_best_match_writes_no_turn_row(tmp_path):
    _write_sidecar(tmp_path, "youtube", "rawC", [
        {"seg_path": "rawC_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0},
    ])
    segments = [("s1", "rawC_seg00000.flac")]
    turns = [(0, 0.0, 5.0, "SPEAKER_UNKNOWN")]

    result = process_one("rawC", "youtube/rawC", segments, turns, tmp_path)

    assert result["n_assigned"] == 0
    assert result["turn_rows"] == []
    assert result["start_end_updates"] == [("s1", 0.0, 5.0)]  # timing still backfilled


def test_process_one_missing_sidecar_produces_no_timing(tmp_path):
    segments = [("s1", "rawD_seg00000.flac")]
    turns = [(0, 0.0, 5.0, "SPEAKER_00")]

    result = process_one("rawD", "youtube/rawD", segments, turns, tmp_path)

    assert result["sidecar_found"] is False
    assert result["n_timed"] == 0
    assert result["turn_rows"] == []
    assert result["start_end_updates"] == []


def test_process_one_sidecar_entry_missing_start_or_end_is_skipped(tmp_path):
    _write_sidecar(tmp_path, "youtube", "rawE", [
        {"seg_path": "rawE_seg00000.flac", "start_sec": None, "end_sec": 5.0},
    ])
    segments = [("s1", "rawE_seg00000.flac")]
    turns = [(0, 0.0, 5.0, "SPEAKER_00")]

    result = process_one("rawE", "youtube/rawE", segments, turns, tmp_path)

    assert result["n_timed"] == 0
    assert result["start_end_updates"] == []


# ---------------------------------------------------------------------------
# run() — DB-level discovery + orchestration against a scratch catalog
# ---------------------------------------------------------------------------

def _seed_raw_and_segment(conn, raw_id, source, seg_id, duration=5.0):
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES (?, ?, ?)",
        [raw_id, f"/fake/{raw_id}.wav", source],
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES (?, 0, 0.0, ?, 'SPEAKER_00')",
        [raw_id, duration],
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [seg_id, f"{raw_id}_seg00000.flac", source, raw_id, f"{source}/{raw_id}", duration],
    )


def test_run_end_to_end_writes_turns_and_start_end(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    _seed_raw_and_segment(conn, "raw1", "youtube", "s1", duration=5.0)
    _write_sidecar(tmp_path, "youtube", "raw1", [
        {"seg_path": "raw1_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0},
    ])
    monkeypatch.setattr("config.storage_layout.path", lambda key: tmp_path)

    result = run(conn)

    assert result["raw_ids_processed"] == 1
    assert result["segments_processed"] == 1
    assert result["segments_timed"] == 1
    assert result["segments_assigned"] == 1

    turn_row = conn.execute("SELECT id, speaker_tag, provenance FROM segment_turns").fetchone()
    assert turn_row == ("s1", "SPEAKER_00", "diarize_turn_overlap")
    seg_row = conn.execute("SELECT start_sec, end_sec FROM segments WHERE id = 's1'").fetchone()
    assert seg_row == (0.0, 5.0)


def test_run_dry_run_writes_nothing(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    _seed_raw_and_segment(conn, "raw2", "youtube", "s1", duration=5.0)
    _write_sidecar(tmp_path, "youtube", "raw2", [
        {"seg_path": "raw2_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0},
    ])
    monkeypatch.setattr("config.storage_layout.path", lambda key: tmp_path)

    result = run(conn, dry_run=True)

    assert result["segments_assigned"] == 1  # reported, but not committed
    assert conn.execute("SELECT count(*) FROM segment_turns").fetchone()[0] == 0
    assert conn.execute("SELECT start_sec FROM segments WHERE id = 's1'").fetchone()[0] is None


def test_run_second_pass_skips_already_assigned_segments(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    _seed_raw_and_segment(conn, "raw3", "youtube", "s1", duration=5.0)
    _write_sidecar(tmp_path, "youtube", "raw3", [
        {"seg_path": "raw3_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0},
    ])
    monkeypatch.setattr("config.storage_layout.path", lambda key: tmp_path)

    first = run(conn)
    assert first["segments_assigned"] == 1

    second = run(conn)
    assert second == {
        "raw_ids_processed": 0, "segments_processed": 0, "segments_timed": 0,
        "segments_assigned": 0, "sidecar_missing": 0,
    }


def test_run_below_threshold_segment_is_reoffered_next_run(tmp_path, monkeypatch, scratch_conn):
    """Documented non-idempotent-on-skip behaviour: a segment whose best overlap
    never clears OVERLAP_MIN_RATIO gets no segment_turns row, so DISCOVER_SQL's
    anti-join re-offers its raw_id every run (module docstring) -- unlike the
    assigned case above, which drops out for good."""
    conn = scratch_conn
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES ('raw4', '/fake/raw4.wav', 'youtube')"
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('raw4', 0, 0.0, 4.0, 'SPEAKER_00')"  # only covers 40% of the segment below
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) "
        "VALUES ('s1', 'raw4_seg00000.flac', 'youtube', 'raw4', 'youtube/raw4', 10.0)"
    )
    _write_sidecar(tmp_path, "youtube", "raw4", [
        {"seg_path": "raw4_seg00000.flac", "start_sec": 0.0, "end_sec": 10.0},
    ])
    monkeypatch.setattr("config.storage_layout.path", lambda key: tmp_path)

    first = run(conn)
    assert first["segments_assigned"] == 0
    assert conn.execute("SELECT count(*) FROM segment_turns").fetchone()[0] == 0
    # start_sec/end_sec backfilled even though no turn matched
    assert conn.execute("SELECT start_sec, end_sec FROM segments WHERE id = 's1'").fetchone() == (0.0, 10.0)

    second = run(conn)
    assert second["raw_ids_processed"] == 1  # re-offered, not silently skipped forever


def test_run_limit_restricts_raw_id_count(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    for i in range(3):
        raw_id = f"raw{i}"
        _seed_raw_and_segment(conn, raw_id, "youtube", f"s{i}", duration=5.0)
        _write_sidecar(tmp_path, "youtube", raw_id, [
            {"seg_path": f"{raw_id}_seg00000.flac", "start_sec": 0.0, "end_sec": 5.0},
        ])
    monkeypatch.setattr("config.storage_layout.path", lambda key: tmp_path)

    result = run(conn, limit=2)

    assert result["raw_ids_processed"] == 2

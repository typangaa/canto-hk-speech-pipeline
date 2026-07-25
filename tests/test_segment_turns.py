import asyncio
import json

import duckdb
import pytest

import config.storage_layout as storage_layout
from pipeline.catalog.catalog import init_schema
from pipeline.nodes.speaker import (
    _scan_sidecar,
    discover_turns,
    run_speaker_turns,
)


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def _make_sidecar(root, source, stem, entries):
    d = root / source
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"{stem}_segments.jsonl"
    with path.open("w", encoding="utf-8") as f:
        for e in entries:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    return path


def _insert_segment(conn, seg_id, audio_path, source="youtube"):
    conn.execute(
        "INSERT INTO segments (id, audio_path, source) VALUES (?, ?, ?)",
        [seg_id, audio_path, source],
    )


# ---------------------------------------------------------------------------
# _scan_sidecar() -- basename join, SPEAKER_UNKNOWN dropped
# ---------------------------------------------------------------------------

def test_scan_sidecar_keeps_real_tags_drops_unknown(tmp_path):
    _make_sidecar(tmp_path, "youtube", "20250101_prog_abc123", [
        {"seg_path": "/old/path/20250101_prog_abc123_seg00000.wav",
         "speaker_tag": "SPEAKER_00", "start_sec": 0.0, "end_sec": 5.0},
        {"seg_path": "/old/path/20250101_prog_abc123_seg00001.wav",
         "speaker_tag": "SPEAKER_UNKNOWN", "start_sec": 5.0, "end_sec": 10.0},
        {"seg_path": "/old/path/20250101_prog_abc123_seg00002.wav",
         "speaker_tag": "SPEAKER_01", "start_sec": 10.0, "end_sec": 15.0},
    ])
    result = _scan_sidecar("youtube/20250101_prog_abc123", tmp_path)
    assert result["sidecar_found"] is True
    assert set(result["tags"]) == {
        "20250101_prog_abc123_seg00000.wav",
        "20250101_prog_abc123_seg00002.wav",
    }
    assert result["tags"]["20250101_prog_abc123_seg00000.wav"]["speaker_tag"] == "SPEAKER_00"


def test_scan_sidecar_missing_file(tmp_path):
    result = _scan_sidecar("youtube/does_not_exist", tmp_path)
    assert result == {"recording_key": "youtube/does_not_exist", "sidecar_found": False, "tags": {}}


def test_scan_sidecar_all_unknown_yields_no_tags(tmp_path):
    _make_sidecar(tmp_path, "podcast", "20250101_ep1_deadbeef", [
        {"seg_path": "/old/20250101_ep1_deadbeef_seg00000.wav",
         "speaker_tag": "SPEAKER_UNKNOWN", "start_sec": 0.0, "end_sec": 5.0},
    ])
    result = _scan_sidecar("podcast/20250101_ep1_deadbeef", tmp_path)
    assert result["sidecar_found"] is True
    assert result["tags"] == {}


# ---------------------------------------------------------------------------
# run_speaker_turns() -- end-to-end against a scratch catalog
# ---------------------------------------------------------------------------

def test_run_speaker_turns_backfills_recording_key(scratch_conn):
    conn = scratch_conn
    _insert_segment(conn, "s1", "/mnt/Drive4/canto/segments/youtube/20250101_prog_abc123_seg00000.wav")
    _insert_segment(conn, "s2", "/mnt/Drive3/canto/segments/youtube/20250101_prog_abc123_seg00001.flac")

    asyncio.run(run_speaker_turns(conn=conn))

    rows = conn.execute("SELECT id, recording_key FROM segments ORDER BY id").fetchall()
    assert rows == [
        ("s1", "youtube/20250101_prog_abc123"),
        ("s2", "youtube/20250101_prog_abc123"),
    ]


def test_run_speaker_turns_backfills_raw_id(scratch_conn):
    conn = scratch_conn
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES ('abc123', '/x', 'youtube')"
    )
    _insert_segment(conn, "s1", "/mnt/Drive4/canto/segments/youtube/20250101_prog_abc123_seg00000.wav")

    asyncio.run(run_speaker_turns(conn=conn))

    row = conn.execute("SELECT raw_id FROM segments WHERE id = 's1'").fetchone()
    assert row == ("abc123",)


def test_run_speaker_turns_imports_real_tags_and_writes_scan_marker(scratch_conn, tmp_path, monkeypatch):
    conn = scratch_conn
    monkeypatch.setitem(storage_layout.STORAGE, "segments_root", str(tmp_path))

    _make_sidecar(tmp_path, "youtube", "20250101_prog_abc123", [
        {"seg_path": "/old/20250101_prog_abc123_seg00000.wav",
         "speaker_tag": "SPEAKER_00", "start_sec": 0.0, "end_sec": 5.0},
        {"seg_path": "/old/20250101_prog_abc123_seg00001.wav",
         "speaker_tag": "SPEAKER_UNKNOWN", "start_sec": 5.0, "end_sec": 10.0},
    ])
    _insert_segment(conn, "s1", "/mnt/Drive4/canto/segments/youtube/20250101_prog_abc123_seg00000.wav")
    _insert_segment(conn, "s2", "/mnt/Drive3/canto/segments/youtube/20250101_prog_abc123_seg00001.flac")

    result = asyncio.run(run_speaker_turns(conn=conn))

    assert result["scanned"] == 1
    assert result["with_sidecar"] == 1
    assert result["turns_written"] == 1

    turn_rows = conn.execute("SELECT id, speaker_tag, provenance FROM segment_turns").fetchall()
    assert turn_rows == [("s1", "SPEAKER_00", "legacy_sidecar")]

    marker = conn.execute(
        "SELECT sidecar_found, n_tagged_segments, provenance FROM recording_turns_scan "
        "WHERE recording_key = 'youtube/20250101_prog_abc123'"
    ).fetchone()
    assert marker == (True, 1, "legacy_sidecar")


def test_run_speaker_turns_no_sidecar_still_writes_marker(scratch_conn, tmp_path, monkeypatch):
    conn = scratch_conn
    monkeypatch.setitem(storage_layout.STORAGE, "segments_root", str(tmp_path))
    _insert_segment(conn, "s1", "/mnt/Drive4/canto/segments/youtube/20250101_noside_xyz_seg00000.wav")

    result = asyncio.run(run_speaker_turns(conn=conn))

    assert result["turns_written"] == 0
    marker = conn.execute(
        "SELECT sidecar_found, provenance FROM recording_turns_scan "
        "WHERE recording_key = 'youtube/20250101_noside_xyz'"
    ).fetchone()
    assert marker == (False, "no_sidecar")


def test_run_speaker_turns_idempotent_second_run_rescans_nothing(scratch_conn, tmp_path, monkeypatch):
    conn = scratch_conn
    monkeypatch.setitem(storage_layout.STORAGE, "segments_root", str(tmp_path))
    _make_sidecar(tmp_path, "youtube", "20250101_prog_abc123", [
        {"seg_path": "/old/20250101_prog_abc123_seg00000.wav",
         "speaker_tag": "SPEAKER_00", "start_sec": 0.0, "end_sec": 5.0},
    ])
    _insert_segment(conn, "s1", "/mnt/Drive4/canto/segments/youtube/20250101_prog_abc123_seg00000.wav")

    first = asyncio.run(run_speaker_turns(conn=conn))
    assert first["scanned"] == 1

    second = asyncio.run(run_speaker_turns(conn=conn))
    assert second["scanned"] == 0

    assert discover_turns(conn) == []
    turn_rows = conn.execute("SELECT count(*) FROM segment_turns").fetchone()[0]
    assert turn_rows == 1

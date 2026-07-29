import duckdb
import numpy as np
import pytest
import soundfile as sf

import pipeline.nodes.segment as segment
from pipeline.catalog.catalog import init_schema
from pipeline.tools.replay_vad_alignment import replay_one, run


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def _make_wav(tmp_path, name, duration, sr=48000):
    rng = np.random.default_rng(0)
    wav = rng.normal(scale=0.2, size=int(sr * duration)).astype(np.float32)
    path = tmp_path / name
    sf.write(str(path), wav, sr, subtype="PCM_16")
    return path


# ---------------------------------------------------------------------------
# replay_one() — pure replay logic, monkeypatched VAD window (same pattern as
# test_segment_node.py's _vad_cut_one tests: exercise the matching/guard logic
# deterministically rather than depend on Silero's actual speech detection).
# ---------------------------------------------------------------------------

def test_replay_one_matches_existing_segments_and_writes_real_tags(tmp_path, monkeypatch):
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw1.wav", duration)

    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    existing_segments = [("s1", "raw1_seg00000.flac", duration, "youtube/raw1")]
    result = replay_one(
        "raw1", str(wav_path), "youtube",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
        existing_segments=existing_segments,
    )

    assert result["ok"] is True
    assert result["turn_rows"] == [{
        "id": "s1", "recording_key": "youtube/raw1", "speaker_tag": "SPEAKER_00",
        "start_sec": 0.0, "end_sec": duration, "provenance": "vad_replay",
    }]
    assert result["start_end_updates"] == [("s1", 0.0, duration)]


def test_replay_one_speaker_unknown_writes_no_turn_row(tmp_path, monkeypatch):
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw2.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    existing_segments = [("s1", "raw2_seg00000.flac", duration, "youtube/raw2")]
    result = replay_one(
        "raw2", str(wav_path), "youtube",
        turns=[(0, 0.0, duration, "SPEAKER_UNKNOWN")],
        existing_segments=existing_segments,
    )

    assert result["ok"] is True
    assert result["turn_rows"] == []
    assert result["start_end_updates"] == [("s1", 0.0, duration)]  # start/end still backfilled


def test_replay_one_guard1_fails_on_count_mismatch(tmp_path, monkeypatch):
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw3.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    # Catalog claims 2 segments exist, but replay only produces 1 window.
    existing_segments = [
        ("s1", "raw3_seg00000.flac", duration, "youtube/raw3"),
        ("s2", "raw3_seg00001.flac", duration, "youtube/raw3"),
    ]
    result = replay_one(
        "raw3", str(wav_path), "youtube",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
        existing_segments=existing_segments,
    )

    assert result["ok"] is False
    assert "guard 1" in result["reason"]
    assert result["turn_rows"] == []
    assert result["start_end_updates"] == []


def test_replay_one_guard2_fails_on_duration_mismatch(tmp_path, monkeypatch):
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw4.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    # Stored duration_sec (99.0) disagrees wildly with what replay produces (6.0).
    existing_segments = [("s1", "raw4_seg00000.flac", 99.0, "youtube/raw4")]
    result = replay_one(
        "raw4", str(wav_path), "youtube",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
        existing_segments=existing_segments,
    )

    assert result["ok"] is False
    assert "guard 2" in result["reason"]


def test_replay_one_guard3_fails_when_index_unmatched(tmp_path, monkeypatch):
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw5.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    # Only seg index 1 exists in the catalog — replay's first window is index 0.
    existing_segments = [("s1", "raw5_seg00001.flac", duration, "youtube/raw5")]
    result = replay_one(
        "raw5", str(wav_path), "youtube",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
        existing_segments=existing_segments,
    )

    assert result["ok"] is False
    assert "guard 3" in result["reason"]


def test_replay_one_unreadable_audio_is_not_ok(tmp_path):
    result = replay_one(
        "raw6", str(tmp_path / "does_not_exist.wav"), "youtube",
        turns=[(0, 0.0, 5.0, "SPEAKER_00")],
        existing_segments=[("s1", "raw6_seg00000.flac", 5.0, "youtube/raw6")],
    )
    assert result["ok"] is False


# ---------------------------------------------------------------------------
# run() — DB-level discovery + orchestration against a scratch catalog
# ---------------------------------------------------------------------------

def test_run_end_to_end_writes_turns_and_start_end(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw7.wav", duration)

    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES ('raw7', ?, 'youtube')",
        [str(wav_path)],
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('raw7', 0, 0.0, ?, 'SPEAKER_00')",
        [duration],
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) "
        "VALUES ('s1', 'raw7_seg00000.flac', 'youtube', 'raw7', 'youtube/raw7', ?)",
        [duration],
    )

    result = run(conn)

    assert result == {"processed": 1, "ok": 1, "skipped": 0, "turns_written": 1, "failures": []}

    turn_row = conn.execute("SELECT id, speaker_tag, provenance FROM segment_turns").fetchone()
    assert turn_row == ("s1", "SPEAKER_00", "vad_replay")

    seg_row = conn.execute("SELECT start_sec, end_sec FROM segments WHERE id = 's1'").fetchone()
    assert seg_row == (0.0, duration)


def test_run_dry_run_writes_nothing(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw8.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES ('raw8', ?, 'youtube')",
        [str(wav_path)],
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('raw8', 0, 0.0, ?, 'SPEAKER_00')",
        [duration],
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) "
        "VALUES ('s1', 'raw8_seg00000.flac', 'youtube', 'raw8', 'youtube/raw8', ?)",
        [duration],
    )

    result = run(conn, dry_run=True)

    assert result["ok"] == 1
    assert result["turns_written"] == 1  # reported, but not committed
    assert conn.execute("SELECT count(*) FROM segment_turns").fetchone()[0] == 0
    assert conn.execute("SELECT start_sec FROM segments WHERE id = 's1'").fetchone()[0] is None


def test_run_is_idempotent_second_run_finds_nothing(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    duration = 6.0
    wav_path = _make_wav(tmp_path, "raw9.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES ('raw9', ?, 'youtube')",
        [str(wav_path)],
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('raw9', 0, 0.0, ?, 'SPEAKER_00')",
        [duration],
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) "
        "VALUES ('s1', 'raw9_seg00000.flac', 'youtube', 'raw9', 'youtube/raw9', ?)",
        [duration],
    )

    first = run(conn)
    assert first["processed"] == 1

    second = run(conn)
    assert second == {"processed": 0, "ok": 0, "skipped": 0, "turns_written": 0, "failures": []}


def test_run_skips_failing_raw_id_without_touching_others(tmp_path, monkeypatch, scratch_conn):
    conn = scratch_conn
    duration = 6.0
    good_wav = _make_wav(tmp_path, "raw_good.wav", duration)
    bad_wav = _make_wav(tmp_path, "raw_bad.wav", duration)
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES "
        "('raw_good', ?, 'youtube'), ('raw_bad', ?, 'youtube')",
        [str(good_wav), str(bad_wav)],
    )
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) VALUES "
        "('raw_good', 0, 0.0, ?, 'SPEAKER_00'), ('raw_bad', 0, 0.0, ?, 'SPEAKER_00')",
        [duration, duration],
    )
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key, duration_sec) VALUES "
        "('sg1', 'raw_good_seg00000.flac', 'youtube', 'raw_good', 'youtube/raw_good', ?), "
        "('sb1', 'raw_bad_seg00000.flac', 'youtube', 'raw_bad', 'youtube/raw_bad', 999.0)",
        [duration],
    )

    result = run(conn)

    assert result["ok"] == 1
    assert result["skipped"] == 1
    assert result["failures"][0]["raw_id"] == "raw_bad"

    turn_ids = [r[0] for r in conn.execute("SELECT id FROM segment_turns").fetchall()]
    assert turn_ids == ["sg1"]

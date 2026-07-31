from pathlib import Path

import duckdb
import numpy as np
import pytest
import soundfile as sf

import pipeline.nodes.segment as segment
from pipeline.catalog.catalog import init_schema
from pipeline.nodes.segment import (
    MARK_LEGACY_UNUSABLE_SQL,
    MAX_DUR,
    MIN_DUR,
    TARGET_SR,
    _check_legacy_sidecar,
    _pregate_one,
    _pregate_score,
    _segment_id,
    _segments_out_dir,
    _vad_cut_one,
    compute_pregate_snr,
    discover_diarize,
    discover_vad_cut,
)


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


# ---------------------------------------------------------------------------
# _segment_id() — stable md5-based convention from docs/MANIFEST_SCHEMA.md
# ---------------------------------------------------------------------------

def test_segment_id_stable_for_same_path(tmp_path):
    p = tmp_path / "a_seg00000.wav"
    assert _segment_id(p) == _segment_id(p)


def test_segment_id_differs_for_different_paths(tmp_path):
    a = tmp_path / "a_seg00000.wav"
    b = tmp_path / "a_seg00001.wav"
    assert _segment_id(a) != _segment_id(b)


def test_segment_id_is_12_hex_chars(tmp_path):
    seg_id = _segment_id(tmp_path / "x.wav")
    assert len(seg_id) == 12
    int(seg_id, 16)  # raises ValueError if not hex


# ---------------------------------------------------------------------------
# _check_legacy_sidecar() — legacy `_segments.jsonl` reuse check (I/O, tmp_path)
# ---------------------------------------------------------------------------

def test_check_legacy_sidecar_hit(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    (tmp_path / "rthk").mkdir()
    wav_path = "/mnt/Drive2/canto-corpus/data/raw/rthk/20250101_prog_abc123.wav"
    sidecar = tmp_path / "rthk" / "20250101_prog_abc123_segments.jsonl"
    sidecar.write_text('{"seg_path": "x"}\n{"seg_path": "y"}\n')

    raw_id, out_path, source, n = _check_legacy_sidecar(("abc123", wav_path, "rthk"))
    assert raw_id == "abc123"
    assert out_path == wav_path
    assert source == "rthk"
    assert n == 2


def test_check_legacy_sidecar_miss_no_file(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    (tmp_path / "rthk").mkdir()
    wav_path = "/mnt/Drive2/canto-corpus/data/raw/rthk/20250101_missing_def456.wav"

    _, _, _, n = _check_legacy_sidecar(("def456", wav_path, "rthk"))
    assert n == 0


def test_check_legacy_sidecar_miss_empty_file(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    (tmp_path / "rthk").mkdir()
    wav_path = "/mnt/Drive2/canto-corpus/data/raw/rthk/20250101_empty_ghi789.wav"
    sidecar = tmp_path / "rthk" / "20250101_empty_ghi789_segments.jsonl"
    sidecar.write_text("")

    _, _, _, n = _check_legacy_sidecar(("ghi789", wav_path, "rthk"))
    assert n == 0  # empty sidecar counts as a cache miss, not a reuse hit


# ---------------------------------------------------------------------------
# compute_pregate_snr() — 03b's own sliding-hop percentile formula
# ---------------------------------------------------------------------------

def test_compute_pregate_snr_uniform_signal_near_zero():
    rng = np.random.default_rng(0)
    wav = rng.normal(scale=0.1, size=TARGET_SR * 2).astype(np.float32)
    snr = compute_pregate_snr(wav, TARGET_SR)
    assert -3.0 <= snr <= 3.0  # uniform-energy noise: ~flat frame energies


def test_compute_pregate_snr_loud_and_quiet_mix_is_higher():
    rng = np.random.default_rng(0)
    quiet = rng.normal(scale=0.001, size=TARGET_SR).astype(np.float32)
    loud = rng.normal(scale=0.5, size=TARGET_SR).astype(np.float32)
    mixed = np.concatenate([quiet, loud])
    uniform = rng.normal(scale=0.1, size=TARGET_SR * 2).astype(np.float32)

    snr_mixed = compute_pregate_snr(mixed, TARGET_SR)
    snr_uniform = compute_pregate_snr(uniform, TARGET_SR)
    assert snr_mixed > snr_uniform


def test_compute_pregate_snr_empty_array_returns_zero():
    assert compute_pregate_snr(np.array([], dtype=np.float32), TARGET_SR) == 0.0


# ---------------------------------------------------------------------------
# _pregate_one() — fail-open on unreadable audio (verbatim 03b behaviour)
# ---------------------------------------------------------------------------

def test_pregate_one_fail_open_on_missing_file(tmp_path):
    result = _pregate_one(
        "seg_missing", str(tmp_path / "does_not_exist.wav"), min_snr=25.0, min_dnsmos=3.0,
    )
    assert result["pass"] is True
    assert result["fail_reason"] is None
    assert result["snr_db"] is None
    assert result["dnsmos"] is None


def test_pregate_one_rejects_low_snr(tmp_path):
    wav_path = tmp_path / "quiet.wav"
    rng = np.random.default_rng(0)
    wav = rng.normal(scale=0.1, size=TARGET_SR * 2).astype(np.float32)
    sf.write(str(wav_path), wav, TARGET_SR, subtype="PCM_16")

    result = _pregate_one("seg_quiet", str(wav_path), min_snr=999.0, min_dnsmos=0.0)
    assert result["pass"] is False
    assert result["fail_reason"] == "snr"
    assert result["dnsmos"] is None  # DNSMOS skipped once SNR already failed


# ---------------------------------------------------------------------------
# _pregate_score() — pure scoring core extracted 2026-07-31 for PregateWorker's
# GPU subprocess path; _pregate_one() delegates to it after its own sf.read().
# ---------------------------------------------------------------------------

def test_pregate_score_rejects_low_snr():
    rng = np.random.default_rng(0)
    wav = rng.normal(scale=0.1, size=TARGET_SR * 2).astype(np.float32)

    result = _pregate_score(wav, TARGET_SR, min_snr=999.0, min_dnsmos=0.0)
    assert result["pass"] is False
    assert result["fail_reason"] == "snr"
    assert result["dnsmos"] is None  # DNSMOS skipped once SNR already failed


def test_pregate_score_fail_open_on_dnsmos_exception():
    rng = np.random.default_rng(0)
    quiet = rng.normal(scale=0.001, size=TARGET_SR).astype(np.float32)
    loud = rng.normal(scale=0.5, size=TARGET_SR).astype(np.float32)
    wav = np.concatenate([quiet, loud])  # passes a low min_snr so DNSMOS runs

    def _boom(*a, **kw):
        raise RuntimeError("simulated DNSMOS session failure")

    result = _pregate_score(wav, TARGET_SR, min_snr=0.0, min_dnsmos=3.0, dnsmos_instance=_boom)
    assert result["pass"] is True  # fail-open, not filter.acoustic's dnsmos_error reject
    assert result["fail_reason"] is None
    assert result["snr_db"] is None
    assert result["dnsmos"] is None


def test_pregate_score_matches_pregate_one_on_same_audio(tmp_path):
    wav_path = tmp_path / "quiet.wav"
    rng = np.random.default_rng(0)
    wav = rng.normal(scale=0.1, size=TARGET_SR * 2).astype(np.float32)
    sf.write(str(wav_path), wav, TARGET_SR, subtype="PCM_16")

    via_file = _pregate_one("seg_quiet", str(wav_path), min_snr=999.0, min_dnsmos=0.0)
    via_array = _pregate_score(wav, TARGET_SR, min_snr=999.0, min_dnsmos=0.0)

    for key in ("snr_db", "dnsmos", "pass", "fail_reason"):
        assert via_file[key] == via_array[key]


# ---------------------------------------------------------------------------
# _segments_out_dir() — P5-C sharding-aware output dir selection.
# ---------------------------------------------------------------------------

def test_segments_out_dir_falls_back_to_segments_root_when_disabled(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": False})

    out_dir = _segments_out_dir("some_raw_id", "podcast")
    assert out_dir == tmp_path / "podcast"


def test_segments_out_dir_uses_shard_root_when_enabled(tmp_path, monkeypatch):
    shard0, shard1 = tmp_path / "shard0", tmp_path / "shard1"
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": True, "n_shards": 2})
    monkeypatch.setattr(segment, "_shard_root", lambda key: shard0 if key == "a" else shard1)

    assert _segments_out_dir("a", "podcast") == shard0 / "podcast"
    assert _segments_out_dir("b", "podcast") == shard1 / "podcast"


# ---------------------------------------------------------------------------
# _vad_cut_one() — VAD-and-cut plumbing, with a monkeypatched VAD window so the
# test exercises the cutting/writing/id-generation logic deterministically
# rather than depending on Silero VAD's actual speech-detection behaviour on
# synthetic audio.
# ---------------------------------------------------------------------------

def test_vad_cut_one_writes_expected_segment(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": False})

    duration = 6.0
    rng = np.random.default_rng(0)
    wav48 = rng.normal(scale=0.2, size=int(TARGET_SR * duration)).astype(np.float32)
    raw_dir = tmp_path / "_raw_src"
    raw_dir.mkdir()
    wav_path = raw_dir / "20250101_prog_rawid1.wav"
    sf.write(str(wav_path), wav48, TARGET_SR, subtype="PCM_16")

    # Force one VAD window spanning the whole turn, regardless of what Silero
    # VAD would actually detect on synthetic noise.
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    result = _vad_cut_one(
        raw_id="rawid1",
        wav_path=str(wav_path),
        source="podcast",
        source_url="https://example.com/x",
        program="Test Program",
        domain="podcast",
        style="casual",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
    )

    assert result["error"] is None
    assert result["n_segments"] == 1
    row = result["segment_rows"][0]
    assert row["raw_id"] == "rawid1"
    assert row["source"] == "podcast"
    assert MIN_DUR <= row["duration_sec"] <= MAX_DUR
    assert Path(row["audio_path"]).exists()
    assert Path(row["audio_path"]).name == "20250101_prog_rawid1_seg00000.flac"
    assert row["recording_key"] == "podcast/20250101_prog_rawid1"
    assert row["start_sec"] == 0.0
    assert row["end_sec"] == duration

    turn_row = result["turn_rows"][0]
    assert turn_row["id"] == row["id"]
    assert turn_row["recording_key"] == "podcast/20250101_prog_rawid1"
    assert turn_row["speaker_tag"] == "SPEAKER_00"
    assert turn_row["start_sec"] == 0.0
    assert turn_row["end_sec"] == duration
    assert turn_row["provenance"] == "segment_vad_cut"


def test_vad_cut_one_speaker_unknown_writes_no_turn_row(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": False})

    duration = 6.0
    rng = np.random.default_rng(0)
    wav48 = rng.normal(scale=0.2, size=int(TARGET_SR * duration)).astype(np.float32)
    raw_dir = tmp_path / "_raw_src1b"
    raw_dir.mkdir()
    wav_path = raw_dir / "20250101_prog_rawid1b.wav"
    sf.write(str(wav_path), wav48, TARGET_SR, subtype="PCM_16")

    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    result = _vad_cut_one(
        raw_id="rawid1b",
        wav_path=str(wav_path),
        source="podcast",
        source_url="",
        program="",
        domain="",
        style="",
        turns=[(0, 0.0, duration, "SPEAKER_UNKNOWN")],
    )

    assert result["error"] is None
    assert result["n_segments"] == 1  # clip is still cut ...
    assert result["turn_rows"] == []  # ... but no fabricated speaker_tag is recorded


def test_vad_cut_one_skips_windows_outside_duration_bounds(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": False})

    duration = 25.0  # deliberately long turn
    rng = np.random.default_rng(0)
    wav48 = rng.normal(scale=0.2, size=int(TARGET_SR * duration)).astype(np.float32)
    raw_dir = tmp_path / "_raw_src2"
    raw_dir.mkdir()
    wav_path = raw_dir / "20250101_prog_rawid2.wav"
    sf.write(str(wav_path), wav48, TARGET_SR, subtype="PCM_16")

    # One VAD window spanning the full 25s turn — over MAX_DUR (20s), must be
    # rejected rather than cut.
    monkeypatch.setattr(
        segment, "_get_vad_segments_in_window",
        lambda wav16, window_start, window_end, chunk_sec=60.0: [(window_start, window_end)],
    )

    result = _vad_cut_one(
        raw_id="rawid2",
        wav_path=str(wav_path),
        source="podcast",
        source_url="",
        program="",
        domain="",
        style="",
        turns=[(0, 0.0, duration, "SPEAKER_00")],
    )

    assert result["error"] is None
    assert result["n_segments"] == 0
    assert result["segment_rows"] == []
    assert result["turn_rows"] == []


def test_vad_cut_one_unreadable_audio_reports_error(tmp_path, monkeypatch):
    monkeypatch.setattr(segment, "SEGMENTS_ROOT", tmp_path)
    monkeypatch.setattr(segment, "_SHARDING", {"enabled": False})

    result = _vad_cut_one(
        raw_id="rawid3",
        wav_path=str(tmp_path / "does_not_exist.wav"),
        source="podcast",
        source_url="",
        program="",
        domain="",
        style="",
        turns=[(0, 0.0, 5.0, "SPEAKER_00")],
    )

    assert result["n_segments"] == 0
    assert result["segment_rows"] == []
    assert result["turn_rows"] == []
    assert result["error"] is not None


# ---------------------------------------------------------------------------
# Speaker ID v2 Phase A3 (docs/SPEAKER_ID_V2_PLAN.md §4 A3/§11.1-11.4):
# MARK_LEGACY_UNUSABLE_SQL, DIARIZE_DISCOVER_SQL's known_unusable re-queue
# branch, and VAD_CUT_DISCOVER_SQL's defence-in-depth re-cut guard.
# ---------------------------------------------------------------------------

def _insert_raw_file(conn, raw_id, source="youtube", wav_path=None):
    conn.execute(
        "INSERT INTO raw_files (raw_id, wav_path, source) VALUES (?, ?, ?)",
        [raw_id, wav_path or f"/raw/{source}/{raw_id}.flac", source],
    )


def _insert_raw_segments(conn, raw_id, provenance, n_segments=10):
    conn.execute(
        "INSERT INTO raw_segments (raw_id, n_segments, provenance) VALUES (?, ?, ?)",
        [raw_id, n_segments, provenance],
    )


def _insert_segment_row(conn, seg_id, raw_id, recording_key, source="youtube"):
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, raw_id, recording_key) VALUES (?, ?, ?, ?, ?)",
        [seg_id, f"/segs/{seg_id}.flac", source, raw_id, recording_key],
    )


def _insert_scan_marker(conn, recording_key, provenance, sidecar_found=True):
    conn.execute(
        "INSERT INTO recording_turns_scan (recording_key, sidecar_found, provenance) VALUES (?, ?, ?)",
        [recording_key, sidecar_found, provenance],
    )


def test_mark_legacy_unusable_flips_only_no_real_tags_rows(scratch_conn):
    conn = scratch_conn
    _insert_raw_file(conn, "r1")
    _insert_raw_file(conn, "r2")
    _insert_raw_segments(conn, "r1", "legacy_reused")
    _insert_raw_segments(conn, "r2", "legacy_reused")
    _insert_segment_row(conn, "s1", "r1", "youtube/r1")
    _insert_segment_row(conn, "s2", "r2", "youtube/r2")
    _insert_scan_marker(conn, "youtube/r1", "no_real_tags")
    _insert_scan_marker(conn, "youtube/r2", "legacy_sidecar")  # has real tags

    conn.execute(MARK_LEGACY_UNUSABLE_SQL)

    rows = dict(conn.execute("SELECT raw_id, provenance FROM raw_segments ORDER BY 1").fetchall())
    assert rows == {"r1": "legacy_unusable", "r2": "legacy_reused"}


def test_mark_legacy_unusable_is_idempotent(scratch_conn):
    conn = scratch_conn
    _insert_raw_file(conn, "r1")
    _insert_raw_segments(conn, "r1", "legacy_reused")
    _insert_segment_row(conn, "s1", "r1", "youtube/r1")
    _insert_scan_marker(conn, "youtube/r1", "no_real_tags")

    conn.execute(MARK_LEGACY_UNUSABLE_SQL)
    conn.execute(MARK_LEGACY_UNUSABLE_SQL)  # second run must be a no-op, not an error

    row = conn.execute("SELECT provenance FROM raw_segments WHERE raw_id = 'r1'").fetchone()
    assert row == ("legacy_unusable",)


def test_discover_diarize_requeues_legacy_unusable_rows(scratch_conn):
    conn = scratch_conn
    _insert_raw_file(conn, "fresh1")  # never seen — genuinely new
    _insert_raw_file(conn, "bad1")    # already marked legacy_unusable
    _insert_raw_file(conn, "done1")   # already has diarization_turns — must not resurface
    _insert_raw_segments(conn, "bad1", "legacy_unusable")
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('done1', 0, 0.0, 5.0, 'SPEAKER_00')"
    )
    _insert_raw_segments(conn, "done1", "legacy_unusable")

    rows = discover_diarize(conn)
    by_id = {r[0]: r[3] for r in rows}  # raw_id -> known_unusable

    assert by_id == {"fresh1": False, "bad1": True}
    assert "done1" not in by_id  # has diarization_turns -> excluded regardless of provenance


def test_vad_cut_discover_excludes_raw_id_with_existing_segments(scratch_conn):
    """The defence-in-depth guard: even if raw_segments state is somehow
    vacated/altered for a raw_id that already has cut segments, vad_cut must
    never re-discover it (docs/SPEAKER_ID_V2_PLAN.md §11.1)."""
    conn = scratch_conn
    _insert_raw_file(conn, "r1")
    _insert_raw_file(conn, "r2")
    conn.execute(
        "INSERT INTO diarization_turns (raw_id, turn_idx, start_sec, end_sec, speaker_tag) "
        "VALUES ('r1', 0, 0.0, 5.0, 'SPEAKER_00'), ('r2', 0, 0.0, 5.0, 'SPEAKER_00')"
    )
    # r1: has diarization_turns + existing segments, but NO raw_segments row
    # (the exact hazardous state a buggy re-queue implementation could produce).
    _insert_segment_row(conn, "s1", "r1", "youtube/r1")
    # r2: has diarization_turns, no segments, no raw_segments row — genuine new work.

    raw_ids = discover_vad_cut(conn)

    assert "r1" not in raw_ids  # must never be re-cut
    assert "r2" in raw_ids

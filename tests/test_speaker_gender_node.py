"""T44 speaker.gender — per-speaker (not per-segment) gender classification.

speaker.gender writes into its own `speaker_gender` table, never into `speakers`, because
speaker.cluster is `speakers`' sole full-row writer and reassigns speaker_id from scratch on
every recompute (see pipeline/nodes/speaker_gender.py's module docstring). These tests never
load the real audeering model or real audio -- `_ModelHead` and `bus.decode` are monkeypatched
so the tests stay fast and offline.
"""

import asyncio

import duckdb
import numpy as np
import pytest

from pipeline.catalog.catalog import init_schema
from pipeline.nodes.speaker_gender import (
    GENDER_CONFIDENCE_MIN,
    SAMPLES_PER_SPEAKER,
    _decide_gender,
    discover,
    run_speaker_gender,
)


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def _seed_speaker(conn, speaker_id, segments):
    """segments: list of (seg_id, audio_path, duration_sec)."""
    for seg_id, audio_path, duration_sec in segments:
        conn.execute(
            "INSERT INTO segments (id, audio_path, source, duration_sec) VALUES (?, ?, 'podcast', ?)",
            [seg_id, audio_path, duration_sec],
        )
        conn.execute(
            "INSERT INTO speakers (id, speaker_id, provenance) VALUES (?, ?, 'speaker_cluster')",
            [seg_id, speaker_id],
        )


# ---------------------------------------------------------------------------
# _decide_gender — pure logic
# ---------------------------------------------------------------------------

def test_decide_gender_confident_female():
    assert _decide_gender(p_female=0.9, p_male=0.05, p_child=0.05) == "female"


def test_decide_gender_confident_male():
    assert _decide_gender(p_female=0.05, p_male=0.9, p_child=0.05) == "male"


def test_decide_gender_low_confidence_is_unknown():
    top = GENDER_CONFIDENCE_MIN - 0.01
    assert _decide_gender(p_female=top, p_male=top - 0.1, p_child=1 - top - (top - 0.1)) == "unknown"


def test_decide_gender_child_dominant_is_unknown():
    assert _decide_gender(p_female=0.2, p_male=0.2, p_child=0.6) == "unknown"


def test_decide_gender_exactly_at_threshold_counts_as_confident():
    p_female = GENDER_CONFIDENCE_MIN
    assert _decide_gender(p_female=p_female, p_male=p_female - 0.1, p_child=0.1) == "female"


# ---------------------------------------------------------------------------
# discover() — anti-join + per-speaker sample cap
# ---------------------------------------------------------------------------

def test_discover_skips_speakers_already_classified(scratch_conn):
    conn = scratch_conn
    _seed_speaker(conn, "spk_000001", [("s1", "/tmp/s1.flac", 5.0)])
    conn.execute(
        "INSERT INTO speaker_gender (speaker_id, gender, provenance) VALUES "
        "('spk_000001', 'female', 'speaker_gender_node')"
    )
    assert discover(conn) == []


def test_discover_includes_not_yet_classified_speaker(scratch_conn):
    conn = scratch_conn
    _seed_speaker(conn, "spk_000002", [("s2", "/tmp/s2.flac", 5.0)])
    rows = discover(conn)
    assert [r[:3] for r in rows] == [("spk_000002", "s2", "/tmp/s2.flac")]


def test_discover_caps_samples_per_speaker_preferring_longest(scratch_conn):
    conn = scratch_conn
    segments = [(f"s{i}", f"/tmp/s{i}.flac", float(i)) for i in range(1, SAMPLES_PER_SPEAKER + 3)]
    _seed_speaker(conn, "spk_000003", segments)
    rows = discover(conn)
    assert len(rows) == SAMPLES_PER_SPEAKER
    got_durations = sorted((r[3] for r in rows), reverse=True)
    want_durations = sorted((d for _, _, d in segments), reverse=True)[:SAMPLES_PER_SPEAKER]
    assert got_durations == want_durations


def test_discover_skips_segments_with_no_speaker_id(scratch_conn):
    conn = scratch_conn
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, duration_sec) VALUES ('s5', '/tmp/s5.flac', 'podcast', 5.0)"
    )
    conn.execute(
        "INSERT INTO speakers (id, speaker_id, provenance) VALUES ('s5', NULL, 'speaker_cluster')"
    )
    assert discover(conn) == []


# ---------------------------------------------------------------------------
# run_speaker_gender() — end to end, model + audio decode mocked out
# ---------------------------------------------------------------------------

class _FakeModelHead:
    """Deterministic stand-in for the real audeering model: always confidently female."""

    def __init__(self, device):
        self.device = device
        self._torch = None  # _infer_with_oom_halving only touches this on a real OOM

    def predict_batch(self, signals):
        return [(30.0, 0.9, 0.05, 0.05) for _ in signals]  # age_years, p_female, p_male, p_child


@pytest.fixture(autouse=True)
def _mock_model_and_audio(monkeypatch):
    import pipeline.audio.bus as bus
    import pipeline.nodes.speaker_gender as speaker_gender

    monkeypatch.setattr(speaker_gender, "_ModelHead", _FakeModelHead)
    monkeypatch.setattr(bus, "decode", lambda path, sr, mono=True: np.zeros(sr, dtype=np.float32))


def test_run_speaker_gender_writes_one_row_per_speaker(scratch_conn):
    conn = scratch_conn
    _seed_speaker(conn, "spk_000010", [("a1", "/tmp/a1.flac", 5.0), ("a2", "/tmp/a2.flac", 8.0)])
    _seed_speaker(conn, "spk_000011", [("b1", "/tmp/b1.flac", 6.0)])

    result = asyncio.run(run_speaker_gender(conn=conn))
    assert result["processed"] == 2
    assert result["errors"] == 0

    rows = conn.execute(
        "SELECT speaker_id, gender, n_segments_sampled FROM speaker_gender ORDER BY speaker_id"
    ).fetchall()
    assert rows == [
        ("spk_000010", "female", 2),
        ("spk_000011", "female", 1),
    ]


def test_run_speaker_gender_is_idempotent_via_anti_join(scratch_conn):
    conn = scratch_conn
    _seed_speaker(conn, "spk_000020", [("c1", "/tmp/c1.flac", 5.0)])

    first = asyncio.run(run_speaker_gender(conn=conn))
    assert first["processed"] == 1

    second = asyncio.run(run_speaker_gender(conn=conn))
    assert second["processed"] == 0


def test_run_speaker_gender_with_no_candidates_returns_zero(scratch_conn):
    conn = scratch_conn
    result = asyncio.run(run_speaker_gender(conn=conn))
    assert result == {"processed": 0, "errors": 0}


def test_run_speaker_gender_never_calls_connect_when_conn_passed(scratch_conn, monkeypatch):
    """Same conn= injection contract as every other node -- see tests/test_run_many.py."""
    import pipeline.catalog.catalog as catalog

    def _boom(*a, **kw):
        raise AssertionError("connect() must not be called when conn= is passed")

    monkeypatch.setattr(catalog, "connect", _boom)
    _seed_speaker(scratch_conn, "spk_000030", [("d1", "/tmp/d1.flac", 5.0)])
    result = asyncio.run(run_speaker_gender(conn=scratch_conn))
    assert result["processed"] == 1

import asyncio

import duckdb
import numpy as np
import pytest

import pipeline.nodes.speaker as speaker
from pipeline.catalog.catalog import init_schema
from pipeline.nodes.speaker import (
    _centroid_cosines,
    _check_sidecar,
    _load_npy,
    discover_stale_embed,
    pooled_centroids,
    run_speaker_cluster,
    run_speaker_embed,
    stage1_within_recording,
    stage2_global_link,
)


# ---------------------------------------------------------------------------
# _CLUSTER_SAMPLE_MAX / sample-then-assign path -- deleted in T39 Phase 2
# ---------------------------------------------------------------------------

def test_cluster_sample_max_is_gone():
    """The old sample-then-assign fallback (>12,000 embeddings -> cluster a
    2% sample, argmax-assign the rest with no distance threshold) was the
    root cause of the measured 6.9x speaker_id over-split -- see
    docs/SPEAKER_RECLUSTER_PLAN.md §1.4. T39 Phase 2 deletes it entirely;
    Stage 2 clusters exact pooled group centroids instead, never raw segments."""
    assert not hasattr(speaker, "_CLUSTER_SAMPLE_MAX")
    assert not hasattr(speaker, "cluster_embeddings")


# ---------------------------------------------------------------------------
# stage1_within_recording() -- Stage 1a (tag grouping) / 1b (cosine grouping)
# ---------------------------------------------------------------------------

def _norm(vecs: np.ndarray) -> np.ndarray:
    return vecs / np.linalg.norm(vecs, axis=1, keepdims=True)


def test_stage1_tag_grouping_ignores_cosine_distance():
    """1a: segments with a real speaker_tag group by tag directly, even if
    two same-tag embeddings are cosine-far apart and would never merge under
    ordinary clustering -- ground truth wins over the embedding."""
    rng = np.random.default_rng(0)
    emb = _norm(np.array([
        [1.0, 0.0, 0.0],
        [0.0, 1.0, 0.0],  # far from the first, but same tag
        [0.0, 0.0, 1.0],
    ]) + rng.normal(scale=0.001, size=(3, 3)))
    recording_keys = ["rthk/rec1"] * 3
    speaker_tags = ["SPEAKER_00", "SPEAKER_00", "SPEAKER_01"]
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, recording_keys, speaker_tags)
    assert group_id[0] == group_id[1]
    assert group_id[2] != group_id[0]
    assert group_rk == ["rthk/rec1", "rthk/rec1"]


def test_stage1_untagged_synthetic_two_voice_recording_splits_in_two():
    """1b: a recording with no segment_turns rows and two clearly distinct
    voices splits into exactly 2 groups at the default threshold."""
    rng = np.random.default_rng(0)
    a = _norm(np.tile([1.0, 0.0, 0.0], (5, 1)) + rng.normal(scale=0.01, size=(5, 3)))
    b = _norm(np.tile([0.0, 1.0, 0.0], (5, 1)) + rng.normal(scale=0.01, size=(5, 3)))
    emb = np.vstack([a, b])
    recording_keys = ["podcast/recA"] * 10
    speaker_tags = [None] * 10
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, recording_keys, speaker_tags)
    assert len(set(group_id[:5])) == 1
    assert len(set(group_id[5:])) == 1
    assert group_id[0] != group_id[5]
    assert len(set(group_id)) == 2
    assert all(rk == "podcast/recA" for rk in group_rk)


def test_stage1_untagged_single_voice_recording_stays_one_group():
    rng = np.random.default_rng(0)
    emb = _norm(np.tile([1.0, 0.0, 0.0], (4, 1)) + rng.normal(scale=0.005, size=(4, 3)))
    recording_keys = ["rthk/rec2"] * 4
    speaker_tags = [None] * 4
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, recording_keys, speaker_tags)
    assert len(set(group_id)) == 1
    assert group_rk == ["rthk/rec2"]


def test_stage1_partial_tag_coverage_untagged_falls_through_to_1b():
    """A recording where some segments carry a real tag and others don't --
    the plan doc §4.3 'known gap' case. Tagged segments group by tag; the
    untagged remainder still gets its own cosine-based group(s)."""
    rng = np.random.default_rng(0)
    tagged = _norm(np.tile([1.0, 0.0, 0.0], (2, 1)) + rng.normal(scale=0.005, size=(2, 3)))
    untagged = _norm(np.tile([0.0, 1.0, 0.0], (2, 1)) + rng.normal(scale=0.005, size=(2, 3)))
    emb = np.vstack([tagged, untagged])
    recording_keys = ["youtube/recX"] * 4
    speaker_tags = ["SPEAKER_00", "SPEAKER_00", None, None]
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, recording_keys, speaker_tags)
    assert group_id[0] == group_id[1]
    assert group_id[2] == group_id[3]
    assert group_id[0] != group_id[2]
    assert len(group_rk) == 2


def test_stage1_groups_are_globally_unique_across_recordings():
    """Two different recordings, each with its own single tight cluster, must
    never be merged into the same group id just because Stage 1 runs
    recording-by-recording -- group ids are a flat global namespace."""
    rng = np.random.default_rng(0)
    a = _norm(np.tile([1.0, 0.0, 0.0], (3, 1)) + rng.normal(scale=0.005, size=(3, 3)))
    b = _norm(np.tile([1.0, 0.0, 0.0], (3, 1)) + rng.normal(scale=0.005, size=(3, 3)))
    emb = np.vstack([a, b])
    recording_keys = ["rthk/recA"] * 3 + ["rthk/recB"] * 3
    speaker_tags = [None] * 6
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, recording_keys, speaker_tags)
    assert group_id[0] != group_id[3]
    assert group_rk[group_id[0]] == "rthk/recA"
    assert group_rk[group_id[3]] == "rthk/recB"


# ---------------------------------------------------------------------------
# pooled_centroids() -- Stage 0 quality pre-filter + L2-normalized pooling
# ---------------------------------------------------------------------------

def test_pooled_centroids_are_l2_normalized():
    emb = _norm(np.array([[1.0, 0.5, 0.0], [0.9, 0.6, 0.1], [0.0, 1.0, 0.0]]))
    group_id = np.array([0, 0, 1])
    quality_ok = np.array([True, True, True])
    pooled = pooled_centroids(emb, group_id, quality_ok)
    norms = np.linalg.norm(pooled, axis=1)
    assert np.allclose(norms, 1.0)


def test_pooled_centroids_excludes_low_quality_members():
    """A group with one high-quality and one low-quality (short/pregate-failed)
    member must pool using only the high-quality one -- the low-quality
    embedding is deliberately noisy and must not shift the centroid."""
    good = np.array([1.0, 0.0, 0.0])
    bad = np.array([0.0, 0.0, 1.0])  # would badly skew the mean if included
    emb = _norm(np.vstack([good, good, bad]))
    group_id = np.array([0, 0, 0])
    quality_ok = np.array([True, True, False])
    pooled = pooled_centroids(emb, group_id, quality_ok)
    assert pooled[0] @ _norm(good.reshape(1, -1))[0] > 0.99


def test_pooled_centroids_falls_back_to_all_members_when_none_quality_ok():
    """A group where every member fails the quality filter must still get a
    defined centroid (fallback: pool everyone) rather than NaN/undefined."""
    emb = _norm(np.array([[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]]))
    group_id = np.array([0, 0])
    quality_ok = np.array([False, False])
    pooled = pooled_centroids(emb, group_id, quality_ok)
    assert not np.isnan(pooled).any()
    assert np.isclose(np.linalg.norm(pooled[0]), 1.0)


# ---------------------------------------------------------------------------
# stage2_global_link() -- cross-source linking with cannot-link constraint
# ---------------------------------------------------------------------------

def test_stage2_merges_similar_groups_from_different_recordings():
    """The whole point of Stage 2: the same presenter's pooled centroid from
    two different recordings (even different sources) must merge into one
    final speaker."""
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [0.98, 0.02, 0.0]]))
    group_rk = ["rthk/recA", "youtube/recB"]
    labels = stage2_global_link(pooled, group_rk)
    assert labels[0] == labels[1]


def test_stage2_cannot_link_same_recording_never_merges_even_if_identical():
    """Two Stage-1 groups from the SAME recording are, by diarization's own
    evidence, different people -- must never merge even with identical
    (cosine-distance-zero) centroids. This is the core Stage 2 constraint."""
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [1.0, 0.0, 0.0]]))  # identical
    group_rk = ["rthk/recA", "rthk/recA"]
    labels = stage2_global_link(pooled, group_rk)
    assert labels[0] != labels[1]


def test_stage2_far_apart_groups_stay_separate():
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]]))
    group_rk = ["rthk/recA", "youtube/recB"]
    labels = stage2_global_link(pooled, group_rk)
    assert labels[0] != labels[1]


def test_stage2_single_group_returns_zero():
    pooled = _norm(np.array([[1.0, 0.0, 0.0]]))
    labels = stage2_global_link(pooled, ["rthk/recA"])
    assert list(labels) == [0]


def test_enforce_cannot_link_splits_on_set_overlap_not_just_equality():
    """_enforce_cannot_link must accept frozenset entries (the
    STAGE2_MAX_GROUPS_EXACT fallback's cross-source pass, where each entry is
    a per-source cluster carrying every recording_key its members came from)
    and split on ANY shared element, not require the sets to be equal."""
    from pipeline.nodes.speaker import _enforce_cannot_link

    labels = np.array([0, 0, 0])
    keysets = [
        frozenset({"rthk/recA", "rthk/recA2"}),  # cluster 0's members
        frozenset({"rthk/recA"}),                # overlaps entry 0 -> must split
        frozenset({"youtube/recX"}),              # no overlap -> stays with entry 0
    ]
    out = _enforce_cannot_link(labels, keysets)
    assert out[0] == out[2]
    assert out[0] != out[1]


def test_enforce_cannot_link_plain_string_entries_unchanged():
    """Backward-compat: the common single-recording-key-per-entry case (plain
    str, not a set) still works exactly as before the set-overlap generalization."""
    from pipeline.nodes.speaker import _enforce_cannot_link

    labels = np.array([0, 0])
    out = _enforce_cannot_link(labels, ["rthk/recA", "rthk/recA"])
    assert out[0] != out[1]


def test_stage2_falls_back_to_per_source_plus_cross_source_link(monkeypatch):
    """Above STAGE2_MAX_GROUPS_EXACT (measured 2026-07-25: the naive single
    O(G^2) pass OOM-killed a 251GB host at 117,902 real corpus-wide groups),
    stage2_global_link must switch to per-source linking + a cross-source
    pass over the resulting per-source cluster centroids -- and still produce
    the same qualitative result as the direct exact path: same-recording
    groups stay apart, a genuine cross-source match still merges.

    Design (traced through by hand, not just asserted): A and A2 are two
    rthk groups from DIFFERENT recordings with near-identical embeddings --
    they merge within rthk's per-source pass into one cluster. B is a THIRD
    rthk group sharing A's recording (forced apart from A/A2 by cannot-link,
    and not diluted away since only one other point sits near it). C is a
    youtube group matching A/A2's voice. Total groups = 4 > cap(3), so the
    fallback triggers; rthk's per-source subset (3) and the cross-source
    pass (3 per-source clusters: {A,A2}, {B}, {C}) both sit exactly at the
    cap, both must succeed without raising."""
    monkeypatch.setattr(speaker, "STAGE2_MAX_GROUPS_EXACT", 3)
    pooled = _norm(np.array([
        [1.0, 0.0, 0.0],   # rthk group A
        [1.0, 0.0, 0.0],   # rthk group B -- same recording as A, must stay apart
        [1.0, 0.0, 0.0],   # rthk group A2 -- different recording, same voice as A
        [0.98, 0.02, 0.0], # youtube group C -- same voice as A/A2, different source
    ]))
    group_rk = ["rthk/recA", "rthk/recA", "rthk/recA2", "youtube/recX"]
    labels = stage2_global_link(pooled, group_rk)
    assert len(labels) == 4
    assert labels[0] != labels[1]  # A vs B: same-recording cannot-link still holds
    assert labels[0] == labels[2]  # A vs A2: same voice, different recording -> merge
    assert labels[0] == labels[3]  # A vs C: cross-source match still merges
    assert labels[1] != labels[3]  # B must not get swept into A/A2/C's cluster either


# ---------------------------------------------------------------------------
# T40 (2026-07-26) -- two calibration spaces, and cannot-link scoped to 1a only
# ---------------------------------------------------------------------------

def test_calibration_v2_exposes_two_distinct_thresholds():
    """v1 used ONE constant for two different comparison spaces (segment
    pairwise vs pooled group centroid). Measured at both levels, that single
    value was simultaneously too strict for Stage 1b and too loose for Stage
    2. v2 splits it -- so the two must be genuinely different, and Stage 2
    must be the STRICTER (smaller distance) of the two."""
    assert speaker.SPEAKER_CALIBRATION_VERSION >= 2
    assert speaker.STAGE1_SPLIT_COSINE != speaker.STAGE2_MERGE_COSINE
    assert speaker.STAGE2_DISTANCE_THRESHOLD < speaker.STAGE1_DISTANCE_THRESHOLD
    assert not hasattr(speaker, "STAGE_MERGE_COSINE")
    assert not hasattr(speaker, "STAGE_DISTANCE_THRESHOLD")


def test_stage1_reports_which_groups_are_tag_derived():
    """group_tagged is what scopes the cannot-link constraint -- 1a groups
    (real diarization tag) are constrained, 1b groups (ordinary clustering)
    are not."""
    rng = np.random.default_rng(0)
    tagged = _norm(np.tile([1.0, 0.0, 0.0], (2, 1)) + rng.normal(scale=0.005, size=(2, 3)))
    untagged = _norm(np.tile([0.0, 1.0, 0.0], (2, 1)) + rng.normal(scale=0.005, size=(2, 3)))
    emb = np.vstack([tagged, untagged])
    group_id, group_rk, group_tagged = stage1_within_recording(
        emb, ["youtube/recX"] * 4, ["SPEAKER_00", "SPEAKER_00", None, None])
    assert group_tagged.dtype == bool
    assert len(group_tagged) == len(group_rk) == 2
    assert bool(group_tagged[group_id[0]]) is True    # 1a
    assert bool(group_tagged[group_id[2]]) is False   # 1b


def test_stage2_untagged_same_recording_groups_may_remerge():
    """THE T40 FIX. Two Stage-1b groups from the same recording were split by
    ordinary cosine clustering, not by diarization -- that is not evidence of
    two people, so Stage 2 must be free to put them back together. Before
    T40 the cannot-link constraint made this split permanent, which is the
    mechanism behind the residual over-split T39 Phase 2 left open."""
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [1.0, 0.0, 0.0]]))  # identical
    group_rk = ["podcast/recA", "podcast/recA"]
    labels = stage2_global_link(pooled, group_rk, np.array([False, False]))
    assert labels[0] == labels[1]


def test_stage2_tagged_same_recording_groups_still_cannot_merge():
    """The other half of the T40 fix: for 1a groups the constraint's premise
    still holds (diarization asserted two different people), so identical
    centroids must STILL be kept apart. Relaxing 1b must not relax 1a."""
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [1.0, 0.0, 0.0]]))
    group_rk = ["rthk/recA", "rthk/recA"]
    labels = stage2_global_link(pooled, group_rk, np.array([True, True]))
    assert labels[0] != labels[1]


def test_stage2_mixed_tagged_and_untagged_in_one_recording():
    """A partially-tagged recording (plan doc §4.3): the tagged group is
    constrained, the untagged one is not. The untagged group is free to join
    the tagged one -- diarization never said they were different people, it
    just never labelled the second one at all."""
    pooled = _norm(np.array([[1.0, 0.0, 0.0], [1.0, 0.0, 0.0]]))
    group_rk = ["rthk/recA", "rthk/recA"]
    labels = stage2_global_link(pooled, group_rk, np.array([True, False]))
    assert labels[0] == labels[1]


def test_enforce_cannot_link_none_entries_are_unconstrained():
    """None (an unconstrained 1b group) maps to the empty set, which never
    overlaps anything -- including another None."""
    from pipeline.nodes.speaker import _enforce_cannot_link

    out = _enforce_cannot_link(np.array([0, 0]), [None, None])
    assert out[0] == out[1]
    # ...but a real key still splits against an identical real key.
    out2 = _enforce_cannot_link(np.array([0, 0]), ["rthk/recA", "rthk/recA"])
    assert out2[0] != out2[1]


def test_stage2_fallback_rolls_up_only_constrained_keys(monkeypatch):
    """In the STAGE2_MAX_GROUPS_EXACT fallback, a per-source cluster's
    rolled-up keyset must contain only CONSTRAINED (1a) recording_keys.
    Rolling up an unconstrained 1b key would resurrect exactly the permanent
    over-split the constraint scoping was introduced to remove."""
    monkeypatch.setattr(speaker, "STAGE2_MAX_GROUPS_EXACT", 3)
    pooled = _norm(np.array([
        [1.0, 0.0, 0.0],    # podcast 1b group, recA
        [1.0, 0.0, 0.0],    # podcast 1b group, recA -- same recording, unconstrained
        [1.0, 0.0, 0.0],    # podcast 1b group, recB -- same voice
        [0.99, 0.01, 0.0],  # youtube 1b group -- same voice, different source
    ]))
    group_rk = ["podcast/recA", "podcast/recA", "podcast/recB", "youtube/recX"]
    labels = stage2_global_link(pooled, group_rk, np.zeros(4, dtype=bool))
    assert len(set(labels.tolist())) == 1


def test_exact_cannot_link_cluster_raises_over_the_cap(monkeypatch):
    monkeypatch.setattr(speaker, "STAGE2_MAX_GROUPS_EXACT", 2)
    pooled = _norm(np.eye(3))
    with pytest.raises(MemoryError):
        speaker._exact_cannot_link_cluster(pooled, ["a", "b", "c"], 0.45)


def test_stage2_average_linkage_dilution_does_not_break_cannot_link():
    """A single poisoned (same-recording) pairwise distance of 2.0 blocks a
    DIRECT merge, but average linkage recomputes cluster-to-cluster distance
    as the mean over every underlying point pair -- once enough OTHER
    low-distance points merge into one side first, that lone 2.0 entry gets
    diluted below threshold and an indirect merge goes through anyway.
    Measured on the real rthk pilot corpus (2026-07-25): 65/596 recordings
    with >=2 real speaker_tags showed exactly this. This reproduces the
    dilution synthetically (A and B share a recording and are forced to
    distance 2.0; 10 near-identical points from 10 OTHER recordings sit
    almost exactly at A's position, diluting the A-cluster's average distance
    to B down to ~0.18, well under the 0.45 threshold) and confirms
    stage2_global_link's post-process still keeps A and B apart."""
    theta = np.deg2rad(3.0)
    close = np.array([np.cos(theta), np.sin(theta)])
    pooled = _norm(np.vstack([
        [1.0, 0.0],   # A
        [1.0, 0.0],   # B -- identical direction to A, same recording as A
        np.tile(close, (10, 1)),  # 10 diluting points, each its own recording
    ]))
    group_rk = ["rthk/recA", "rthk/recA"] + [f"rthk/recC{i}" for i in range(10)]
    labels = stage2_global_link(pooled, group_rk, threshold=0.45)
    assert labels[0] != labels[1]


# ---------------------------------------------------------------------------
# run_speaker_cluster() — writes centroid_cosine into speakers (T9, 2026-07-25;
# recomputed against the FINAL Stage-2 centroid as of T39 Phase 2)
# ---------------------------------------------------------------------------

def test_run_speaker_cluster_writes_centroid_cosine(scratch_conn):
    conn = scratch_conn
    rng = np.random.default_rng(0)
    a = np.array([1.0, 0.0, 0.0]) + rng.normal(scale=0.01, size=(3, 3))
    b = np.array([0.0, 1.0, 0.0]) + rng.normal(scale=0.01, size=(3, 3))
    emb_3d = np.vstack([a, b])
    # speaker_embeddings.embedding is FLOAT[192] (ECAPA-TDNN dimension) -- pad
    # the synthetic 3-dim direction vectors into the first 3 components, zeros
    # elsewhere; cosine/clustering math is unaffected by the trailing zeros.
    emb = np.zeros((6, 192), dtype=np.float64)
    emb[:, :3] = emb_3d
    for i, vec in enumerate(emb):
        seg_id = f"s{i}"
        conn.execute(
            "INSERT INTO segments (id, audio_path, source) VALUES (?, ?, 'podcast')",
            [seg_id, f"/mnt/Drive3/canto/segments/podcast/{seg_id}.flac"],
        )
        conn.execute(
            "INSERT INTO speaker_embeddings (id, source, embedding, provenance) "
            "VALUES (?, 'podcast', ?, 'speaker_embed_node')",
            [seg_id, vec.tolist()],
        )

    result = asyncio.run(run_speaker_cluster(conn=conn, stage1_threshold=0.25, stage2_threshold=0.25))
    assert result["total_segments"] == 6

    rows = conn.execute(
        "SELECT id, centroid_cosine, speaker_id FROM speakers ORDER BY id"
    ).fetchall()
    assert len(rows) == 6
    for _id, cosine, spk_id in rows:
        assert cosine is not None
        assert -1.0 <= cosine <= 1.0
        assert spk_id.startswith("spk_")


def test_run_speaker_cluster_backfills_recording_key_and_links_across_recordings(scratch_conn):
    """Integration-level check that run_speaker_cluster's own
    RECORDING_KEY_BACKFILL_SQL safety net runs before Stage 1 (segments here
    are inserted with recording_key never explicitly set), and that two
    genuinely different recordings with near-identical embeddings correctly
    link into one final speaker via Stage 2 -- the opposite of cannot-link,
    which only blocks groups sharing one recording_key."""
    conn = scratch_conn
    vec = np.zeros(192, dtype=np.float64)
    vec[0] = 1.0
    for i, stem in enumerate(["recA_seg00001", "recB_seg00001"]):
        seg_id = f"s{i}"
        conn.execute(
            "INSERT INTO segments (id, audio_path, source) VALUES (?, ?, 'rthk')",
            [seg_id, f"/mnt/Drive2/canto/segments/rthk/{stem}.flac"],
        )
        conn.execute(
            "INSERT INTO speaker_embeddings (id, source, embedding, provenance) "
            "VALUES (?, 'rthk', ?, 'speaker_embed_node')",
            [seg_id, vec.tolist()],
        )

    asyncio.run(run_speaker_cluster(conn=conn, stage1_threshold=0.25, stage2_threshold=0.25))
    rows = conn.execute(
        "SELECT id, speaker_id FROM speakers ORDER BY id"
    ).fetchall()
    assert len(rows) == 2
    # Different recording_key (recA vs recB) -> Stage 2 is free to merge
    # identical centroids -- this is the "same presenter, different
    # recording" case, the opposite of cannot-link, and confirms the two
    # single-segment recordings did NOT get spuriously kept apart.
    assert rows[0][1] == rows[1][1]


# ---------------------------------------------------------------------------
# _check_sidecar() — legacy .embed.npy reuse check (I/O, tmp_path)
# ---------------------------------------------------------------------------

def test_check_sidecar_hit(tmp_path):
    wav = tmp_path / "seg00001.wav"
    wav.write_bytes(b"")
    sidecar = tmp_path / "seg00001.embed.npy"
    np.save(str(sidecar), np.zeros(192, dtype=np.float32))

    seg_id, source, ref = _check_sidecar(("id1", "rthk", str(wav)))
    assert seg_id == "id1"
    assert source == "rthk"
    assert ref == str(sidecar)


def test_check_sidecar_miss(tmp_path):
    wav = tmp_path / "seg00002.wav"
    wav.write_bytes(b"")

    seg_id, source, ref = _check_sidecar(("id2", "rthk", str(wav)))
    assert ref is None


# ---------------------------------------------------------------------------
# _load_npy() — embedding load helper, must not raise on a bad/missing file
# ---------------------------------------------------------------------------

def test_load_npy_success(tmp_path):
    ref = tmp_path / "emb.npy"
    arr = np.arange(10, dtype=np.float32)
    np.save(str(ref), arr)

    seg_id, out_ref, loaded = _load_npy(("id1", str(ref)))
    assert seg_id == "id1"
    assert out_ref == str(ref)
    assert np.array_equal(loaded, arr)


def test_load_npy_missing_file_returns_none(tmp_path):
    ref = tmp_path / "does_not_exist.npy"
    seg_id, out_ref, loaded = _load_npy(("id1", str(ref)))
    assert loaded is None


def test_load_npy_corrupt_file_returns_none(tmp_path):
    ref = tmp_path / "corrupt.npy"
    ref.write_bytes(b"not a valid npy file")
    seg_id, out_ref, loaded = _load_npy(("id1", str(ref)))
    assert loaded is None


# ---------------------------------------------------------------------------
# discover_stale_embed() / verify_existing repair pass — orphaned
# embedding_ref rows left behind by the filtered/ tree retirement (§7.3)
# ---------------------------------------------------------------------------

@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def test_discover_stale_embed_returns_all_rows_with_a_ref(scratch_conn):
    conn = scratch_conn
    conn.execute(
        "INSERT INTO segments (id, audio_path, source) VALUES "
        "('s1', '/mnt/Drive3/canto/segments/podcast/a.flac', 'podcast')"
    )
    conn.execute(
        "INSERT INTO speaker_embeddings (id, source, embedding_ref, provenance) VALUES "
        "('s1', 'podcast', '/mnt/Drive4/canto/filtered/podcast/a.embed.npy', 'legacy_reused')"
    )
    rows = discover_stale_embed(conn)
    assert rows == [
        ("s1", "podcast", "/mnt/Drive3/canto/segments/podcast/a.flac",
         "/mnt/Drive4/canto/filtered/podcast/a.embed.npy")
    ]


def test_discover_stale_embed_excludes_null_ref(scratch_conn):
    conn = scratch_conn
    conn.execute(
        "INSERT INTO segments (id, audio_path, source) VALUES "
        "('s1', '/mnt/Drive3/canto/segments/podcast/a.flac', 'podcast')"
    )
    conn.execute(
        "INSERT INTO speaker_embeddings (id, source, embedding_ref, provenance) VALUES "
        "('s1', 'podcast', NULL, 'read_failed')"
    )
    assert discover_stale_embed(conn) == []


def test_run_speaker_embed_verify_existing_requeues_missing_ref(scratch_conn, tmp_path, monkeypatch):
    """A row whose embedding_ref file is gone must be re-queued and picked up
    by the normal reuse pass if a fresh sidecar exists at the segment's
    CURRENT audio_path (simulating a segment that moved shard but whose
    embedding was later regenerated at the new location)."""
    conn = scratch_conn

    current_audio = tmp_path / "a.flac"
    current_audio.write_bytes(b"")
    fresh_sidecar = tmp_path / "a.embed.npy"
    np.save(str(fresh_sidecar), np.zeros(192, dtype=np.float32))

    conn.execute(
        "INSERT INTO segments (id, audio_path, source) VALUES (?, ?, 'podcast')",
        ["s1", str(current_audio)],
    )
    conn.execute(
        "INSERT INTO speaker_embeddings (id, source, embedding_ref, provenance) VALUES "
        "('s1', 'podcast', '/mnt/Drive4/canto/filtered/podcast/a.embed.npy', 'legacy_reused')"
    )

    result = asyncio.run(run_speaker_embed([], conn=conn, verify_existing=True))

    assert result["reused"] == 1
    assert result["gpu_computed"] == 0
    row = conn.execute(
        "SELECT embedding_ref, provenance FROM speaker_embeddings WHERE id = 's1'"
    ).fetchone()
    assert row == (str(fresh_sidecar), "legacy_reused")


def test_run_speaker_embed_no_verify_existing_leaves_stale_ref_untouched(scratch_conn, tmp_path):
    """Default behaviour (verify_existing=False) must not touch existing rows
    at all -- discovery is a pure anti-join, so a stale ref is left as-is."""
    conn = scratch_conn
    audio = tmp_path / "a.flac"
    audio.write_bytes(b"")
    conn.execute(
        "INSERT INTO segments (id, audio_path, source) VALUES (?, ?, 'podcast')",
        ["s1", str(audio)],
    )
    conn.execute(
        "INSERT INTO speaker_embeddings (id, source, embedding_ref, provenance) VALUES "
        "('s1', 'podcast', '/mnt/Drive4/canto/filtered/podcast/a.embed.npy', 'legacy_reused')"
    )

    result = asyncio.run(run_speaker_embed([], conn=conn, verify_existing=False))

    assert result == {"reused": 0, "gpu_computed": 0, "errors": 0}
    row = conn.execute(
        "SELECT embedding_ref FROM speaker_embeddings WHERE id = 's1'"
    ).fetchone()
    assert row == ("/mnt/Drive4/canto/filtered/podcast/a.embed.npy",)

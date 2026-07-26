"""T43 dedup.scan — cross-recording duplicate-audio detection.

The two invariants worth stating up front, because both are load-bearing and neither
is obvious from the node's name:
  - the count is over distinct RECORDINGS, never over segments (a speaker repeating
    themselves inside one episode is not duplicated audio);
  - text equality alone is not enough — the duration-spread guard is what turns
    "same text" into "same audio", and without it keep-one would delete genuine
    independent renditions of the same sentence.
"""

import asyncio

import duckdb
import pytest

from pipeline.catalog.catalog import init_schema
from pipeline.nodes.dedup import (
    DEDUP_MAX_DURATION_SPREAD,
    DEDUP_MIN_RECORDINGS,
    DupeMember,
    build_groups,
    choose_representative,
    discover,
    dupe_group_id,
    duration_spread,
    normalize_text,
    run_dedup_scan,
)


@pytest.fixture
def scratch_conn(tmp_path):
    conn = duckdb.connect(str(tmp_path / "scratch.duckdb"))
    init_schema(conn)
    yield conn
    conn.close()


def _row(seg_id, recording_key, text, duration=10.0, agreement=0.9, dnsmos=3.5, eligible=True):
    """One discover() tuple, in DEDUP_DISCOVER_SQL's column order."""
    return (seg_id, recording_key, text, duration, agreement, dnsmos, eligible)


# ---------------------------------------------------------------------------
# normalize_text / dupe_group_id
# ---------------------------------------------------------------------------

def test_normalize_text_strips_punctuation_and_whitespace():
    assert normalize_text("你好,世界! ") == normalize_text("你好世界")


def test_normalize_text_nfkc_folds_width_variants():
    """Different ASR models emit full-width and half-width forms of the same
    utterance; NFKC must collapse them or the group splits in two."""
    assert normalize_text("ＡＢＣ１２３") == normalize_text("abc123")


def test_normalize_text_lowercases():
    assert normalize_text("Hello") == normalize_text("hello")


def test_normalize_text_empty_and_none():
    assert normalize_text(None) == ""
    assert normalize_text("") == ""
    assert normalize_text("!!! ,,, ") == ""


def test_dupe_group_id_is_stable_and_content_derived():
    """A content hash, not a sequence number — the same text must yield the same id
    on every run, in every process, so filters.dupe_group_id stays auditable."""
    assert dupe_group_id("你好世界") == dupe_group_id("你好世界")
    assert dupe_group_id("你好世界") == "dabaa5fe7c47"  # pinned: sha1[:12], must not drift
    assert dupe_group_id("你好世界") != dupe_group_id("再見世界")


def test_build_groups_skips_text_that_normalizes_away():
    """Punctuation-only texts all normalize to "" — they must not all collapse into
    one giant bogus group."""
    rows = [_row("a", "rec1", "!!!"), _row("b", "rec2", "???")]
    assert build_groups(rows) == []


# ---------------------------------------------------------------------------
# Recording-count gate — cross-RECORDING, not cross-segment
# ---------------------------------------------------------------------------

def test_group_below_min_recordings_emits_nothing():
    rows = [_row("a", "rec1", "同一句說話")]
    assert build_groups(rows, min_recordings=2) == []


def test_group_exactly_at_min_recordings_emits():
    rows = [_row("a", "rec1", "同一句說話"), _row("b", "rec2", "同一句說話")]
    out = build_groups(rows, min_recordings=2)
    assert len(out) == 2
    assert {r["n_recordings"] for r in out} == {2}


def test_same_text_many_times_in_one_recording_is_not_a_duplicate():
    """THE cross-recording invariant. A host legitimately repeating a phrase five
    times within one episode is real speech, not duplicated audio — gating it would
    delete genuine data. Only distinct recording_keys count."""
    rows = [_row(f"s{i}", "rec1", "多謝收睇") for i in range(5)]
    assert build_groups(rows, min_recordings=2) == []


def test_n_segments_counts_members_n_recordings_counts_recordings():
    rows = [
        _row("a", "rec1", "重複嘅句子"),
        _row("b", "rec1", "重複嘅句子"),
        _row("c", "rec2", "重複嘅句子"),
    ]
    out = build_groups(rows, min_recordings=2)
    assert {r["n_segments"] for r in out} == {3}
    assert {r["n_recordings"] for r in out} == {2}


def test_higher_k_excludes_a_group_that_lower_k_admits():
    rows = [_row("a", "rec1", "重複嘅句子"), _row("b", "rec2", "重複嘅句子")]
    assert len(build_groups(rows, min_recordings=2)) == 2
    assert build_groups(rows, min_recordings=3) == []


# ---------------------------------------------------------------------------
# Duration-spread guard — what makes this "same audio", not merely "same text"
# ---------------------------------------------------------------------------

def test_duration_spread_arithmetic():
    assert duration_spread([10.0, 10.0]) == 0.0
    assert duration_spread([9.0, 11.0]) == pytest.approx(0.2)
    assert duration_spread([]) == 0.0
    assert duration_spread([None, None]) == 0.0


def test_group_over_spread_limit_emits_nothing_even_at_clearing_k():
    """The same-audio guard. Two independent renditions of the same sentence differ
    in duration by 20-50%; without this test the gate silently degrades back into
    same-text-only matching and starts deleting real diversity."""
    rows = [
        _row("a", "rec1", "同一句說話", duration=8.0),
        _row("b", "rec2", "同一句說話", duration=12.0),  # spread 0.4
    ]
    assert build_groups(rows, min_recordings=2) == []


def test_group_exactly_at_spread_limit_is_kept():
    """Boundary: the guard rejects on `> max`, so a group landing exactly on the
    limit must survive."""
    rows = [
        _row("a", "rec1", "同一句說話", duration=9.5),
        _row("b", "rec2", "同一句說話", duration=10.5),  # (10.5-9.5)/10.0 == 0.10
    ]
    out = build_groups(rows, min_recordings=2, max_duration_spread=0.10)
    assert len(out) == 2


def test_group_just_over_spread_limit_is_rejected():
    rows = [
        _row("a", "rec1", "同一句說話", duration=9.4),
        _row("b", "rec2", "同一句說話", duration=10.6),  # 0.12
    ]
    assert build_groups(rows, min_recordings=2, max_duration_spread=0.10) == []


def test_default_thresholds_are_the_owner_decided_values():
    """Pinned: every count in pending_task.md T43 was measured at these values."""
    assert DEDUP_MIN_RECORDINGS == 2
    assert DEDUP_MAX_DURATION_SPREAD == 0.10


# ---------------------------------------------------------------------------
# choose_representative
# ---------------------------------------------------------------------------

def _m(seg_id, *, agreement=0.9, dnsmos=3.5, eligible=True):
    return DupeMember(seg_id, "rec", 10.0, agreement, dnsmos, eligible)


def test_choose_representative_prefers_highest_agreement():
    members = [_m("a", agreement=0.7), _m("b", agreement=0.95), _m("c", agreement=0.8)]
    assert choose_representative(members).id == "b"


def test_choose_representative_tiebreaks_on_dnsmos():
    members = [_m("a", agreement=0.9, dnsmos=3.1), _m("b", agreement=0.9, dnsmos=4.2)]
    assert choose_representative(members).id == "b"


def test_choose_representative_final_tiebreak_is_lowest_id():
    members = [_m("z", agreement=0.9, dnsmos=3.5), _m("a", agreement=0.9, dnsmos=3.5)]
    assert choose_representative(members).id == "a"


def test_choose_representative_prefers_eligible_over_higher_agreement():
    """Keeping a copy that already fails another gate would exclude the WHOLE group
    from the manifest — keep-one would delete the only usable copy. Measured cost of
    omitting this rule on the live catalog: 892 groups lost their last good copy."""
    members = [_m("a", agreement=0.99, eligible=False), _m("b", agreement=0.60, eligible=True)]
    assert choose_representative(members).id == "b"


def test_choose_representative_is_order_independent():
    members = [_m("a", agreement=0.7), _m("b", agreement=0.95), _m("c", agreement=0.8)]
    first = choose_representative(members).id
    assert choose_representative(list(reversed(members))).id == first


def test_choose_representative_handles_null_metrics():
    """Legacy rows have no agreement/dnsmos — must not crash, and a row that HAS
    metrics must outrank one that doesn't."""
    members = [_m("a", agreement=None, dnsmos=None), _m("b", agreement=0.5, dnsmos=3.0)]
    assert choose_representative(members).id == "b"


def test_exactly_one_representative_per_group():
    rows = [_row(f"s{i}", f"rec{i}", "重複嘅句子", agreement=0.5 + i / 100) for i in range(6)]
    out = build_groups(rows, min_recordings=2)
    assert sum(1 for r in out if r["is_representative"]) == 1
    assert len(out) == 6


def test_two_distinct_texts_form_two_groups():
    rows = [
        _row("a", "rec1", "第一句"), _row("b", "rec2", "第一句"),
        _row("c", "rec1", "第二句"), _row("d", "rec2", "第二句"),
    ]
    out = build_groups(rows, min_recordings=2)
    assert len({r["dupe_group_id"] for r in out}) == 2
    assert sum(1 for r in out if r["is_representative"]) == 2


# ---------------------------------------------------------------------------
# discover() + run_dedup_scan() against a real (scratch) catalog
# ---------------------------------------------------------------------------

def _seed_segment(conn, seg_id, recording_key, text, *, source="rthk", duration=10.0,
                  agreement=0.9, dnsmos=3.5, filters_pass=True, fail_reason=None):
    conn.execute(
        "INSERT INTO segments (id, audio_path, source, duration_sec, recording_key) "
        "VALUES (?, ?, ?, ?, ?)",
        [seg_id, f"/mnt/Drive2/canto/segments/{seg_id}.flac", source, duration, recording_key],
    )
    conn.execute(
        "INSERT INTO asr_agreement (id, best_text, agreement) VALUES (?, ?, ?)",
        [seg_id, text, agreement],
    )
    conn.execute(
        "INSERT INTO filters (id, pass, fail_reason, dnsmos_ovrl, provenance) "
        "VALUES (?, ?, ?, ?, 'filter_decide')",
        [seg_id, filters_pass, fail_reason, dnsmos],
    )


def test_discover_skips_segments_without_text(scratch_conn):
    conn = scratch_conn
    _seed_segment(conn, "a", "rec1", "有文字")
    _seed_segment(conn, "b", "rec2", "   ")
    assert [r[0] for r in discover(conn)] == ["a"]


def test_discover_honours_sources_filter(scratch_conn):
    conn = scratch_conn
    _seed_segment(conn, "a", "rec1", "句子", source="rthk")
    _seed_segment(conn, "b", "rec2", "句子", source="youtube")
    assert [r[0] for r in discover(conn, ["youtube"])] == ["b"]


def test_discover_marks_own_prior_verdict_as_still_eligible(scratch_conn):
    """Fixed-point requirement: a segment this node already excluded must still count
    as eligible on the next scan, or representative choice oscillates between runs."""
    conn = scratch_conn
    _seed_segment(conn, "a", "rec1", "句子", filters_pass=False, fail_reason="duplicate_audio")
    _seed_segment(conn, "b", "rec2", "句子", filters_pass=False, fail_reason="low_dnsmos")
    eligible = {r[0]: r[6] for r in discover(conn)}
    assert eligible["a"] is True
    assert eligible["b"] is False


def test_run_dedup_scan_writes_labels_dupe(scratch_conn):
    conn = scratch_conn
    _seed_segment(conn, "a", "rec1", "重複嘅句子", agreement=0.95)
    _seed_segment(conn, "b", "rec2", "重複嘅句子", agreement=0.70)
    _seed_segment(conn, "solo", "rec3", "獨一無二嘅句子")

    result = asyncio.run(run_dedup_scan(conn=conn))

    assert result["groups"] == 1
    assert result["processed"] == 2
    assert result["duplicates"] == 1
    rows = dict(conn.execute(
        "SELECT id, is_representative FROM labels_dupe ORDER BY id"
    ).fetchall())
    assert rows == {"a": True, "b": False}


def test_run_dedup_scan_prunes_rows_whose_group_dissolved(scratch_conn):
    """Whole-scope recompute: a stale row left behind would keep a segment excluded
    forever on a verdict the catalog no longer supports."""
    conn = scratch_conn
    conn.execute(
        "INSERT INTO labels_dupe (id, dupe_group_id, n_recordings, n_segments, "
        "is_representative, method, provenance) "
        "VALUES ('a', 'deadbeef', 2, 2, FALSE, 'exact_normalized_text', 'dedup_scan')"
    )
    _seed_segment(conn, "a", "rec1", "而家唔再重複嘅句子")

    result = asyncio.run(run_dedup_scan(conn=conn))

    assert result["pruned"] == 1
    assert conn.execute("SELECT COUNT(*) FROM labels_dupe").fetchone()[0] == 0


def test_run_dedup_scan_with_limit_does_not_prune(scratch_conn):
    """--limit truncates the candidate set mid-group, so its verdicts are partial —
    a smoke test must never delete rows a full scan produced."""
    conn = scratch_conn
    conn.execute(
        "INSERT INTO labels_dupe (id, dupe_group_id, n_recordings, n_segments, "
        "is_representative, method, provenance) "
        "VALUES ('a', 'deadbeef', 2, 2, FALSE, 'exact_normalized_text', 'dedup_scan')"
    )
    _seed_segment(conn, "a", "rec1", "而家唔再重複嘅句子")

    result = asyncio.run(run_dedup_scan(conn=conn, limit=1))

    assert result["pruned"] == 0
    assert conn.execute("SELECT COUNT(*) FROM labels_dupe").fetchone()[0] == 1


def test_run_dedup_scan_is_idempotent(scratch_conn):
    conn = scratch_conn
    _seed_segment(conn, "a", "rec1", "重複嘅句子", agreement=0.95)
    _seed_segment(conn, "b", "rec2", "重複嘅句子", agreement=0.70)

    first = asyncio.run(run_dedup_scan(conn=conn))
    before = conn.execute("SELECT id, dupe_group_id, is_representative FROM labels_dupe ORDER BY id").fetchall()
    second = asyncio.run(run_dedup_scan(conn=conn))
    after = conn.execute("SELECT id, dupe_group_id, is_representative FROM labels_dupe ORDER BY id").fetchall()

    assert before == after
    assert first["groups"] == second["groups"]
    assert second["pruned"] == 0

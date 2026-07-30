"""Catalog gate tests — verify the DuckDB catalog's growing tables only ever grow
(never shrink/duplicate) and that their cross-table invariants hold. Run: pytest tests/test_catalog.py -v

Originally (P0) these compared several tables against a frozen exact-count
EXPECTED dict, on the assumption they were written once by the legacy jsonl
import and never touched again. That assumption broke as the corpus grew
past the original 455,299-row P0 import via orphan recovery (recover.orphans),
backlog processing, and — as of 2026-07-09 — the Phase A repair chain
(speaker.embed --verify-existing repair of 454,775 embedding_ref rows orphaned
by the §7.3 filtered/ tree retirement, followed by a full speaker.cluster
recompute, a tier.assign resume, and a fresh manifest.export). asr_agreement /
filters / g2p / tiers are now live-growing tables just like segments /
raw_files / labels_music / labels_lang / labels_overlap — see the
*_monotonic_growth tests below for all of them.
"""

import os

import pytest

from pipeline.catalog.catalog import connect_ro
from pipeline.config import CATALOG_PATH

# P0 import baseline for segments, before P3 S4's segment.vad_cut node started
# appending newly pipeline-cut segments (raw_id IS NOT NULL) — a floor, not an
# exact count.
SEGMENTS_P0_BASELINE = 455299

# Baseline for raw_files as of the 2026-07-04 downloaded.jsonl backfill — a
# floor, not an exact count. Was 6,272 before the backfill recovered ~4,648
# previously-unlogged files; future 02_download.py runs / further backfills
# should only ever grow this, never shrink it.
RAW_FILES_BASELINE = 10910

# P0 import baseline for labels_music, before P1's orchestrator started
# appending new rows — a floor, not an exact count.
LABELS_MUSIC_P0_BASELINE = 105668

# P0 import baseline for labels_lang / labels_overlap, before P2's label.suite
# node started filling the ~24-row legacy-import gap in each — a floor, not an
# exact count. Full corpus size (455299) is the ceiling both approach.
LABELS_LANG_OVERLAP_P0_BASELINE = 455275

# 2026-07-09 baseline: current row counts for the tables that are 1:1 with
# segments (asr_agreement/filters/tiers all become eligible once >= 2 ASR
# models have landed for a segment — see asr.agreement's docstring). Floors,
# not exact counts — new raw ingestion grows `segments` first, and these
# tables catch up a batch behind it, so `<= segments` is the ceiling to check
# instead of an exact match.
ONE_TO_ONE_TABLE_BASELINES = {
    "asr_agreement": 618695,
    "filters": 618695,
    "tiers": 618695,
}

# 2026-07-09 baseline for g2p: runs only on human-verified/agreement-passing
# text (a subset of asr_agreement, not all of segments) — a floor, not an
# exact count.
G2P_BASELINE = 484832


@pytest.fixture(scope="module")
def catalog_conn():
    if not os.path.exists(CATALOG_PATH):
        pytest.skip("catalog not built — run: python -m pipeline.cli catalog build")
    conn = connect_ro()
    yield conn
    conn.close()


def test_one_to_one_tables_monotonic_growth(catalog_conn):
    total_segments = catalog_conn.execute("SELECT COUNT(*) FROM segments").fetchone()[0]
    for table, baseline in ONE_TO_ONE_TABLE_BASELINES.items():
        total = catalog_conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        assert total >= baseline, (
            f"{table} has {total} rows, below the 2026-07-09 baseline of "
            f"{baseline} — rows should only ever be added, never lost"
        )
        assert total <= total_segments, (
            f"{table} has {total} rows, more than segments ({total_segments})"
        )
        dupes = catalog_conn.execute(
            f"SELECT id, COUNT(*) FROM {table} GROUP BY id HAVING COUNT(*) != 1"
        ).fetchall()
        assert not dupes, f"duplicate ids in {table}: {dupes[:5]}"


def test_g2p_monotonic_growth(catalog_conn):
    total = catalog_conn.execute("SELECT COUNT(*) FROM g2p").fetchone()[0]
    assert total >= G2P_BASELINE, (
        f"g2p has {total} rows, below the 2026-07-09 baseline of "
        f"{G2P_BASELINE} — rows should only ever be added, never lost"
    )
    orphans = catalog_conn.execute(
        "SELECT COUNT(*) FROM g2p g LEFT JOIN asr_agreement a ON a.id = g.id WHERE a.id IS NULL"
    ).fetchone()[0]
    assert orphans == 0, f"{orphans} g2p row(s) have no matching asr_agreement row"
    dupes = catalog_conn.execute(
        "SELECT id, COUNT(*) FROM g2p GROUP BY id HAVING COUNT(*) != 1"
    ).fetchall()
    assert not dupes, f"duplicate ids in g2p: {dupes[:5]}"


def test_segments_monotonic_growth(catalog_conn):
    total = catalog_conn.execute("SELECT COUNT(*) FROM segments").fetchone()[0]
    assert total >= SEGMENTS_P0_BASELINE, (
        f"segments has {total} rows, below the P0 import baseline of "
        f"{SEGMENTS_P0_BASELINE} — rows should only ever be added, never lost"
    )
    dupes = catalog_conn.execute(
        "SELECT id, COUNT(*) FROM segments GROUP BY id HAVING COUNT(*) != 1"
    ).fetchall()
    assert not dupes, f"duplicate ids in segments: {dupes[:5]}"


def test_raw_files_monotonic_growth(catalog_conn):
    total = catalog_conn.execute("SELECT COUNT(*) FROM raw_files").fetchone()[0]
    assert total >= RAW_FILES_BASELINE, (
        f"raw_files has {total} rows, below the 2026-07-04 backfill baseline of "
        f"{RAW_FILES_BASELINE} — rows should only ever be added, never lost"
    )
    dupes = catalog_conn.execute(
        "SELECT raw_id, COUNT(*) FROM raw_files GROUP BY raw_id HAVING COUNT(*) != 1"
    ).fetchall()
    assert not dupes, f"duplicate raw_ids in raw_files: {dupes[:5]}"


def test_segments_primary_key_unique(catalog_conn):
    total = catalog_conn.execute("SELECT COUNT(*) FROM segments").fetchone()[0]
    distinct = catalog_conn.execute("SELECT COUNT(DISTINCT id) FROM segments").fetchone()[0]
    assert total == distinct, (
        f"segments.id is not unique: total rows={total}, distinct ids={distinct}"
    )


def test_path_exists_sample(catalog_conn):
    rows = catalog_conn.execute(
        "SELECT audio_path FROM segments USING SAMPLE 500 ROWS"
    ).fetchall()
    missing = [row[0] for row in rows if not os.path.exists(row[0])]
    if missing:
        preview = missing[:5]
        pytest.fail(
            f"{len(missing)} sampled audio_path(s) do not exist on disk. "
            f"First up to 5 missing:\n" + "\n".join(f"  {p}" for p in preview)
        )


def test_no_stale_drive1_paths(catalog_conn):
    count = catalog_conn.execute(
        "SELECT COUNT(*) FROM segments WHERE audio_path LIKE ?", ["/mnt/Drive1/%"]
    ).fetchone()[0]
    assert count == 0, (
        f"Found {count} segment(s) with stale /mnt/Drive1/ paths in segments.audio_path"
    )


def test_discovery_sql_matches_arithmetic(catalog_conn):
    total_segments = catalog_conn.execute("SELECT COUNT(*) FROM segments").fetchone()[0]
    total_music = catalog_conn.execute("SELECT COUNT(*) FROM labels_music").fetchone()[0]
    anti_join_count = catalog_conn.execute(
        "SELECT COUNT(*) FROM segments s LEFT JOIN labels_music m ON s.id = m.id WHERE m.id IS NULL"
    ).fetchone()[0]
    expected_anti_join = total_segments - total_music
    assert anti_join_count == expected_anti_join, (
        f"Anti-join result ({anti_join_count}) != total_segments - total_music "
        f"({total_segments} - {total_music} = {expected_anti_join})"
    )


def test_labels_music_monotonic_growth(catalog_conn):
    total = catalog_conn.execute("SELECT COUNT(*) FROM labels_music").fetchone()[0]
    assert total >= LABELS_MUSIC_P0_BASELINE, (
        f"labels_music has {total} rows, below the P0 import baseline of "
        f"{LABELS_MUSIC_P0_BASELINE} — rows should only ever be added, never lost"
    )
    dupes = catalog_conn.execute(
        "SELECT id, COUNT(*) FROM labels_music GROUP BY id HAVING COUNT(*) != 1"
    ).fetchall()
    assert not dupes, f"duplicate ids in labels_music: {dupes[:5]}"


def test_labels_music_provenance_breakdown(catalog_conn):
    """s0/s1/tag_calib are the frozen P0 import — never written to again.
    p1_pilot/p2_suite/read_failed are orchestrator output and only ever grow
    (p1_pilot from label.music, p2_suite from label.suite's decode-once fan-out).
    """
    rows = catalog_conn.execute(
        "SELECT provenance, COUNT(*) FROM labels_music GROUP BY provenance"
    ).fetchall()
    actual = {row[0]: row[1] for row in rows}
    frozen = {"s0": 52795, "s1": 52404, "tag_calib": 469}
    for provenance, expected_count in frozen.items():
        assert actual.get(provenance) == expected_count, (
            f"frozen P0 provenance {provenance!r} changed: "
            f"expected {expected_count}, got {actual.get(provenance)}"
        )
    live_provenances = set(actual) - set(frozen)
    allowed_live = {"p1_pilot", "p2_suite", "read_failed"}
    assert live_provenances <= allowed_live, (
        f"unexpected provenance value(s) in labels_music: "
        f"{live_provenances - allowed_live}"
    )


def test_labels_lang_overlap_monotonic_growth(catalog_conn):
    """P0 imported 455275/455299 rows for both tables (24-segment gap — an
    isolated batch of zero-byte podcast files, see docs/REARCHITECTURE_
    IMPLEMENTATION_PLAN.md). P2's label.suite node fills this gap opportunistically
    alongside its music pass; rows should only ever be added, never lost, and
    never exceed the full corpus size.
    """
    total_segments = catalog_conn.execute("SELECT COUNT(*) FROM segments").fetchone()[0]
    for table in ("labels_lang", "labels_overlap"):
        total = catalog_conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
        assert total >= LABELS_LANG_OVERLAP_P0_BASELINE, (
            f"{table} has {total} rows, below the P0 import baseline of "
            f"{LABELS_LANG_OVERLAP_P0_BASELINE} — rows should only ever be added, never lost"
        )
        assert total <= total_segments, (
            f"{table} has {total} rows, more than segments ({total_segments})"
        )
        dupes = catalog_conn.execute(
            f"SELECT id, COUNT(*) FROM {table} GROUP BY id HAVING COUNT(*) != 1"
        ).fetchall()
        assert not dupes, f"duplicate ids in {table}: {dupes[:5]}"


def test_asr_results_at_least_two_architectures_per_segment(catalog_conn):
    """Originally exactly 2 rows/id (canto_ft + whisper_v3 at P0 import time).
    Since then two more independent ASR backends (qwen3_asr, sense_voice) went
    live, and canto_ft's `model` string has changed across sessions/machines
    (an absolute ct2_models path baked into the string) — so raw row count per
    id is no longer a fixed number (currently 4 or 5 in the live catalog). What
    must still hold is asr.agreement's own eligibility rule ("an id becomes
    eligible once >= 2 models have landed") — check the path-normalized
    distinct-architecture count per id, not the raw row count.
    """
    offenders = catalog_conn.execute(
        """
        SELECT id, COUNT(DISTINCT
            CASE WHEN model LIKE '%whisper-large-v2-cantonese%' THEN 'canto_ft' ELSE model END
        ) AS n_arch
        FROM asr_results GROUP BY id HAVING n_arch < 2
        """
    ).fetchall()
    if offenders:
        preview = offenders[:5]
        preview_str = "\n".join(
            f"  id={row[0]!r}, n_arch={row[1]}" for row in preview
        )
        pytest.fail(
            f"{len(offenders)} segment id(s) in asr_results have fewer than 2 "
            f"distinct ASR architectures. First up to 5 offenders:\n{preview_str}"
        )


def test_tiers_valid_values(catalog_conn):
    """tiers row count is covered by test_one_to_one_tables_monotonic_growth
    above (it grows with the corpus, no longer a fixed count as of the
    2026-07-09 tier.assign resume that took it from 245,500 to all 618,695
    segments) -- this test just checks every row's tier value is one of the
    five valid verification-confidence tiers (gold/auto_gold/silver/bronze/
    excluded; 'gold' now has a small and growing row count since
    pipeline/nodes/calibrate.py + calibrate_server.py went live 2026-07-10 -- see
    test_manifest_build_matches_expected_corpus_totals below for the current
    count and why it drifts). 'auto_gold' added 2026-07-10 (DECISIONS.md) --
    a statistical-confidence tier, populated by the whisper_v3-retirement
    backfill. 'bronze' added + thresholds raised 2026-07-11 (DECISIONS.md) --
    a lower-confidence statistical tier below silver, populated by the
    threshold-v3 backfill (see pipeline/nodes/tier.py)."""
    bad_tiers = catalog_conn.execute(
        "SELECT DISTINCT tier FROM tiers WHERE tier NOT IN ('gold', 'auto_gold', 'silver', 'bronze', 'excluded')"
    ).fetchall()
    assert not bad_tiers, f"unexpected tier value(s): {bad_tiers}"


def test_manifest_build_matches_expected_corpus_totals(catalog_conn):
    """P4 gate: manifest.build()'s catalog join must reproduce roughly the totals the
    current on-disk metadata/manifest.jsonl was built with. Baseline set 2026-07-11
    after the tier-threshold-v3 backfill (DECISIONS.md 2026-07-11 entry: auto_gold
    0.90->0.95, silver 0.65->0.85, new bronze tier at 0.70, manifest floor raised
    0.65->0.70): 458,843 entries / 8,817 speakers / gold=43 / auto_gold=72,014 /
    silver=235,646 / bronze=151,140. This is a SMALLER, more conservative pool than the
    prior 471,299-entry baseline (raising the floor from 0.65 to 0.70 drops ~12,456
    segments to 'excluded' outright) -- a real, intentional tightening, not a regression.

    This test was ORIGINALLY exact-equality and was observed to be flaky within a
    single session: a live `pipe calibrate serve` human-review process running in the
    background flips `text_verified` + promotes `tier='gold'` for reviewed segments
    (see record_decision()'s docstring), which drifts gold upward and depletes
    auto_gold/silver/bronze correspondingly. Observed today (2026-07-11): gold drifted
    43->49 (and separately 43->58 later in the same session) and `count` drifted
    458843->458844 -- purely from that live process, not a regression. The assertions
    below are tolerant of that expected drift while still catching a genuine
    regression (e.g. the eligibility join silently dropping thousands of rows, or
    tier.assign's thresholds being accidentally changed again without a DECISIONS.md
    entry):
      - count / n_speakers: floor at the baseline (never shrink) plus a generous
        ceiling (baseline + 5,000 / + 500 respectively) that tolerates ordinary
        background ingestion completing eligibility for a batch of new segments
        within a session, while still catching a several-thousand-row anomaly from a
        broken join.
      - gold: floor only (>= 43) -- it is EXPECTED to trend upward indefinitely as
        more calibrate_server review sessions land; there is no meaningful ceiling.
      - auto_gold / silver / bronze: these get DEPLETED (not grown) as segments are
        promoted out of them into gold, so exact equality is wrong in that direction
        too. Use a +/-1,000-row tolerance window around the baseline -- small enough
        to still fail loudly if tier.assign re-runs with wrong thresholds (which
        moves tens of thousands of rows across a corpus this size), generous enough
        to absorb ordinary calibrate-session depletion and new-segment tier
        assignment happening concurrently.
    Update this baseline only after an intentional, verified manifest.export re-run."""
    from pipeline.nodes.manifest import run_manifest_build

    # Baseline jumped 2026-07-24 (T33+T34+T35): three comparison-normalization bugs
    # in asr.py's char_agreement() were fixed and corpus-wide recomputed this session
    # -- T33 (Simplified-vs-Traditional mismatch between the two active ASR models'
    # candidate text deflating agreement; 830,261 asr_results rows reconverted via
    # OpenCC s2hk, 430,354 tier shifts), T34 (English-case mismatch -- sense_voice
    # lowercases English spans, qwen3_asr properly-cases them -- fixed by adding
    # NFKC-normalize + lowercase to _normalize_for_agreement; 43,029 more tier shifts),
    # and T35 (English/code-switch whitespace mismatch -- sense_voice pads a space
    # around English spans that qwen3_asr never inserts -- fixed by also stripping all
    # whitespace in _normalize_for_agreement; 51,148 more tier shifts). All three were
    # overwhelmingly upgrades (segments wrongly excluded/downgraded purely by a
    # cross-model text-encoding mismatch, not an actual content disagreement), so the
    # manifest-eligible pool grew substantially: 594,010 -> 741,824 -> 746,474 entries,
    # 1,328.6h -> 1,680.2h -> 1,689.0h. See DECISIONS.md 2026-07-24 and pending_task.md
    # T33/T34/T35. Re-verified via a fresh `manifest.export` run per this docstring's
    # own update policy above.
    # BASELINE_SPEAKERS jumped 2026-07-25 (T9 follow-up / speaker_id source switch,
    # docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md): manifest.build's speaker_id now comes from
    # the corpus-wide `speakers` cluster table (100% segment coverage since T9's full
    # speaker.cluster recompute) instead of the legacy `segments.speaker_id` P0-import
    # column (only 455,299/1,241,586 segments had a value; the rest fell back to
    # `{source}_unk`, one giant non-speaker bucket per source that undercounted true
    # speaker diversity). count/hours/tier distribution are unaffected -- this is a
    # pure speaker_id-source change, re-verified via a fresh manifest.build run per this
    # docstring's own update policy above (8718 -> 11419).
    # BASELINE_SPEAKERS DROPPED 2026-07-25 (T39 Phase 2, docs/SPEAKER_RECLUSTER_PLAN.md):
    # cluster_embeddings()'s old single-stage per-source flat clustering (threshold too
    # tight to merge genuine same-speaker pairs, PLUS a >12,000-embedding sample-then-
    # assign fallback with no distance threshold for the argmax-assigned remainder) was
    # measured 6.9x over-split on 29 diarization-proven single-speaker files. Replaced
    # with two-stage clustering (within-recording group -> global cross-source link,
    # cannot-link on recording_key, corpus-wide STAGE2_MAX_GROUPS_EXACT=90,000 fallback
    # triggered at the real 117,902-group scale). Corpus-wide re-cluster, re-verified via
    # a fresh manifest.export run per this docstring's own update policy: over-split on
    # the (now 38, corpus grew since the original 29) known single-speaker files dropped
    # 205->71 segments' worth of distinct speaker_id (5.39x -> 1.87x -- a large
    # improvement, though short of the plan doc's stated <=1.2x target; see DECISIONS.md
    # 2026-07-25 T39 entry for the full residual-over-split discussion). count/hours/tier
    # distribution unaffected -- pure speaker_id re-clustering (11419 -> 5458).
    #
    # BASELINE_SPEAKERS ROSE AGAIN 2026-07-26 (T40, DECISIONS.md 2026-07-26): 5458 -> 6477.
    # T39's single frozen constant (0.55) had been measured on SEGMENT-to-segment cosine but
    # was applied to Stage 2, which compares POOLED GROUP CENTROIDS -- a different curve. In
    # that space 0.55 delivered FAR 8.57%, not the ~1% the plan doc's own purity-biased
    # design intent called for, so Stage 2 was silently merge-biased and chained together
    # speakers that were never the same person (measured: 68 speaker_ids each hid an entire
    # sub-program scoring below the same-speaker bar). Calibration v2 splits the constant in
    # two (stage1_split_cosine=0.459 for the segment space, stage2_merge_cosine=0.688 for the
    # group space) and scopes cannot-link to path-1a groups only. A STRICTER Stage 2 yields
    # MORE speakers from FEWER Stage-1 groups -- that inversion is the fix working, not a
    # regression. Re-verified via a fresh manifest.export per this docstring's own update
    # policy. count/hours/tier distribution again unaffected -- pure speaker_id re-clustering.
    #
    # ALL BASELINES DROPPED 2026-07-26 (T43, DECISIONS.md 2026-07-26) -- the first
    # intentional REDUCTION in this docstring's history, and the reason the
    # "rows should only ever be added" framing above does not apply to the manifest
    # numbers. The new dedup.scan node found 69,290 groups of segments whose
    # normalized ASR text repeats across >=2 DISTINCT recordings AND whose durations
    # agree to within 10% -- i.e. literally the same audio re-broadcast (median
    # duration spread in the 2-recording band: 0.003), not two renditions of one
    # sentence. filter.decide now keeps the single best copy of each group and
    # excludes the other 47,529 as fail_reason = 'duplicate_audio'. Entries
    # 746,474 -> 699,164 (-47,310; the 219-row difference from 47,529 is duplicates
    # that were already manifest-ineligible on the g2p/tier gates). Hours
    # 1,689.0 -> 1,586.7. Speakers 6,477 -> 6,458 (-19 that existed only through
    # duplicate copies). Nothing was deleted from disk: filters.dupe_group_id records
    # which group drove each exclusion, so raising DEDUP_MIN_RECORDINGS and
    # re-exporting restores them without re-scanning.
    # BASELINE_SPEAKERS ROSE AGAIN 2026-07-29 (Speaker ID v2 Phase A6+C,
    # DECISIONS.md 2026-07-29): A6's corpus-wide re-cluster (T42 fix -- Stage
    # 1b was fragmenting untagged recordings because diarization had simply
    # never run on them) moved the total speaker.cluster count 21,930 ->
    # 21,943 (essentially flat) but changed WHICH segments cluster together,
    # nudging manifest-eligible speakers 6458 -> 6937. Phase C then raised
    # STAGE2_MERGE_COSINE 0.688 -> 0.80 (owner-chosen conservative prior --
    # a same-day min-segment-gate companion mechanism was tried, found to
    # have no usable operating point on this corpus's mostly-low-airtime
    # speaker population, and reverted; only the threshold change survived),
    # moving total speakers 21,943 -> 31,494 (+43.5%) and manifest-eligible
    # 6937 -> 10504. count/hours/tier distribution again unaffected -- pure
    # speaker_id re-clustering. Re-verified via a fresh manifest.export.
    # 2026-07-30 (DECISIONS.md same date, "T45 ... quarantined" / "T41 closed"): T41's
    # over-merge tail turned out, on ground-truth listening, to be entirely genuine prolific
    # hosts once correctly scoped to manifest-eligible segments -- no data change. T45's
    # audit of the centroid_cosine<0.20 tail found 84 segments that were genuine
    # contamination (a shared disclaimer-bumper clip misattributed across podcast shows,
    # plus 2 ASR-hallucinated-language segments) and excluded them
    # (tiers.tier='excluded'). count 699164 -> 699080 (-84, one of which had been
    # gold-tier); n_speakers unaffected (no re-clustering).
    BASELINE_COUNT = 699080
    BASELINE_SPEAKERS = 10504
    BASELINE_GOLD = 182
    BASELINE_AUTO_GOLD = 336603
    BASELINE_SILVER = 246134
    BASELINE_BRONZE = 116161
    TIER_DEPLETION_TOLERANCE = 1000

    result = run_manifest_build()

    assert BASELINE_COUNT <= result["count"] <= BASELINE_COUNT + 5000, (
        f"manifest count {result['count']} outside expected range "
        f"[{BASELINE_COUNT}, {BASELINE_COUNT + 5000}]"
    )
    assert BASELINE_SPEAKERS <= result["n_speakers"] <= BASELINE_SPEAKERS + 500, (
        f"n_speakers {result['n_speakers']} outside expected range "
        f"[{BASELINE_SPEAKERS}, {BASELINE_SPEAKERS + 500}]"
    )
    assert result["tier_counts"].get("gold", 0) >= BASELINE_GOLD, (
        f"gold tier count {result['tier_counts'].get('gold', 0)} below floor {BASELINE_GOLD}"
    )
    for tier, baseline in (
        ("auto_gold", BASELINE_AUTO_GOLD),
        ("silver", BASELINE_SILVER),
        ("bronze", BASELINE_BRONZE),
    ):
        actual = result["tier_counts"].get(tier)
        assert abs(actual - baseline) <= TIER_DEPLETION_TOLERANCE, (
            f"{tier} tier count {actual} drifted more than "
            f"{TIER_DEPLETION_TOLERANCE} from baseline {baseline}"
        )

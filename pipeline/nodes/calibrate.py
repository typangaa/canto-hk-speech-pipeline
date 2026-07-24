"""
pipeline/nodes/calibrate.py
calibrate.sample DAG node -- selects a random sample of filter-passing,
not-yet-reviewed segments and queues them into `calibration_review` for
human review via pipeline/tools/calibrate_server.py's local web UI.

Why sample-based, not full-corpus (owner decision, 2026-07-10)
----------------------------------------------------------------
text_verified/gold is structurally dead in the current DAG: asr.transcribe
always writes text_verified=False (pipeline/nodes/asr.py) and no live node
ever flips it -- the only path that once did was the legacy
scripts/05_calibrate.py, which read/wrote data/segments/*.transcript.json
sidecars that no longer exist under the catalog-driven architecture.
Exhaustively re-verifying all ~369,700 manifest-eligible segments (~820h) by
hand is not a realistic ask of one owner. A random sample instead (a)
produces a real, defensible measurement of the silver tier's actual text
quality, and (b) produces a genuine (if partial) pool of gold-tier segments.
Checked 2026-07-10: auto-promoting via a high cross-model-agreement threshold
instead of human review is NOT viable -- only 26 filter-passing segments
clear agreement >= 0.95 corpus-wide (median agreement is 0.71), nowhere near
enough to matter.

CORRECTION (same day, later): that check included whisper_v3 (Systran/faster-
whisper-large-v3+zh) in the 4-way agreement score. The owner separately flagged
whisper_v3 as measurably inaccurate and asked for it to be retired from the
pipeline (see ASR_MODELS["whisper_v3"] in pipeline/nodes/asr.py and
DECISIONS.md). Re-measured with whisper_v3 excluded (3-way: canto_ft/qwen3_asr/
sense_voice), agreement >= 0.90 clears **41.1%** of the corpus (~446h), not
~0% -- the earlier "not viable" conclusion was an artifact of whisper_v3
dragging down the whole distribution, not a property of the corpus. Full
numbers: docs/FINDINGS_ASR_AGREEMENT_THRESHOLDS.md. This is why tiers.tier
gained a 4th value, 'auto_gold' (pipeline/nodes/tier.py), for segments clearing
that bar WITHOUT human review -- a statistical-confidence tier, sample-QA'd via
this node's tier/min_agreement-scoped sampling below, not exhaustively
reviewed. Random sampling (this node's original purpose) remains how auto_gold
itself gets spot-checked, and remains the only path for segments below the
auto_gold bar to reach true human-verified 'gold'.

REVISION (2026-07-11, owner decision): thresholds tightened and a 5th tier,
'bronze', added -- auto_gold raised 0.90->0.95, silver raised 0.65->0.85, and
the manifest-eligibility floor raised 0.65->0.70 (bronze = agreement>=0.70,
below that is 'excluded'). See DECISIONS.md 2026-07-11. QA sample rate is now
risk-scaled per tier (QA_SAMPLE_RATE_BY_TIER below) rather than a flat 2-5%:
bronze is the noisiest manifest-eligible tier and gets the highest sample rate,
auto_gold the lowest (highest a-priori confidence).

This node only SELECTS the sample and reserves it (writes 'pending' rows) --
it never touches audio or text itself. The actual review happens
interactively in the browser tool; see calibrate_server.py / record_decision
below for how 'pending' rows become 'verified'/'skipped'/'rejected' and how
a 'verified' decision propagates into asr_agreement.text_verified and
tiers.tier='gold'.

Pause QC (P4, added 2026-07-22, docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md): a second,
separate review flow lives in this module too -- pause_preview()/get_pause_qc_item()/
pause_qc_next()/record_pause_qc()/pause_qc_report() -- for human-listen QC of the
pause-token plan pause_plan.py (P2) computes. See that block's own comment (below
run_calibrate_progress) for why it's not folded into the calibration_review flow
above.
"""

import json
import logging
import threading
import time
from pathlib import Path

log = logging.getLogger(__name__)

# Offline-review support (added 2026-07-13, see DECISIONS.md): DuckDB's writer
# lock is held for a long batch node's ENTIRE runtime (hours for something like
# asr.transcribe), which blocks even connect_ro() -- the per-request short-lived
# connections calibrate_server.py already uses (2026-07-10 redesign) only help
# with brief overlaps, not a multi-hour hold. Two pieces close that gap:
#   1. run_calibrate_export_snapshot() -- dump the pending review queue (audio
#      paths + ASR candidates, everything the browser UI needs) to a JSON file
#      while the catalog is free, so calibrate_server can fall back to reading
#      it when the live DB is unreachable.
#   2. append_pending_decision() / run_calibrate_flush_pending() -- every
#      review decision is appended to a local JSONL buffer instead of calling
#      record_decision() inline from the HTTP handler (removes the write path's
#      dependency on DB availability entirely); run_calibrate_flush_pending()
#      replays the buffer into record_decision() once the writer is free again
#      (idempotent -- record_decision is a plain UPDATE, safe to replay).
from pipeline.config import REPO_ROOT

SNAPSHOT_PATH = REPO_ROOT / "metadata" / "calibration_offline_queue.json"
PENDING_DECISIONS_PATH = REPO_ROOT / "metadata" / "calibration_pending_decisions.jsonl"

_pending_write_lock = threading.Lock()

# Risk-scaled QA sample rate per tier (owner decision, 2026-07-11; auto_gold gate rebuilt
# 2026-07-15, see pipeline/nodes/tier.py's module docstring): the noisier the tier's
# a-priori confidence, the higher the fraction of it that gets human review. auto_gold clears
# the strictest statistical bar (agreement>=0.92 AND dnsmos>=3.5) so it needs the
# least checking; bronze is the lowest manifest-eligible bar (agreement>=0.70) so it needs the
# most. 'gold' (already human-verified) and 'excluded' (never enters the manifest) are not QA'd.
QA_SAMPLE_RATE_BY_TIER = {
    "auto_gold": 0.015,  # ~1-2%
    "silver": 0.04,      # ~3-5%
    "bronze": 0.10,      # ~8-12%
}

# Code-switch QA oversampling multiplier (owner decision, 2026-07-15, T18 /
# pending_task.md): T16's distribution analysis found code-switched segments
# (filters.english_ratio > 0) clear ASR-agreement thresholds far less often than
# pure-Cantonese ones (e.g. 18.8% vs 48.5% at agreement>=0.90) -- the two active ASR
# backends (qwen3_asr AR / sense_voice CTC) diverge systematically on English-token
# transliteration/spelling, not necessarily on audio/text quality. That means a given
# agreement score is a WEAKER trust signal for a code-switch segment than the same score
# on a pure-Cantonese segment, so a dedicated code-switch QA sample (recommended_sample_n
# / discover with code_switch='only') uses this multiplier on top of the tier's normal
# base rate rather than relying on the population-wide rate to naturally cover enough
# code-switch examples.
CODE_SWITCH_QA_MULTIPLIER = 10.0

# Fixed flag_reason used by calibrate_server.py's one-click "Mandarin" button
# (added 2026-07-15): a segment surfaced for text QA but that is actually
# Mandarin (or otherwise non-HK-Cantonese) content, not a text-quality issue.
# Submitted as decision='rejected' (see record_decision below -- 'rejected'
# now excludes the segment from the manifest) with this reason string, so it
# shows up distinctly in summary_stats()'s top_flag_reasons leaderboard
# instead of being buried among free-text rejection notes.
MANDARIN_FLAG_REASON = "mandarin"

# Fixed flag_reasons for the two T9 speaker-purity buttons (added 2026-07-17,
# pending_task.md T9 -- owner decision: two separate buttons, not one, because
# these are two DIFFERENT failure modes that need different consequences:
#
#   NOT_SINGLE_SPEAKER_FLAG_REASON -- the audio itself contains more than one
#   speaker (a genuine violation of CLAUDE.md Hard Constraint #5 -- "single
#   speaker segments 100%"). Submitted as decision='rejected' (excludes from
#   the manifest), same mechanism as the Mandarin button above.
#
#   WRONG_SPEAKER_ID_FLAG_REASON -- the audio IS single-speaker, but
#   speaker.cluster assigned it the wrong speaker_id (a harmless metadata
#   mislabel -- the clip is still fine for TTS training, just filed under the
#   wrong speaker). **Not its own decision** (changed 2026-07-23, owner
#   feedback: a wrong speaker_id must not force skip/reject on an otherwise-
#   good segment) -- the calibrate_server.py UI exposes this as a checkbox
#   that rides along with whichever decision the reviewer actually submits
#   (commonly 'verified': text_verified=True + tier='gold', same as any other
#   verify, with flag_reason='wrong_speaker_id' noted alongside for triage).
#
# Both are the ground-truth signal T9's speaker-centroid cosine pruning
# threshold will eventually be calibrated against, and land in
# summary_stats()'s top_flag_reasons leaderboard regardless of which decision
# they're attached to (widened 2026-07-23 -- see that function).
NOT_SINGLE_SPEAKER_FLAG_REASON = "not_single_speaker"
WRONG_SPEAKER_ID_FLAG_REASON = "wrong_speaker_id"

# Minimum duration for a candidate speaker-reference clip (2026-07-23, T9 UI gap):
# a sub-3s clip usually isn't enough audio to judge a voice by ear, so exclude it
# from the reference pool -- doesn't affect the *current* segment being reviewed,
# only which OTHER same-speaker_id clip gets offered as cross-check reference.
_SPEAKER_REF_MIN_DURATION_S = 3.0


def speaker_ref_segment(
    conn, speaker_id: str, exclude_ids: "set[str] | list[str] | None" = None
) -> dict | None:
    """Pick one other segment sharing `speaker_id`, for the "Wrong speaker ID"
    button's cross-check playback (T9 UI gap, found 2026-07-23 -- the button
    existed with only an id/cluster-size to go on, no actual audio to compare
    against). `exclude_ids` lets the caller cycle through the cluster instead
    of always getting the same clip back. Returns None if the cluster has no
    other long-enough segment (e.g. a singleton cluster, or already exhausted
    by exclude_ids)."""
    if not speaker_id:
        return None
    exclude_ids = exclude_ids or []
    where = ["sp.speaker_id = ?", "s.duration_sec >= ?"]
    params: list = [speaker_id, _SPEAKER_REF_MIN_DURATION_S]
    if exclude_ids:
        placeholders = ",".join("?" for _ in exclude_ids)
        where.append(f"sp.id NOT IN ({placeholders})")
        params.extend(exclude_ids)
    row = conn.execute(
        f"""
        SELECT sp.id, s.duration_sec, s.source, s.program
        FROM speakers sp
        JOIN segments s ON s.id = sp.id
        WHERE {' AND '.join(where)}
        ORDER BY random()
        LIMIT 1
        """,
        params,
    ).fetchone()
    if row is None:
        return None
    seg_id, duration_sec, source, program = row
    return {"id": seg_id, "duration_sec": duration_sec, "source": source, "program": program}

# Fixed flag_reasons for the two "not HK Cantonese" one-click buttons (added
# 2026-07-18, same pattern as MANDARIN_FLAG_REASON above -- CLAUDE.md Hard
# Constraint #1: "Reject audio that is primarily Mandarin, Guangzhou
# Cantonese, or overseas Cantonese" -- English-only and other-language
# segments are the same violation by a different route, spotted during T1
# text QA rather than caught upstream by lang_screen.auto/labels_lang
# (both tuned for Cantonese-vs-Mandarin, not Cantonese-vs-everything-else).
# Both submitted as decision='rejected' (excludes from the manifest via
# tiers.tier='excluded'), same mechanism as the Mandarin button -- these are
# language-purity violations, not text-quality issues or pipeline bugs, so
# 'flagged' (no exclusion) would be wrong here.
ENGLISH_ONLY_FLAG_REASON = "english_only"
OTHER_LANGUAGE_FLAG_REASON = "other_language"


def recommended_sample_n(
    conn, tier: str, min_n: int = 50, *, code_switch: bool = False
) -> int:
    """Population-scaled QA sample size for `tier`, per QA_SAMPLE_RATE_BY_TIER --
    population is filter-passing segments currently carrying that tier. Floors at
    `min_n` so a small/newly-introduced tier still gets a meaningful spot-check.

    code_switch=True (added 2026-07-15, T18) scopes BOTH the population count and the
    rate to code-switched segments only (filters.english_ratio > 0), applying
    CODE_SWITCH_QA_MULTIPLIER on top of the tier's base rate -- e.g. auto_gold's base
    1.5% becomes 15% for its code-switch subset. Rate is capped at 1.0 (100%) so a small
    population with a high multiplier never asks for more than "review all of them"."""
    if tier not in QA_SAMPLE_RATE_BY_TIER:
        raise ValueError(f"no QA sample rate defined for tier {tier!r}")
    code_switch_cond = "AND f.english_ratio > 0" if code_switch else ""
    population = conn.execute(
        f"SELECT count(*) FROM tiers t JOIN filters f ON f.id = t.id "
        f"WHERE t.tier = ? AND f.pass = TRUE {code_switch_cond}",
        [tier],
    ).fetchone()[0]
    rate = QA_SAMPLE_RATE_BY_TIER[tier]
    if code_switch:
        rate = min(rate * CODE_SWITCH_QA_MULTIPLIER, 1.0)
    return max(min_n, round(population * rate))


SAMPLE_DISCOVER_SQL = """
    SELECT a.id, a.best_text
    FROM asr_agreement a
    JOIN filters f ON a.id = f.id AND f.pass = TRUE
    {tier_join}
    LEFT JOIN calibration_review c ON a.id = c.id
    WHERE c.id IS NULL
      {min_agreement_cond}
      {code_switch_cond}
    ORDER BY {order_sql}
    LIMIT ?
"""

_CODE_SWITCH_SAMPLE_CONDITIONS = {
    None: "",
    "only": "AND f.english_ratio > 0",
    "exclude": "AND f.english_ratio = 0",
}

# T21 (added 2026-07-18): which segments get PICKED into the QA queue in the first
# place -- distinct from next_pending()'s `order` param (_ORDER_SQL above), which only
# re-orders items ALREADY queued for browsing. Before this, every scoped population
# (tier/min_agreement/code_switch) was sampled uniformly at random -- e.g. an
# auto_gold-scoped batch (agreement>=0.92 by tier definition) skewed heavily toward
# agreement~0.97-1.0 purely because that's where most of the tier's mass sits, with no
# way to deliberately pull the riskiest boundary cases (closest to the tier's own
# agreement floor) into review instead. 'random' (default) reproduces the original
# behaviour exactly; 'agreement_asc' orders the SAMPLED population lowest-agreement-first
# before LIMIT ? truncates it, so a scoped batch concentrates on the segments the tier
# gate trusted the least within its own band.
_SAMPLE_ORDER_SQL = {
    "random": "random()",
    "agreement_asc": "a.agreement ASC",
}


def discover(
    conn,
    n: int,
    tier: str | None = None,
    min_agreement: float | None = None,
    code_switch: str | None = None,
    order_by: str = "random",
) -> list[tuple[str, str]]:
    """tier/min_agreement (added 2026-07-10) narrow the sample population for scoped QA:
      - tier='auto_gold' -- QA the statistical-confidence tier specifically
        (pipeline/nodes/tier.py's auto_gold, agreement>=0.92 AND dnsmos>=3.5).
        Also valid: tier='silver' / tier='bronze' for those tiers' own QA pools.
      - min_agreement=0.95/0.85/etc -- QA a specific --min-agreement export cut
        (pipeline/nodes/manifest.py), independent of tier labels.
    code_switch (added 2026-07-15, T18): 'only' scopes the sample to
    filters.english_ratio > 0 (pair with recommended_sample_n(..., code_switch=True) for
    the matching oversampled `n`), 'exclude' scopes to english_ratio = 0. All four
    default to unscoped/random, reproducing the original behaviour exactly (random sample
    of all filter-passing, not-yet-reviewed segments).
    order_by (added 2026-07-18, T21): 'random' (default) or 'agreement_asc' -- which
    segments WITHIN the scoped population get picked, see _SAMPLE_ORDER_SQL above."""
    if code_switch not in _CODE_SWITCH_SAMPLE_CONDITIONS:
        raise ValueError(
            f"code_switch must be one of {sorted(k for k in _CODE_SWITCH_SAMPLE_CONDITIONS if k)}, "
            f"got {code_switch!r}"
        )
    if order_by not in _SAMPLE_ORDER_SQL:
        raise ValueError(f"order_by must be one of {sorted(_SAMPLE_ORDER_SQL)}, got {order_by!r}")
    params: list = []
    tier_join = ""
    if tier is not None:
        tier_join = "JOIN tiers t2 ON a.id = t2.id AND t2.tier = ?"
        params.append(tier)
    min_agreement_cond = ""
    if min_agreement is not None:
        min_agreement_cond = "AND a.agreement >= ?"
        params.append(min_agreement)
    params.append(n)
    sql = SAMPLE_DISCOVER_SQL.format(
        tier_join=tier_join,
        min_agreement_cond=min_agreement_cond,
        code_switch_cond=_CODE_SWITCH_SAMPLE_CONDITIONS[code_switch],
        order_sql=_SAMPLE_ORDER_SQL[order_by],
    )
    return conn.execute(sql, params).fetchall()


async def run_calibrate_sample(
    *,
    conn=None,
    n: int = 300,
    tier: str | None = None,
    min_agreement: float | None = None,
    code_switch: str | None = None,
    order_by: str = "random",
) -> dict:
    """conn: optional pre-opened DuckDB connection (or cursor) -- pass one when
    running alongside other nodes under `pipe run-many` (see filter.py's
    run_filter_acoustic docstring for the rationale). Defaults to a fresh
    self-managed connect() for standalone `pipe run calibrate.sample` usage.

    tier/min_agreement/code_switch/order_by: see discover()'s docstring -- scoped QA
    sampling, added 2026-07-10 (tier/min_agreement), 2026-07-15 (code_switch, T18) and
    2026-07-18 (order_by, T21)."""
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    picked = discover(conn, n, tier=tier, min_agreement=min_agreement, code_switch=code_switch, order_by=order_by)
    log.info(f"calibrate.sample: queuing {len(picked)} segments for human review")
    if not picked:
        return {"queued": 0, "run_id": None}

    run_id = new_run_id("calibrate.sample")
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    rows = [
        {
            "id": seg_id,
            "decision": "pending",
            "reviewed_text": None,
            "sample_batch": run_id,
            "queued_at": now,
            "reviewed_at": None,
            "original_best_text": best_text,
        }
        for seg_id, best_text in picked
    ]
    ids = [r["id"] for r in rows]
    upsert_rows(conn, "calibration_review", rows, ["id"])
    record_batch(conn, run_id, "calibrate.sample", ids, "ok")
    return {"queued": len(ids), "run_id": run_id}


def record_decision(
    conn,
    seg_id: str,
    decision: str,
    text: str | None,
    flag_reason: str | None = None,
) -> None:
    """Write one human review decision back to the catalog. Called by
    calibrate_server.py's POST /api/submit handler -- NOT a DAG node itself
    (interactive, not idempotent-anti-join discovery), but kept alongside
    run_calibrate_sample since both write to `calibration_review`.

    decision must be one of 'verified' / 'skipped' / 'rejected' / 'flagged'.

    decision='verified' also flips asr_agreement.text_verified=True (and
    overwrites best_text with the reviewer's -- possibly corrected -- text)
    and directly upserts tiers.tier='gold' for this id. The direct tiers
    write sidesteps a known limitation: tier.assign's discovery anti-joins on
    provenance='tier_assign' and will not re-tier a row that already has a
    tier_assign row, even after text_verified flips true underneath it -- so
    without this direct write a freshly-verified segment would stay stuck at
    its old silver/excluded tier forever. assign_tier(True, *) in
    pipeline/nodes/tier.py is unconditionally 'gold', so writing 'gold'
    directly here reproduces exactly what a re-run of tier.assign would
    compute for this row -- not a shortcut around its logic, just doing it
    inline since the anti-join can't reach this row again.

    decision='rejected' (added 2026-07-15: propagation fix) directly upserts
    tiers.tier='excluded' for this id, same mechanism/rationale as the
    'verified'->'gold' write above. Before this, a human 'rejected' decision
    was recorded in calibration_review but never reached manifest.py's
    eligibility join (which only reads segments/asr_agreement/g2p/filters/
    tiers, never calibration_review) -- a reviewer rejecting a segment had no
    actual effect on what shipped in the manifest. flag_reason (e.g. the
    calibrate_server.py Mandarin-flag button's fixed reason "mandarin", see
    MANDARIN_FLAG_REASON) is stored alongside for triage but does not change
    this behaviour -- any 'rejected' decision excludes, regardless of reason.

    decision='flagged' is a pipeline-bug report (bad segmentation, corrupt
    audio, etc. spotted during review) that the reviewer is NOT simultaneously
    rejecting -- distinct from 'rejected' (text/audio is bad enough to drop
    from the manifest). It never touches asr_agreement/tiers -- flag_reason is
    free text for later triage. Language-mislabel issues (segment is actually
    Mandarin, not Cantonese) should go through decision='rejected' with
    flag_reason=MANDARIN_FLAG_REASON instead, since those segments should not
    ship in an HK-Cantonese-only corpus (CLAUDE.md hard constraint #1).
    """
    from pipeline.catalog.catalog import upsert_rows

    if decision not in ("verified", "skipped", "rejected", "flagged"):
        raise ValueError(f"invalid decision: {decision!r}")

    now = time.strftime("%Y-%m-%d %H:%M:%S")
    conn.execute(
        "UPDATE calibration_review SET decision = ?, reviewed_text = ?, reviewed_at = ?, "
        "flag_reason = ? WHERE id = ?",
        [decision, text, now, flag_reason, seg_id],
    )
    if decision == "verified":
        conn.execute(
            "UPDATE asr_agreement SET text_verified = TRUE, best_text = ? WHERE id = ?",
            [text, seg_id],
        )
        upsert_rows(
            conn, "tiers",
            [{"id": seg_id, "tier": "gold", "provenance": "calibrate_verify"}],
            ["id"],
        )
    elif decision == "rejected":
        upsert_rows(
            conn, "tiers",
            [{"id": seg_id, "tier": "excluded", "provenance": "calibrate_reject"}],
            ["id"],
        )


def pending_queue_rows(
    conn,
    sample_batch: str | None = None,
    source: str | None = None,
    limit: int | None = None,
) -> list[dict]:
    """All 'pending' review items (segment + ASR context), for
    run_calibrate_export_snapshot() -- like next_pending() but returns every
    match instead of just the first one, and includes sample_batch/queued_at
    (needed offline for the batch-jump dropdown, absent from _row_to_item's
    online shape since the live UI gets those via /api/batches instead)."""
    where = ["c.decision = 'pending'"]
    params: list = []
    if sample_batch:
        where.append("c.sample_batch = ?")
        params.append(sample_batch)
    if source:
        where.append("s.source = ?")
        params.append(source)
    limit_sql = ""
    if limit:
        limit_sql = "LIMIT ?"
        params.append(limit)
    rows = conn.execute(
        f"""
        SELECT c.id, a.best_text, a.agreement, s.source, s.audio_path,
               s.duration_sec, s.program, c.decision, c.reviewed_text, c.flag_reason,
               c.sample_batch, c.queued_at, sp.speaker_id,
               (SELECT count(*) FROM speakers sp2 WHERE sp2.speaker_id = sp.speaker_id) AS speaker_seg_count
        FROM calibration_review c
        JOIN asr_agreement a ON c.id = a.id
        JOIN segments s ON c.id = s.id
        LEFT JOIN speakers sp ON sp.id = c.id
        WHERE {' AND '.join(where)}
        ORDER BY c.queued_at ASC
        {limit_sql}
        """,
        params,
    ).fetchall()
    items = []
    for row in rows:
        (seg_id, best_text, agreement, source_, audio_path, duration_sec, program,
         decision, reviewed_text, flag_reason, sample_batch_, queued_at,
         speaker_id, speaker_seg_count) = row
        items.append({
            "id": seg_id,
            "best_text": best_text,
            "agreement": agreement,
            "source": source_,
            "audio_path": audio_path,
            "duration_sec": duration_sec,
            "program": program,
            "decision": decision,
            "reviewed_text": reviewed_text,
            "flag_reason": flag_reason,
            "sample_batch": sample_batch_,
            "queued_at": str(queued_at) if queued_at else None,
            "speaker_id": speaker_id,
            "speaker_seg_count": speaker_seg_count,
            "candidates": _fetch_candidates(conn, seg_id),
        })
    return items


async def run_calibrate_export_snapshot(
    *, conn=None, out_path: Path | None = None,
    limit: int | None = None, sample_batch: str | None = None, source: str | None = None,
) -> dict:
    """Dump the current pending review queue to a JSON file (default
    SNAPSHOT_PATH) so calibrate_server.py can serve reads from it when the
    live catalog is unreachable (a long batch node holding the writer lock --
    see module docstring). Read-only: uses connect_ro() by default, not
    connect(), since this never writes anything and read-only connections
    don't contend with other processes' own read-only connections."""
    from pipeline.catalog.catalog import CATALOG_PATH, connect_ro

    out_path = out_path or SNAPSHOT_PATH
    owns_conn = conn is None
    conn = conn or connect_ro(CATALOG_PATH)
    try:
        items = pending_queue_rows(conn, sample_batch=sample_batch, source=source, limit=limit)
    finally:
        if owns_conn:
            conn.close()

    snapshot = {
        "snapshot_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "items": items,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(snapshot, ensure_ascii=False))
    log.info(f"calibrate.export_snapshot: wrote {len(items)} pending items to {out_path}")
    return {"exported": len(items), "path": str(out_path)}


def append_pending_decision(
    seg_id: str,
    decision: str,
    text: str | None,
    flag_reason: str | None,
    *,
    sample_batch: str | None = None,
    source: str | None = None,
    path: Path | None = None,
) -> dict:
    """Append one review decision to the local JSONL buffer (default
    PENDING_DECISIONS_PATH) instead of writing it straight to the catalog.
    Called by calibrate_server.py's /api/submit for EVERY decision (not just
    as a busy-catalog fallback -- see module docstring) so a click never
    blocks on DB availability. run_calibrate_flush_pending() later replays
    these into record_decision(). Thread-safety: guarded by
    _pending_write_lock so two browser tabs submitting at once can't
    interleave partial JSON lines."""
    if decision not in ("verified", "skipped", "rejected", "flagged"):
        raise ValueError(f"invalid decision: {decision!r}")
    path = path or PENDING_DECISIONS_PATH
    entry = {
        "id": seg_id,
        "decision": decision,
        "text": text,
        "flag_reason": flag_reason,
        "sample_batch": sample_batch,
        "source": source,
        "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    with _pending_write_lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    return entry


def load_pending_decisions(path: Path | None = None) -> dict[str, dict]:
    """Read the JSONL buffer into {id: latest_entry} -- a segment reviewed
    twice in the same offline session (e.g. changed their mind before flush)
    keeps only its last decision, matching how record_decision's plain UPDATE
    would behave once flushed anyway."""
    path = path or PENDING_DECISIONS_PATH
    if not path.exists():
        return {}
    entries: dict[str, dict] = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            entry = json.loads(line)
            entries[entry["id"]] = entry
    return entries


def _prune_old_snapshots(directory: Path, pattern: str, keep: int = 5) -> None:
    """Keep only the `keep` most recent flushed-buffer snapshots matching
    `pattern` under `directory`; older ones are just committed history and
    unbounded accumulation is pure disk clutter."""
    snapshots = sorted(directory.glob(pattern), key=lambda p: p.stat().st_mtime)
    for stale in snapshots[:-keep]:
        stale.unlink()


async def run_calibrate_flush_pending(*, conn=None, in_path: Path | None = None) -> dict:
    """Replay the local decision buffer into the catalog via record_decision(),
    then archive the buffer file so it isn't replayed again. Safe to run
    anytime the writer lock is free; safe to re-run if interrupted mid-way
    (record_decision is a plain UPDATE, idempotent per id)."""
    from pipeline.catalog.catalog import connect

    in_path = in_path or PENDING_DECISIONS_PATH
    entries = load_pending_decisions(in_path)
    if not entries:
        return {"flushed": 0, "errors": 0, "archived_to": None}

    owns_conn = conn is None
    conn = conn or connect()
    flushed = 0
    errors = []
    try:
        for seg_id, entry in entries.items():
            try:
                record_decision(conn, seg_id, entry["decision"], entry.get("text"), entry.get("flag_reason"))
                flushed += 1
            except Exception as exc:  # noqa: BLE001 -- one bad row must not abort the whole flush
                log.error(f"calibrate.flush_pending: failed to flush {seg_id}: {exc}")
                errors.append(seg_id)
    finally:
        if owns_conn:
            conn.close()

    archived_to = None
    if not errors:
        archived_to = in_path.with_name(f"{in_path.stem}.flushed_{time.strftime('%Y%m%dT%H%M%S')}{in_path.suffix}")
        in_path.rename(archived_to)
        _prune_old_snapshots(in_path.parent, f"{in_path.stem}.flushed_*{in_path.suffix}")
        archived_to = str(archived_to)
    else:
        # Leave failed ids in the buffer (as the only remaining lines) so a
        # re-run only retries what actually failed, and rewrite the file
        # atomically instead of leaving successfully-flushed lines mixed in.
        with _pending_write_lock:
            tmp_path = in_path.with_suffix(in_path.suffix + ".tmp")
            with open(tmp_path, "w", encoding="utf-8") as f:
                for seg_id in errors:
                    f.write(json.dumps(entries[seg_id], ensure_ascii=False) + "\n")
            tmp_path.replace(in_path)

    log.info(f"calibrate.flush_pending: flushed {flushed}, errors {len(errors)}, archived_to={archived_to}")
    return {"flushed": flushed, "errors": len(errors), "archived_to": archived_to}


def prune_excluded_pending(conn) -> dict:
    """Delete `calibration_review` rows still `decision='pending'` whose
    segment has since been auto-excluded by a later `filter.decide` gate
    (`tiers.tier='excluded'`). These can never become 'gold' -- a 'verified'
    decision only flips `tiers.tier`, it does not undo an existing exclusion
    reason -- so once a gate excludes a segment, its still-queued review row
    is dead weight (found live 2026-07-19: 172 rows queued before T20/T22/T23's
    audio-language gate catch-up excluded them, see pending_task.md T25)."""
    pending_before = conn.execute(
        "SELECT count(*) FROM calibration_review WHERE decision = 'pending'"
    ).fetchone()[0]
    conn.execute("""
        DELETE FROM calibration_review
        WHERE id IN (
            SELECT c.id FROM calibration_review c
            JOIN tiers t ON t.id = c.id
            WHERE c.decision = 'pending' AND t.tier = 'excluded'
        )
    """)
    pending_after = conn.execute(
        "SELECT count(*) FROM calibration_review WHERE decision = 'pending'"
    ).fetchone()[0]
    removed = pending_before - pending_after
    log.info(f"calibrate.prune_excluded_pending: removed {removed} stale pending rows "
             f"({pending_before} -> {pending_after} pending)")
    return {"removed": removed, "pending_before": pending_before, "pending_after": pending_after}


async def run_calibrate_prune_excluded(*, conn=None, in_path: Path | None = None) -> dict:
    """CLI/server wrapper: flush the offline decision buffer FIRST -- so a
    still-buffered real human decision on a since-excluded id is replayed
    into `calibration_review`/`tiers` (and thus counted as reviewed) rather
    than silently discarded by the prune below. This ordering is the direct
    lesson from the 2026-07-18 near-incident (PROGRESS.md) where a bulk
    delete of 'pending' rows almost destroyed 113 rows with real decisions
    still sitting unflushed -- never delete 'pending' rows without flushing
    the buffer immediately before. `in_path` (default PENDING_DECISIONS_PATH)
    exists purely so tests can point the flush step at a scratch file."""
    from pipeline.catalog.catalog import connect

    owns_conn = conn is None
    conn = conn or connect()
    try:
        flush_result = await run_calibrate_flush_pending(conn=conn, in_path=in_path)
        prune_result = prune_excluded_pending(conn)
        return {**prune_result, "flushed": flush_result["flushed"]}
    finally:
        if owns_conn:
            conn.close()


def jyutping_preview(text: str) -> dict:
    """Live Jyutping-validity preview for the browser UI's text box -- reuses
    g2p.py's actual conversion + validation functions (not a reimplementation)
    so the preview can never drift from what the real g2p DAG node will
    compute once this segment's text is verified. Returns
    {jyutping, valid_fraction, accept, bad_tokens, ambiguous}.

    `ambiguous` (added alongside canto-hk-g2p v2.0.0's confidence/source
    fields, 2026-07-19): g2p.py's candidate_preview() -- tokens with 2+
    known candidate readings, so a reviewer can spot a polyphone the g2p
    node silently picked rank-0 for. Purely additive to the existing
    validity fields; the g2p node's own conversion is unaffected."""
    from pipeline.nodes.g2p import candidate_preview, text_to_jyutping, validate_jyutping

    text = (text or "").strip()
    if not text:
        return {"jyutping": "", "valid_fraction": 1.0, "accept": True, "bad_tokens": [], "ambiguous": []}

    ambiguous = candidate_preview(text)
    jyutping = text_to_jyutping(text)
    if not jyutping:
        return {"jyutping": "", "valid_fraction": 0.0, "accept": False, "bad_tokens": [], "ambiguous": ambiguous}

    accept, frac, bad = validate_jyutping(jyutping)
    return {"jyutping": jyutping, "valid_fraction": frac, "accept": accept, "bad_tokens": bad, "ambiguous": ambiguous}


def _levenshtein(a: str, b: str) -> int:
    """Character-level edit distance -- used as a cheap WER-ish proxy for
    'how much did the human need to change' between best_text and
    reviewed_text on verified segments (see summary_stats)."""
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i] + [0] * len(b)
        for j, cb in enumerate(b, 1):
            cur[j] = min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (ca != cb))
        prev = cur
    return prev[-1]


def summary_stats(conn, sample_batch: str | None = None) -> dict:
    """Aggregate quality metrics across a (optionally batch-scoped) review
    sample -- feeds the browser UI's summary dashboard. Distinct from
    queue_stats (raw decision counts): this adds a per-source breakdown,
    average cross-model agreement by decision (sanity check: rejected
    segments should skew lower-agreement than verified ones), an average
    edit-distance between ASR best_text and the human-corrected text for
    verified segments (the actual quality-ceiling measurement this whole
    tool exists to produce), and a flagged-reason leaderboard for triage."""
    def _where(extra: str | None = None) -> tuple[str, list]:
        conds = []
        params: list = []
        if sample_batch:
            conds.append("c.sample_batch = ?")
            params.append(sample_batch)
        if extra:
            conds.append(extra)
        return (f"WHERE {' AND '.join(conds)}" if conds else ""), params

    decision_counts = queue_stats(conn, sample_batch)

    where_sql, params = _where()
    by_source_rows = conn.execute(
        f"SELECT s.source, c.decision, count(*) FROM calibration_review c "
        f"JOIN segments s ON c.id = s.id {where_sql} GROUP BY s.source, c.decision",
        params,
    ).fetchall()
    by_source: dict[str, dict[str, int]] = {}
    for source, decision, n in by_source_rows:
        by_source.setdefault(source, {})[decision] = n

    where_sql, params = _where("c.decision != 'pending'")
    agreement_rows = conn.execute(
        f"SELECT c.decision, avg(a.agreement) FROM calibration_review c "
        f"JOIN asr_agreement a ON c.id = a.id {where_sql} GROUP BY c.decision",
        params,
    ).fetchall()
    avg_agreement_by_decision = {d: round(v, 3) for d, v in agreement_rows if v is not None}

    where_sql, params = _where("c.decision = 'verified'")
    verified_rows = conn.execute(
        f"SELECT c.original_best_text, c.reviewed_text FROM calibration_review c {where_sql}",
        params,
    ).fetchall()
    edits = [
        _levenshtein(original or "", reviewed) for original, reviewed in verified_rows
        if reviewed is not None
    ]
    avg_edit_distance = round(sum(edits) / len(edits), 2) if edits else None

    # No decision-type restriction (widened 2026-07-23): flag_reason is meaningful
    # regardless of which decision it rides with -- 'rejected' (Mandarin/multi-speaker/
    # generic reject), 'flagged' (pipeline-bug reports), and now 'verified'/'skipped'
    # too, since the wrong-speaker-id checkbox (T9) rides along with Verify so a
    # segment can stay verified while still being noted for re-clustering triage.
    # Restricting to ('flagged', 'rejected') would have silently hidden every
    # wrong_speaker_id note attached to a verified segment from this leaderboard.
    where_sql, params = _where("c.flag_reason IS NOT NULL")
    flag_rows = conn.execute(
        f"SELECT c.flag_reason, count(*) FROM calibration_review c {where_sql} "
        f"GROUP BY c.flag_reason ORDER BY count(*) DESC LIMIT 10",
        params,
    ).fetchall()

    return {
        "decision_counts": decision_counts,
        "by_source": by_source,
        "avg_agreement_by_decision": avg_agreement_by_decision,
        "avg_edit_distance_verified": avg_edit_distance,
        "verified_edit_sample_size": len(edits),
        "top_flag_reasons": [{"reason": r, "count": n} for r, n in flag_rows],
    }


def progress_report(conn) -> dict:
    """T1 QA-backlog tracker (added 2026-07-17, owner request): breaks the
    whole `calibration_review` queue down by tier x code-switch status
    (filters.english_ratio > 0) x decision, so the owner can see at a glance
    how much of the backlog is reviewed vs pending, split by the axis that
    actually matters for their review priority (2026-07-17 decision: focus
    QA effort on code-switch segments, treat pure-Cantonese as already
    adequate quality) rather than by sample_batch id, which carries no
    quality-relevant meaning on its own."""
    rows = conn.execute("""
        SELECT
            t.tier,
            CASE WHEN f.english_ratio > 0 THEN 'code_switch' ELSE 'pure' END AS kind,
            c.decision,
            count(*)
        FROM calibration_review c
        JOIN filters f ON f.id = c.id
        JOIN tiers t ON t.id = c.id
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3
    """).fetchall()

    breakdown: dict[str, dict[str, dict[str, int]]] = {}
    for tier, kind, decision, n in rows:
        breakdown.setdefault(tier, {}).setdefault(kind, {})[decision] = n

    totals = {"total": 0, "pending": 0, "reviewed": 0}
    kind_totals = {"pure": {"total": 0, "pending": 0}, "code_switch": {"total": 0, "pending": 0}}
    for tier, kinds in breakdown.items():
        for kind, decisions in kinds.items():
            for decision, n in decisions.items():
                totals["total"] += n
                kind_totals[kind]["total"] += n
                if decision == "pending":
                    totals["pending"] += n
                    kind_totals[kind]["pending"] += n
                else:
                    totals["reviewed"] += n

    return {"breakdown": breakdown, "totals": totals, "by_code_switch": kind_totals}


def run_calibrate_progress(*, conn=None) -> dict:
    """Read-only wrapper around progress_report() for `pipe calibrate progress`."""
    from pipeline.catalog.catalog import CATALOG_PATH, connect_ro

    owns_conn = conn is None
    conn = conn or connect_ro(CATALOG_PATH)
    try:
        return progress_report(conn)
    finally:
        if owns_conn:
            conn.close()


# ---------------------------------------------------------------------------
# Pause QC (P4, docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md) -- human-listen QC for
# the pause-token plan produced by pause_plan.py (P2). Deliberately NOT part
# of the text-verify calibration_review flow above: gold segments are already
# `decision='verified'` there (so next_pending()'s pending-only queue would
# never resurface them), and QC scope is gold-only (owner decision,
# 2026-07-22) precisely so the perceived-vs-plan comparison below isn't
# confounded by not-yet-human-verified ASR text on silver/bronze/auto_gold.
# Writes straight to the catalog (no offline-buffer path like
# append_pending_decision() above) -- Pause QC is a short, interactive,
# low-volume session (~30 segments, per the plan's P4 QC gate) run while the
# catalog is free, not a long-running backlog review that needs to coexist
# with multi-hour batch DAG jobs holding the writer lock.
# ---------------------------------------------------------------------------

PAUSE_QC_VERDICTS = ("no_pause", "short", "long")

# Reserved `pause_qc_review.punct_offset` sentinel for "reviewer skipped this
# whole segment" (e.g. unclear audio) -- real punctuation offsets are always >= 0.
PAUSE_QC_SKIP_OFFSET = -1


def pause_preview(conn, seg_id: str) -> dict | None:
    """Live per-punctuation pause-QC view for one segment: audio timestamps +
    the rendered `text_pause` string, computed FRESH from `alignments.chars` +
    `asr_agreement.best_text` against the frozen calibration (via
    compute_pause_plan(..., include_timestamps=True)) rather than read back
    from the stored `pause_plan` table -- see that flag's docstring for why
    (the corpus-wide table intentionally never carries timestamps). Returns
    None if this id has no forced-alignment row (P0 `align.chars` hasn't run
    or failed for it) -- the caller uses that to hide the pause-preview UI."""
    from pipeline.nodes.manifest import build_text_pause
    from pipeline.nodes.pause_plan import CALIBRATION_VERSION, compute_pause_plan

    row = conn.execute(
        """
        SELECT a.best_text, al.chars, s.duration_sec
        FROM asr_agreement a
        JOIN alignments al ON a.id = al.id AND al.provenance = 'qwen3_aligner' AND al.chars IS NOT NULL
        JOIN segments s ON a.id = s.id
        WHERE a.id = ?
        """,
        [seg_id],
    ).fetchone()
    if row is None:
        return None
    best_text, chars_raw, duration_sec = row
    chars = json.loads(chars_raw) if isinstance(chars_raw, str) else chars_raw
    plan, unalignable = compute_pause_plan(best_text, chars, duration_sec, include_timestamps=True)
    text_pause = best_text if unalignable else build_text_pause(best_text, plan)
    return {
        "plan": plan,
        "text_pause": text_pause,
        "calibration_version": CALIBRATION_VERSION,
        "unalignable": unalignable,
    }


def get_pause_qc_item(conn, seg_id: str) -> dict | None:
    """One segment's full Pause-QC review context: base segment/ASR fields +
    pause_preview()'s per-event timestamps/text_pause + any review already
    recorded for it (so reopening a segment via the QC history panel shows
    prior verdicts instead of a blank form). Returns None if the segment
    doesn't exist or has no forced-alignment row (nothing to QC)."""
    row = conn.execute(
        """
        SELECT s.id, s.audio_path, s.duration_sec, s.source, s.program, a.best_text
        FROM segments s
        JOIN asr_agreement a ON a.id = s.id
        WHERE s.id = ?
        """,
        [seg_id],
    ).fetchone()
    if row is None:
        return None
    preview = pause_preview(conn, seg_id)
    if preview is None:
        return None
    seg_id_, audio_path, duration_sec, source, program, best_text = row
    existing = conn.execute(
        "SELECT punct_offset, mark, plan_verdict, perceived_verdict, position_ok, note "
        "FROM pause_qc_review WHERE id = ? ORDER BY punct_offset",
        [seg_id],
    ).fetchall()
    return {
        "id": seg_id_,
        "audio_path": audio_path,
        "duration_sec": duration_sec,
        "source": source,
        "program": program,
        "best_text": best_text,
        **preview,
        "existing_review": [
            {
                "offset": o, "mark": m, "plan_verdict": pv,
                "perceived_verdict": rv, "position_ok": ok, "note": n,
            }
            for o, m, pv, rv, ok, n in existing
        ],
    }


def pause_qc_next(conn) -> str | None:
    """Next gold-tier segment eligible for Pause QC (has a real, alignable
    pause_plan row with at least one punctuation event) that hasn't been
    reviewed yet (no pause_qc_review rows at all, including the skip
    sentinel) -- or None if the eligible population is exhausted."""
    row = conn.execute("""
        SELECT t.id
        FROM tiers t
        JOIN pause_plan p ON t.id = p.id AND p.provenance = 'pause_plan'
                          AND p.unalignable = FALSE AND p.n_punct > 0
        WHERE t.tier = 'gold'
          AND NOT EXISTS (SELECT 1 FROM pause_qc_review q WHERE q.id = t.id)
        ORDER BY random()
        LIMIT 1
    """).fetchone()
    return row[0] if row else None


def record_pause_qc(conn, seg_id: str, events: list[dict]) -> int:
    """Write one Pause-QC review pass for *seg_id* -- one row per punctuation
    event the reviewer judged. Each `events` item: {offset, mark, plan_verdict,
    perceived_verdict, position_ok, note} (offset matches pause_plan.plan[i]'s
    own "offset" key -- stored as `punct_offset`, see schema.sql's comment on
    why the column can't be named `offset`). plan_verdict/perceived_verdict
    must each be one of PAUSE_QC_VERDICTS when present. Called by
    calibrate_server.py's POST /api/pause_qc/submit. Returns the number of
    rows written."""
    from pipeline.catalog.catalog import upsert_rows

    if not events:
        raise ValueError("record_pause_qc: events must be non-empty (use record_pause_qc_skip to skip)")
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    for ev in events:
        for key in ("plan_verdict", "perceived_verdict"):
            v = ev.get(key)
            if v is not None and v not in PAUSE_QC_VERDICTS:
                raise ValueError(f"record_pause_qc: {key} must be one of {PAUSE_QC_VERDICTS}, got {v!r}")
        rows.append({
            "id": seg_id,
            "punct_offset": ev["offset"],
            "mark": ev.get("mark"),
            "plan_verdict": ev.get("plan_verdict"),
            "perceived_verdict": ev.get("perceived_verdict"),
            "position_ok": ev.get("position_ok"),
            "note": ev.get("note"),
            "reviewed_at": now,
            "provenance": "pause_qc",
        })
    upsert_rows(conn, "pause_qc_review", rows, ["id", "punct_offset"])
    return len(rows)


def record_pause_qc_skip(conn, seg_id: str, note: str | None = None) -> None:
    """Mark *seg_id* as reviewed-but-skipped (e.g. unclear audio) -- writes a
    single sentinel row (punct_offset=PAUSE_QC_SKIP_OFFSET) so pause_qc_next()
    does not resurface it, without polluting pause_qc_report()'s match-rate
    stats (which excludes punct_offset=PAUSE_QC_SKIP_OFFSET rows)."""
    from pipeline.catalog.catalog import upsert_rows

    upsert_rows(conn, "pause_qc_review", [{
        "id": seg_id, "punct_offset": PAUSE_QC_SKIP_OFFSET, "mark": None,
        "plan_verdict": None, "perceived_verdict": None, "position_ok": None,
        "note": note, "reviewed_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "provenance": "pause_qc",
    }], ["id", "punct_offset"])


def pause_qc_report(conn) -> dict:
    """Aggregate the P4 QC gate's pass/fail signal: per plan_verdict bucket,
    what fraction of reviewed events had a perceived_verdict matching the
    pipeline's own verdict (plan's checks ②short/long distinguishability and
    ③no_pause correctness collapse into this one perceived-vs-plan
    comparison -- see PAUSE_TOKEN_PUNCTUATION_PLAN.md P4), and what fraction
    were position_ok (check ①). Skip-sentinel rows are excluded from both
    (they carry no verdict) but still count toward n_segments_reviewed."""
    n_segments = conn.execute("SELECT count(DISTINCT id) FROM pause_qc_review").fetchone()[0]
    n_skipped = conn.execute(
        "SELECT count(*) FROM pause_qc_review WHERE punct_offset = ?", [PAUSE_QC_SKIP_OFFSET]
    ).fetchone()[0]
    rows = conn.execute(
        "SELECT plan_verdict, perceived_verdict, position_ok FROM pause_qc_review "
        "WHERE punct_offset != ? AND plan_verdict IS NOT NULL",
        [PAUSE_QC_SKIP_OFFSET],
    ).fetchall()
    by_verdict: dict[str, dict] = {}
    for plan_verdict, perceived_verdict, position_ok in rows:
        b = by_verdict.setdefault(plan_verdict, {"n": 0, "match": 0, "position_ok": 0})
        b["n"] += 1
        if perceived_verdict == plan_verdict:
            b["match"] += 1
        if position_ok:
            b["position_ok"] += 1
    by_plan_verdict = {
        v: {
            "n": b["n"],
            "match_rate": round(b["match"] / b["n"], 3) if b["n"] else None,
            "position_ok_rate": round(b["position_ok"] / b["n"], 3) if b["n"] else None,
        }
        for v, b in by_verdict.items()
    }
    return {
        "n_segments_reviewed": n_segments,
        "n_segments_skipped": n_skipped,
        "n_events_reviewed": len(rows),
        "by_plan_verdict": by_plan_verdict,
    }


def run_pause_qc_report(*, conn=None) -> dict:
    """Read-only wrapper around pause_qc_report() for `pipe calibrate pause-qc-report`."""
    from pipeline.catalog.catalog import CATALOG_PATH, connect_ro

    owns_conn = conn is None
    conn = conn or connect_ro(CATALOG_PATH)
    try:
        return pause_qc_report(conn)
    finally:
        if owns_conn:
            conn.close()


_ORDER_SQL = {
    "queued": "c.queued_at ASC",
    "agreement_asc": "a.agreement ASC",
    "agreement_desc": "a.agreement DESC",
}


def _fetch_candidates(conn, seg_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT model, text, confidence FROM asr_results WHERE id = ? ORDER BY model",
        [seg_id],
    ).fetchall()
    return [{"model": m, "text": t, "confidence": c} for m, t, c in rows]


def _row_to_item(row, candidates) -> dict:
    (seg_id, best_text, agreement, source, audio_path, duration_sec, program,
     decision, reviewed_text, flag_reason, sample_batch, speaker_id, speaker_seg_count) = row
    return {
        "id": seg_id,
        "best_text": best_text,
        "agreement": agreement,
        "source": source,
        "audio_path": audio_path,
        "duration_sec": duration_sec,
        "program": program,
        "decision": decision,
        "reviewed_text": reviewed_text,
        "flag_reason": flag_reason,
        # sample_batch (added 2026-07-13): the client echoes this back on
        # /api/submit so append_pending_decision() can scope the offline
        # decision buffer by batch (see calibrate_server.py).
        "sample_batch": sample_batch,
        # speaker_id/speaker_seg_count (added 2026-07-23, T9 UI gap): the
        # "Wrong speaker ID" button previously had zero speaker context to
        # judge against -- a reviewer was pressing it on pure guesswork.
        "speaker_id": speaker_id,
        "speaker_seg_count": speaker_seg_count,
        "candidates": candidates,
    }


def next_pending(
    conn,
    sample_batch: str | None = None,
    source: str | None = None,
    order: str = "queued",
    exclude_ids: "set[str] | list[str] | None" = None,
) -> dict | None:
    """Return the next 'pending' review item (segment + ASR context) for the
    browser UI, or None if the queue (optionally scoped to sample_batch /
    source) is empty. `order` picks which segment surfaces first: 'queued'
    (FIFO, default), 'agreement_asc' (lowest cross-model agreement first --
    the segments most likely to actually need correction), or
    'agreement_desc'.

    exclude_ids (added 2026-07-13): ids already decided in the local
    calibrate_server offline-decision buffer (see module docstring) but not
    yet flushed to the catalog -- calibration_review.decision still reads
    'pending' for them in the DB, so without this exclusion the same segment
    would be served for review again before its own just-submitted decision
    lands."""
    where = ["c.decision = 'pending'"]
    params: list = []
    if sample_batch:
        where.append("c.sample_batch = ?")
        params.append(sample_batch)
    if source:
        where.append("s.source = ?")
        params.append(source)
    if exclude_ids:
        placeholders = ",".join("?" for _ in exclude_ids)
        where.append(f"c.id NOT IN ({placeholders})")
        params.extend(exclude_ids)
    order_sql = _ORDER_SQL.get(order, _ORDER_SQL["queued"])

    row = conn.execute(
        f"""
        SELECT c.id, a.best_text, a.agreement, s.source, s.audio_path,
               s.duration_sec, s.program, c.decision, c.reviewed_text, c.flag_reason,
               c.sample_batch, sp.speaker_id,
               (SELECT count(*) FROM speakers sp2 WHERE sp2.speaker_id = sp.speaker_id) AS speaker_seg_count
        FROM calibration_review c
        JOIN asr_agreement a ON c.id = a.id
        JOIN segments s ON c.id = s.id
        LEFT JOIN speakers sp ON sp.id = c.id
        WHERE {' AND '.join(where)}
        ORDER BY {order_sql}
        LIMIT 1
        """,
        params,
    ).fetchone()
    if row is None:
        return None
    return _row_to_item(row, _fetch_candidates(conn, row[0]))


def get_item(conn, seg_id: str) -> dict | None:
    """Fetch one review item by id regardless of its decision state -- used
    by the history panel to reopen an already-decided segment for re-edit
    (re-submitting just calls record_decision again, which is a plain
    UPDATE, so changing your mind about a past decision is safe)."""
    row = conn.execute(
        """
        SELECT c.id, a.best_text, a.agreement, s.source, s.audio_path,
               s.duration_sec, s.program, c.decision, c.reviewed_text, c.flag_reason,
               c.sample_batch, sp.speaker_id,
               (SELECT count(*) FROM speakers sp2 WHERE sp2.speaker_id = sp.speaker_id) AS speaker_seg_count
        FROM calibration_review c
        JOIN asr_agreement a ON c.id = a.id
        JOIN segments s ON c.id = s.id
        LEFT JOIN speakers sp ON sp.id = c.id
        WHERE c.id = ?
        """,
        [seg_id],
    ).fetchone()
    if row is None:
        return None
    return _row_to_item(row, _fetch_candidates(conn, row[0]))


def list_history(conn, sample_batch: str | None = None, limit: int = 20) -> list[dict]:
    """Most-recently-decided items (any non-'pending' decision), newest
    first -- feeds the browser UI's 'recently reviewed' panel so a decision
    can be revisited without re-queuing."""
    where = ["c.decision != 'pending'"]
    params: list = []
    if sample_batch:
        where.append("c.sample_batch = ?")
        params.append(sample_batch)
    params.append(limit)
    rows = conn.execute(
        f"""
        SELECT c.id, c.decision, c.reviewed_text, c.reviewed_at, s.source, c.flag_reason
        FROM calibration_review c
        JOIN segments s ON c.id = s.id
        WHERE {' AND '.join(where)}
        ORDER BY c.reviewed_at DESC
        LIMIT ?
        """,
        params,
    ).fetchall()
    return [
        {
            "id": seg_id,
            "decision": decision,
            "reviewed_text": reviewed_text,
            "reviewed_at": str(reviewed_at) if reviewed_at else None,
            "source": source,
            "flag_reason": flag_reason,
        }
        for seg_id, decision, reviewed_text, reviewed_at, source, flag_reason in rows
    ]


def list_batches(conn) -> list[dict]:
    """Every sample_batch that has queued rows, each with its own
    queue_stats -- feeds the browser UI's batch-jump dropdown."""
    rows = conn.execute(
        "SELECT DISTINCT sample_batch FROM calibration_review "
        "WHERE sample_batch IS NOT NULL ORDER BY sample_batch"
    ).fetchall()
    return [{"sample_batch": b, **queue_stats(conn, b)} for (b,) in rows]


def list_sources(conn) -> list[str]:
    rows = conn.execute(
        "SELECT DISTINCT source FROM segments WHERE source IS NOT NULL ORDER BY source"
    ).fetchall()
    return [r[0] for r in rows]


def queue_stats(conn, sample_batch: str | None = None, source: str | None = None) -> dict:
    where = []
    params: list = []
    if sample_batch:
        where.append("c.sample_batch = ?")
        params.append(sample_batch)
    if source:
        where.append("s.source = ?")
        params.append(source)
    where_sql = f"WHERE {' AND '.join(where)}" if where else ""
    join_sql = "JOIN segments s ON c.id = s.id" if source else ""
    rows = conn.execute(
        f"SELECT c.decision, count(*) FROM calibration_review c {join_sql} "
        f"{where_sql} GROUP BY c.decision",
        params,
    ).fetchall()
    stats = {"pending": 0, "verified": 0, "skipped": 0, "rejected": 0, "flagged": 0}
    for decision, n in rows:
        stats[decision] = n
    stats["total"] = sum(stats.values())
    return stats

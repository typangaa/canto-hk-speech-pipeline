"""
pipeline/nodes/dedup.py
dedup.scan DAG node (T43) -- finds segments whose ASR text repeats across DIFFERENT
recordings *and* whose durations agree closely enough that they are the same audio,
then marks exactly one member of each such group as the copy to keep. Writes one
`labels_dupe` row per member of a qualifying group; `filter.decide` turns every
non-representative row into `fail_reason = 'duplicate_audio'`.

Why a separate node
-------------------
Every existing gate in filter.py (`duration`, `snr`, `dnsmos`, `english_ratio`,
`mandarin_audio`, ...) is per-segment and stateless. "Repetition" is not a property of
a segment -- it exists only in relation to *other* segments, in *other* recordings. It
therefore needs its own node plus a sidecar table, wired through the established
late-arrival re-trigger pattern (lang_label_checked / speaker_checked), not a new
threshold inside an existing gate.

What it is actually catching (measured 2026-07-26, full catalog, 1,241,610 segments)
-------------------------------------------------------------------------------------
Two populations, both handled correctly by keep-one:
  - 3-19 recordings: re-broadcast news packages (the same story run across morning /
    noon / evening bulletins). The content is good; the duplicate copies add zero
    phonetic diversity and are pure memorization / prosody-bias risk.
  - >=20 recordings: boilerplate -- sponsor reads, station idents, disclaimers.
    `spk_000634` alone shipped 4,667 manifest-eligible copies of one NBN ad read.
`labels_music` cannot substitute for this: that worst offender is a clean voice-over
with median music_prob 0.078, i.e. indistinguishable from the 0.052 corpus baseline.

Cross-RECORDING, never cross-segment
-------------------------------------
The count that matters is `COUNT(DISTINCT recording_key)`, not `COUNT(*)`. A speaker
who legitimately repeats a phrase several times inside one episode is not duplicated
audio, and gating that would delete real speech. `segments.recording_key` is populated
for all 1,241,610 rows (T39 Phase 1), so no fallback to raw_id is needed.

The duration-spread guard is what makes this mean "same audio"
---------------------------------------------------------------
Text equality alone would also catch two independent renditions of the same sentence
-- real diversity that must not be dropped. Members of a group must additionally agree
on duration to within DEDUP_MAX_DURATION_SPREAD, measured as
`(max - min) / mean`. Measured separation is stark: same file re-broadcast lands at
0.3-0.7%, two independent readings at 20-50%. The guard costs 6% of removals
(50,487 -> 47,529 at K=2) and eliminates the entire not-the-same-audio tail. Do not
drop it to recover that 6%.

Whole-scope recompute, NOT an anti-join
----------------------------------------
Same discovery contract as speaker.cluster, for the same reason: an existing segment's
group membership changes when a *new* recording pushes its group over K. A bare
row-existence anti-join would freeze the corpus at its first scan -- the `provenance`
gotcha in CLAUDE.md wearing a new costume. Each run therefore rebuilds every group
from scratch and prunes `labels_dupe` rows that no longer qualify (see
`_prune_stale()`), so the table is always a pure function of the current catalog.

Threshold provenance
--------------------
DEDUP_MIN_RECORDINGS = 2 and DEDUP_MAX_DURATION_SPREAD = 0.10 are owner decisions
(2026-07-26) taken against measured band statistics; K=2 is the aggressive end of the
measured range, chosen because the 2-recording band turned out to be the TIGHTEST
matching of all (median duration spread 0.003, 92% under 5%) rather than the loosest,
with a 0.57% false-positive ceiling that the spread guard then removes. Nothing is
deleted from disk -- `filters.pass` is recomputed and `filters.dupe_group_id` records
which group drove each exclusion -- so K can be raised and the manifest re-exported
without re-scanning. See pending_task.md T43 for the full measurement tables, and its
"Rejected alternatives" section before proposing a second drop-all tier.

Known limitation (T43 item 8): ASR variance under-collapses groups -- one NBN ad
occupies ~8 distinct normalized-text groups because the URL is transcribed differently
each time. Exact-normalized matching ships first because it captures the mass and is
trivially auditable; character n-gram MinHash over group representatives is the
measured phase 2, and an audio fingerprint (shared design with T10) is phase 3.
"""

import hashlib
import logging
import re
import time
import unicodedata
from collections import defaultdict
from typing import NamedTuple

log = logging.getLogger(__name__)

# Owner decision 2026-07-26 -- see the module docstring's "Threshold provenance".
DEDUP_MIN_RECORDINGS = 2
DEDUP_MAX_DURATION_SPREAD = 0.10

# Strips everything that is neither a word character nor a CJK ideograph, i.e.
# punctuation and whitespace. THIS EXACT EXPRESSION is what every count in
# pending_task.md T43 was measured with -- changing it invalidates all of them.
_NON_WORD_RE = re.compile(r"[^\w一-鿿]+")

METHOD = "exact_normalized_text"
PROVENANCE = "dedup_scan"

# Chunk size for the id-list DELETEs in _prune_stale(); DuckDB parameter lists are
# cheap but not free, and this keeps a single statement's placeholder count sane.
PRUNE_CHUNK = 10_000


class DupeMember(NamedTuple):
    """One candidate segment, as loaded by discover()."""

    id: str
    recording_key: str
    duration_sec: float | None
    agreement: float | None
    dnsmos_ovrl: float | None
    # "Passes every gate OTHER than this one." Deliberately NOT `filters.pass`:
    # after the first run, non-representatives have pass = FALSE *because of this
    # node*, and feeding that back in would make representative choice oscillate
    # between runs. Treating fail_reason = 'duplicate_audio' as eligible keeps the
    # signal a fixed point. See choose_representative().
    eligible: bool


def normalize_text(text: str | None) -> str:
    """NFKC-fold, lowercase, then drop punctuation/whitespace.

    NFKC collapses the full-width/half-width variants that different ASR models
    emit for the same utterance; the strip removes the punctuation they disagree
    about most. Returns "" for text that normalizes away entirely -- callers must
    skip those rather than grouping them all together."""
    if not text:
        return ""
    return _NON_WORD_RE.sub("", unicodedata.normalize("NFKC", text).lower())


def dupe_group_id(normalized: str) -> str:
    """Stable content hash of the normalized text.

    A content hash, never a sequence number: group ids must survive re-runs,
    --sources-scoped partial runs, and later re-clustering, so that
    `filters.dupe_group_id` stays a meaningful audit trail across runs."""
    return hashlib.sha1(normalized.encode("utf-8")).hexdigest()[:12]


def duration_spread(durations: list[float]) -> float:
    """(max - min) / mean over the non-null durations of a group.

    0.0 for a group with no usable duration (which then trivially passes the guard;
    the recording-count test is the binding one there)."""
    vals = [d for d in durations if d is not None and d > 0]
    if not vals:
        return 0.0
    mean = sum(vals) / len(vals)
    if mean <= 0:
        return 0.0
    return (max(vals) - min(vals)) / mean


def choose_representative(members: list[DupeMember]) -> DupeMember:
    """The single copy to keep. MUST be deterministic, or re-runs thrash the manifest.

    Ranking, in order:
      1. `eligible` first -- a copy that already fails another gate is worthless as
         the representative: keeping it would exclude the whole group from the
         manifest, deleting the only good copy. Measured cost of omitting this rule:
         892 extra groups lost their last usable copy (removals 47,529 -> 48,421).
         The plan's original three-key ranking assumed this implicitly; it is stated
         explicitly here because it is the difference between keep-one being lossless
         and keep-one silently destroying data.
      2. highest `asr_agreement.agreement` -- best-trusted transcript.
      3. highest `filters_acoustic.dnsmos_ovrl` -- best-sounding copy.
      4. lowest `id` lexicographically -- a total order, so the result does not
         depend on the input list's ordering.
    """
    return min(
        members,
        key=lambda m: (
            not m.eligible,
            -(m.agreement if m.agreement is not None else 0.0),
            -(m.dnsmos_ovrl if m.dnsmos_ovrl is not None else 0.0),
            m.id,
        ),
    )


# Whole-scope: every segment with usable ASR text. No anti-join against labels_dupe --
# see the module docstring. `eligible` mirrors manifest.py's MANIFEST_DISCOVER_SQL
# filters clause (legacy rows, provenance IS NULL, count as passing) plus the
# fixed-point carve-out for this node's own prior verdict.
DEDUP_DISCOVER_SQL = """
    SELECT s.id, s.recording_key, a.best_text, s.duration_sec,
           a.agreement, f.dnsmos_ovrl,
           (f.pass = TRUE
            OR (f.pass IS NULL AND f.provenance IS NULL)
            OR f.fail_reason = 'duplicate_audio') AS eligible
    FROM segments s
    JOIN asr_agreement a ON a.id = s.id
    LEFT JOIN filters f ON f.id = s.id
    WHERE a.best_text IS NOT NULL
      AND length(trim(a.best_text)) > 0
      AND s.recording_key IS NOT NULL
      {source_cond}
    ORDER BY s.id
"""


def discover(conn, sources: list[str] | None = None) -> list[tuple]:
    if sources:
        placeholders = ", ".join("?" for _ in sources)
        sql = DEDUP_DISCOVER_SQL.format(source_cond=f"AND s.source IN ({placeholders})")
        return conn.execute(sql, sources).fetchall()
    return conn.execute(DEDUP_DISCOVER_SQL.format(source_cond="")).fetchall()


def build_groups(
    rows,
    *,
    min_recordings: int = DEDUP_MIN_RECORDINGS,
    max_duration_spread: float = DEDUP_MAX_DURATION_SPREAD,
) -> list[dict]:
    """Pure core: discover() tuples in, `labels_dupe` rows out.

    Emits nothing at all for a group that fails either gate, so `labels_dupe` only
    ever contains members of groups that really are duplicated audio."""
    groups: dict[str, list[DupeMember]] = defaultdict(list)
    for seg_id, recording_key, best_text, duration_sec, agreement, dnsmos_ovrl, eligible in rows:
        normalized = normalize_text(best_text)
        if not normalized:
            continue
        groups[normalized].append(
            DupeMember(seg_id, recording_key, duration_sec, agreement, dnsmos_ovrl, bool(eligible))
        )

    out: list[dict] = []
    for normalized, members in groups.items():
        n_recordings = len({m.recording_key for m in members})
        if n_recordings < min_recordings:
            continue
        if duration_spread([m.duration_sec for m in members]) > max_duration_spread:
            continue
        rep = choose_representative(members)
        gid = dupe_group_id(normalized)
        for m in members:
            out.append({
                "id": m.id,
                "dupe_group_id": gid,
                "n_recordings": n_recordings,
                "n_segments": len(members),
                "is_representative": m.id == rep.id,
                "method": METHOD,
                "provenance": PROVENANCE,
            })
    out.sort(key=lambda r: r["id"])
    return out


def _prune_stale(conn, scope_ids: set[str], emitted_ids: set[str]) -> int:
    """Delete `labels_dupe` rows for in-scope segments that no longer qualify.

    Necessary because this node is a whole-scope recompute: a group can fall back
    below K (or outside the spread guard) when the catalog changes, and a stale row
    left behind would keep a segment excluded forever. Restricted to `scope_ids` so
    that a --sources-scoped run never deletes another source's rows."""
    existing = {r[0] for r in conn.execute("SELECT id FROM labels_dupe").fetchall()}
    stale = sorted((existing & scope_ids) - emitted_ids)
    for i in range(0, len(stale), PRUNE_CHUNK):
        chunk = stale[i:i + PRUNE_CHUNK]
        placeholders = ", ".join("?" for _ in chunk)
        conn.execute(f"DELETE FROM labels_dupe WHERE id IN ({placeholders})", chunk)
    return len(stale)


async def run_dedup_scan(
    *,
    conn=None,
    min_recordings: int = DEDUP_MIN_RECORDINGS,
    max_duration_spread: float = DEDUP_MAX_DURATION_SPREAD,
    sources: list[str] | None = None,
    limit: int | None = None,
    batch_size: int = 20_000,
) -> dict:
    """conn: optional pre-opened DuckDB connection (or cursor) — pass one when
    running alongside other nodes under `pipe run-many`. Defaults to a fresh
    self-managed connect() for standalone `pipe run dedup.scan` usage.

    limit is a SMOKE-TEST FLAG ONLY: it truncates the candidate set before grouping,
    so groups can be split across the cut and recording counts under-reported. Stale
    pruning is therefore skipped whenever limit is set — a partial scan must never
    delete rows a full scan produced."""
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    rows = discover(conn, sources)
    if limit:
        rows = rows[:limit]
    log.info(f"dedup.scan: {len(rows)} candidate segments loaded")
    if not rows:
        return {"processed": 0, "groups": 0, "duplicates": 0, "pruned": 0, "errors": 0}

    t0 = time.time()
    out_rows = build_groups(
        rows, min_recordings=min_recordings, max_duration_spread=max_duration_spread
    )
    n_groups = len({r["dupe_group_id"] for r in out_rows})
    n_dupes = sum(1 for r in out_rows if not r["is_representative"])
    log.info(f"dedup.scan: {n_groups} duplicate groups, {len(out_rows)} member rows "
             f"({n_dupes} non-representative) in {time.time() - t0:.0f}s")

    run_id = new_run_id("dedup.scan")
    processed = 0
    conn.begin()
    try:
        pruned = 0
        if limit is None:
            pruned = _prune_stale(conn, {r[0] for r in rows}, {r["id"] for r in out_rows})
            log.info(f"dedup.scan: pruned {pruned} stale labels_dupe rows")
        for i in range(0, len(out_rows), batch_size):
            batch = out_rows[i:i + batch_size]
            upsert_rows(conn, "labels_dupe", batch, ["id"])
            record_batch(conn, run_id, "dedup.scan", [r["id"] for r in batch], "ok")
            processed += len(batch)
            log.info(f"{processed}/{len(out_rows)} labels_dupe rows written")
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    elapsed = time.time() - t0
    log.info(f"DONE: {processed} rows in {n_groups} groups ({n_dupes} to be excluded as "
             f"duplicate_audio, {pruned} stale pruned) in {elapsed:.0f}s, run_id={run_id}")
    return {
        "processed": processed,
        "groups": n_groups,
        "duplicates": n_dupes,
        "pruned": pruned,
        "errors": 0,
        "run_id": run_id,
    }

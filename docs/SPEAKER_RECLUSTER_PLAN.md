# Speaker Re-clustering Plan (T39)

**Status**: Phase 1 done (2026-07-25), Phase 2 not started · **Drafted**: 2026-07-25 · **Supersedes**: T9's gating approach

Two-stage speaker clustering rebuild. Replaces the current sample-then-assign
`speaker.cluster` with recording-scoped pooling followed by exact global
agglomerative linking, on thresholds measured from this corpus rather than
borrowed from literature.

---

## 1. Why — what the 2026-07-25 investigation found

T9 (`speakers.centroid_cosine`) was built, sanity-checked, found to catch only
4/17 known-bad segments at the literature-standard 0.75 cut, and reverted to an
inert audit-only column. A follow-up web-research pass (see `pending_task.md`
T9 addendum) hypothesised that raw ECAPA-TDNN cosine is poorly calibrated
without AS-Norm/PLDA. **Direct measurement against this corpus refuted that
hypothesis and found a different, larger defect upstream.**

### 1.1 Ground truth was already available, free

Two label-free trial sets were derived from data already in the catalog and on
disk — no human annotation, no GPU time:

| Trial set | Source | Size |
|---|---|---|
| **Single-speaker files** | 58 raw files where `diarization_turns` has exactly 1 distinct `speaker_tag` | 3,652 segments → 12,356 genuine + 20,000 impostor pairs |
| **Hard same-recording** | 250 legacy `_segments.jsonl` sidecars carrying real `SPEAKER_NN` tags → 217 usable recordings, 852 recording-speakers | 87,733 genuine + 263,273 **same-recording, same-mic, different-speaker** impostor pairs |

The second set is the important one: cross-recording impostor pairs differ in
mic, room and channel and are trivially separable, so any EER computed on them
is optimistic. Same-recording impostors are the genuinely confusable case.

### 1.2 The embeddings are fine; the metric is fine

Measured on the hard trial set (pairwise segment-to-segment cosine):

| Threshold | Genuine pairs lost (FRR) | Same-recording FAR |
|---|---|---|
| 0.468 (**EER**) | 5.12% | 5.12% |
| 0.50 | 6.70% | 3.04% |
| **0.55** | **10.04%** | **1.19%** |
| 0.60 | 15.32% | 0.40% |
| 0.65 | 22.89% | 0.11% |
| 0.70 | 33.66% | 0.04% |
| **0.75** | **48.26%** | 0.01% |

Hard EER 5.12% vs easy (cross-recording) EER 4.06% — channel effects inflate the
picture only slightly, so both trial sets agree. **An ECAPA system at ~5% EER is
a normally-functioning speaker-verification system.**

Measured in centroid space (segment vs its cluster centroid — exactly what
`centroid_cosine` scores), on the single-speaker trial set with leave-one-out
centroids:

| | value |
|---|---|
| Raw centroid-space EER | **4.82% @ threshold 0.721** |
| @0.75 | catches **95.4%** of wrong assignments, costs 8.2% of correct ones |
| AS-Norm (Z-norm, 200-file cohort) | EER **2.18%** (halved) |

So `centroid_cosine` @0.75 is close to its own optimum and does detect wrong
cluster assignment well.

### 1.3 Why the T9 sanity check "failed" — the test used the wrong ground truth

The 17 known-bad segments were `not_single_speaker` flags: **two voices mixed
inside one segment**. A blended embedding still lands near the dominant
speaker's centroid, so its centroid cosine stays high. `centroid_cosine`
measures *cross-recording assignment correctness*, never *intra-segment
purity* — a failure mode it cannot detect by construction.

Intra-segment single-speaker purity is a structural guarantee of
`segment.diarize` + `segment.vad_cut` (Hard Constraint 5), the same way the
published Emilia-Pipe and WenetSpeech4TTS pipelines achieve it. The gate was
not falsified; the falsification test was invalid.

### 1.4 The real defect: clustering is structurally degenerate

`cluster_embeddings()` (`pipeline/nodes/speaker.py:658`) has two problems that
compound:

**(a) Merge threshold is far above the operating point.**
`distance_threshold=0.25` with `metric="cosine"` merges only pairs at cosine
≥ 0.75. Measured: **48.3% of genuine same-speaker pairs sit below 0.75** and can
never merge. One voice shatters into many clusters.

**(b) The large-N path clusters a 2% sample and has no rejection option.**
Every source exceeds `_CLUSTER_SAMPLE_MAX = 12000`, so all three take the
sample-then-assign path. Agglomerative on the 12,000-point sample yields:

| source | embeddings | sampled | clusters | sample-points per centroid |
|---|---|---|---|---|
| podcast | 538,310 | 12,000 | 5,686 | **2.11** |
| rthk | 106,341 | 12,000 | 4,414 | **2.72** |
| youtube | 596,935 | 12,000 | 4,230 | **2.84** |

"Centroids" are therefore averages of ~2 embeddings — effectively single points.
The remaining ~98% of the corpus is then `argmax`-assigned to the nearest of
those points with **no distance threshold at all**, so every segment gets a
cluster no matter how far away (observed minimum `centroid_cosine`: 0.115).

**(c) Measured consequence.** Across the 29 raw files that diarization proves
contain exactly one speaker (≥20 segments each, 3,454 segments total), the
pipeline assigned **199 distinct `speaker_id`s — a 6.9× over-split.**
The manifest's "8,682 unique speakers" is an overcount of roughly that order.

Over-split is the failure mode that matters here: `speaker_id` feeds both
canto-tts's speaker-embedding/conditioning table and its reference-audio
selection, so one voice fragmented across dozens of IDs corrupts the identity
space directly.

### 1.5 Recording linkage is recoverable

`segments.raw_id` is NULL for 1,186,173 of 1,241,610 rows (95.5%) — the P0
legacy import never carried it. But recording identity is fully recoverable:

| method | coverage |
|---|---|
| filename stem from `audio_path` (strip `_seg\d+\.(flac\|wav)`) | **100%** — 11,069 distinct recordings (youtube 4,410 / podcast 4,422 / rthk 2,237) |
| stem's last `_`-delimited token → `raw_files.raw_id` equi-join | **92.4%** (1,095,672 / 1,186,173) |

And `{segments_root}/{source}/{stem}_segments.jsonl` legacy sidecars (10,674 on
Drive4) carry per-segment `speaker_tag`, `start_sec`, `end_sec`. Sampling 400:
**22% carry real `SPEAKER_NN` tags** (median 4 distinct speakers per file,
max 21); 78% are `SPEAKER_UNKNOWN` (diarization failed or was skipped upstream).

---

## 2. Decisions taken (owner, 2026-07-25)

| Question | Decision |
|---|---|
| Re-cluster the corpus? | **Yes, full re-cluster.** Every `speaker_id` changes. |
| What consumes `speaker_id`? | **Both** canto-tts speaker-embedding/conditioning **and** ref-audio selection → over-split is fatal, not cosmetic. |
| Backfill recording linkage? | **Yes.** |
| Import diarization `speaker_tag` from sidecars? | **Yes** where free (22% of legacy recordings). **Do not** re-run diarization for the remaining 78% — within-recording clustering covers them. |
| Operating point | **Purity-biased**, FAR ≈ 1%. Merge errors are far more damaging to an embedding table than residual over-split. |
| Clustering scope | **Cross-source global** stage 2 — the same RTHK presenter appearing on YouTube must get one ID. |
| `centroid_cosine` role | **Audit only.** No `filters.pass` gate, no `fail_reason='speaker_purity'`. |

---

## 3. Frozen constants

> ⚠️ **SUPERSEDED 2026-07-26 by T40 (calibration v2).** This section's single
> `STAGE_MERGE_COSINE = 0.55` was measured on **segment-to-segment** pairwise
> cosine (§1.2) but then applied to **both** Stage 1b (segment space, correct)
> **and** Stage 2 (pooled-group-centroid space, a different curve entirely).
> Re-measured at both levels on 2026-07-26, 0.55 turned out to be
> simultaneously **too strict** for Stage 1b (FRR 10.70%, fragmenting the
> 69.4% of the corpus that carries no diarization tag) and **too loose** for
> Stage 2 (FAR 8.57%, against the ~1% this document's own §2 "purity-biased"
> operating-point row calls for — the bias was inverted). v2 splits it into
> `stage1_split_cosine=0.459` and `stage2_merge_cosine=0.688`, and scopes the
> cannot-link constraint to path-1a groups only. See `DECISIONS.md`
> 2026-07-26, `metadata/labels/speaker_calibration.json`'s `supersedes` block,
> and `pipeline/tools/speaker_calibration_probe.py` (the promoted probe §10
> asked for). **The rest of this section is kept verbatim as the historical
> v1 record — do not implement from it.**

```python
# metadata/labels/speaker_calibration.json  (versioned constant, v1 — SUPERSEDED)
STAGE_MERGE_COSINE   = 0.55   # -> AgglomerativeClustering(distance_threshold=0.45)
CENTROID_AUDIT_COS   = 0.75   # reporting threshold only, never gates
```

`STAGE_MERGE_COSINE = 0.55` is the purity-biased point from §1.2: FRR 10.04%,
same-recording FAR 1.19%. It replaces the current implicit 0.75
(`distance_threshold=0.25`).

The JSON artifact records the trial-set provenance so the number is auditable
and cannot be silently changed:

```jsonc
{
  "version": 1,
  "frozen_at": "2026-07-25",
  "stage_merge_cosine": 0.55,
  "centroid_audit_cosine": 0.75,
  "trial_set": {
    "hard": {"recordings": 217, "recording_speakers": 852,
             "genuine_pairs": 87733, "impostor_pairs": 263273,
             "source": "legacy _segments.jsonl sidecars with real SPEAKER_NN tags"},
    "single_speaker": {"files": 58, "segments": 3652,
                       "genuine_pairs": 12356, "impostor_pairs": 20000,
                       "source": "diarization_turns files with exactly 1 speaker_tag"}
  },
  "measured": {"hard_eer": 0.0512, "hard_eer_threshold": 0.468,
               "frr_at_0.55": 0.1004, "far_at_0.55": 0.0119}
}
```

Follows the same versioned-constants convention as
`metadata/labels/pause_calibration.json` (DECISIONS.md): **changing either
number requires re-running the trial sets and bumping `version`.**

---

## 4. Phase 1 — Recording linkage (non-destructive, no clustering change)

**Done, 2026-07-25.** Ran corpus-wide, not just a pilot — this phase is pure additive
backfill (nothing downstream reads `recording_key`/`segment_turns` yet), so there was no
reason to bound it. Results: `recording_key` 100% backfilled (1,241,610/1,241,610),
`raw_id` 92.7% (1,151,109/1,241,610). `speaker.turns` scanned all 11,069 recordings:
2,487 (22.5%) had a sidecar with ≥1 real `SPEAKER_NN` tag → 379,980 `segment_turns`
rows; 8,178 had a sidecar but only `SPEAKER_UNKNOWN`; 404 had no sidecar at all. All
numbers land almost exactly on the §1.5 estimates. `pipe catalog verify`: 17/17 PASS.
Full `pytest tests/`: 554/554 pass. The rthk-only pilot gate below (§7 step 2) is
Phase 2's, not Phase 1's — Phase 1 carries no clustering risk to pilot against.

### 4.1 Schema (`pipeline/catalog/schema.sql`)

Additive `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, same idiom as the existing
`cluster_id` / `centroid_cosine` lines:

```sql
ALTER TABLE segments ADD COLUMN IF NOT EXISTS recording_key VARCHAR;

CREATE TABLE IF NOT EXISTS segment_turns (
    id            VARCHAR PRIMARY KEY,   -- segments.id
    recording_key VARCHAR,
    speaker_tag   VARCHAR,               -- real SPEAKER_NN only; never SPEAKER_UNKNOWN
    start_sec     DOUBLE,
    end_sec       DOUBLE,
    provenance    VARCHAR
);
```

`recording_key` = `source || '/' || stem`, where
`stem = regexp_replace(regexp_extract(audio_path,'[^/]+$'), '_seg[0-9]+[.](flac|wav)$','')`.
**This is the authoritative grouping key** — 100% coverage, independent of
`raw_files`. `raw_id` is backfilled too (92.4% resolvable) purely as a
convenience for joins to `raw_probe` / `lang_screen` / `labels_*`; nothing in
this plan depends on it.

### 4.2 New node `speaker.turns`

```
pipeline/nodes/speaker.py  (or a new pipeline/nodes/segment_turns.py)
speaker.turns -- imports legacy diarization speaker_tags from _segments.jsonl sidecars
```

- Reads `{segments_root}/{source}/{stem}_segments.jsonl` for every distinct
  `recording_key`.
- Joins each sidecar line to a segment by `basename(seg_path)` ==
  `basename(segments.audio_path)` (paths differ — sidecars store the pre-shard
  `/home/typangaa/.../data/segments/...` path — but basenames match exactly).
- Writes only rows whose `speaker_tag` is a real `SPEAKER_NN`; skips
  `SPEAKER_UNKNOWN` entirely so downstream code can treat "row present" as
  "trustworthy tag".
- `provenance = 'legacy_sidecar'`, anti-join on that value per the
  legacy-row-collision convention.
- `conn=None` injection, registered in `RUN_MANY_ADAPTERS`, logs to
  `metadata/logs/speaker.turns.log`.

Expected yield: ~2,350 recordings (22% of 10,636).

### 4.3 Known gap — accepted, not fixed

The 439 `segment_vad_cut` recordings have `diarization_turns` rows (with
timestamps) but `segments` stores no per-segment time offsets, so turn
membership cannot be reconstructed for them. They fall through to the
within-recording clustering fallback (§5, Stage 1b) along with the 78% of
legacy recordings tagged `SPEAKER_UNKNOWN`. **Re-running diarization for these
is explicitly out of scope** — the fallback is adequate and the cost is not.

Going forward, `segment.vad_cut` should write `segment_turns` rows directly
(it already knows the turn each cut came from — `pipeline/nodes/segment.py:906`).
Small follow-up, not a blocker.

---

## 5. Phase 2 — Two-stage clustering (`cluster_embeddings` rewrite)

### Stage 0 — centroid quality pre-filter

When *estimating* centroids, exclude embeddings from segments that fail
`pregate` (SNR/DNSMOS) or sit at the short end of the duration range. Those
segments are still **assigned** afterwards — they just don't get to pollute the
centroid they're measured against. This is the standard practice the earlier
research pass surfaced (global quality pre-filter before centroid estimation).

### Stage 1 — within recording (11,069 groups)

For each `recording_key`:

- **1a — real tags available** (`segment_turns` rows exist): group by
  `speaker_tag` directly. Free and exact.
- **1b — no tags**: exact `AgglomerativeClustering(n_clusters=None,
  distance_threshold=0.45, metric="cosine", linkage="average")` on that
  recording's embeddings only. Median ~112 segments per recording, so this is
  cheap and — because every segment shares one mic, room and channel — highly
  reliable.

Output per group: an L2-normalized **pooled mean embedding** (average of dozens
of segments → far less noisy than any single 3–20 s embedding).
Estimated total: **~44,000 recording-speaker groups** (217 sampled recordings
gave 852 groups ≈ 3.9 per recording).

### Stage 2 — global across all sources

Exact agglomerative on the ~44k pooled centroids, `distance_threshold=0.45`,
`linkage="average"`, **no sampling** — `_CLUSTER_SAMPLE_MAX` and the entire
sample-then-assign path are deleted.

**Cannot-link constraint**: two groups from the same recording are, by
diarization's own evidence, different people and must never merge. Implemented
by building the 44k × 44k cosine-distance matrix, setting same-`recording_key`
pairs to `2.0`, and passing `metric="precomputed"`.
Memory: 44k² × 8 B ≈ **15.5 GB** — the host has 251 GB (184 GB free), so this is
comfortable. If the group count ever exceeds ~80k, fall back to per-source
stage 2 followed by a cross-source link over cluster centroids.

### Stage 3 — propagate + audit

- Every segment inherits its group's final global cluster label → new
  `speakers.speaker_id`, `cluster_id`.
- `centroid_cosine` recomputed against the **final global speaker centroid**
  via the existing `_centroid_cosines()` (unchanged, correct as written).
- Written as an audit field only. **No change to `filter.py`** — no
  `SPEAKER_CENTROID_COSINE_MIN`, no `speaker_purity` fail_reason, no
  `filters.speaker_checked`. `filters.pass` is untouched by this work.

### AS-Norm — deferred

AS-Norm halves centroid-space EER (4.82% → 2.18%), so it is real. But wrong
assignments should collapse once clustering is fixed, which is most of what
AS-Norm was buying. **Ship Phase 2 without it, measure residual over-split
(§6), then decide.** If added later it applies to the reported audit score and
optionally to the stage-2 precomputed matrix.

---

## 6. Phase 3 — Validation (mandatory; every `speaker_id` changes)

Run all four before and after; report the numbers before proceeding past the
pilot.

| Metric | How | Now | Target |
|---|---|---|---|
| **Over-split** | distinct `speaker_id` across the 29 diarization-proven single-speaker files (≥20 segs, 3,454 segments) | **199 (6.9×)** | ≤ 35 (≤ 1.2×) |
| **Merge error** | across the 217 recordings with ≥2 real `speaker_tag`s, count pairs of distinct tags landing in the same final `speaker_id` | not yet measured — **measure before, so "after" is comparable** | must not rise |
| **Speaker count** | `count(DISTINCT speaker_id)` | 14,330 clusters | expected to drop substantially toward the true value |
| **Hours per speaker** | duration-weighted distribution, p50/p90/max | — | record; watch for one giant attractor cluster (today's largest is 17,092 segments) |

Two guard checks that must also hold: Acceptance Criteria "Unique speakers
≥ 100" still passes, and no single cluster absorbs an implausible share of the
corpus.

---

## 7. Phase 4 — Rollout order

1. Schema + `speaker.turns` node + `cluster_embeddings` rewrite + frozen
   `speaker_calibration.json` + unit tests. Nothing runs corpus-wide yet.
2. **Pilot on `rthk` only** (smallest: 2,237 recordings / 106,341 segments) →
   produce the full §6 table → **stop and report before continuing.**
3. Corpus-wide Stage 1, then cross-source Stage 2.
4. Re-run `manifest.build` / `manifest.export` / `report.build`.
5. `pytest tests/` + `pipe catalog verify` + before/after entry counts.
6. `DECISIONS.md` entry (dated, with the measured numbers and the trial-set
   provenance); `pending_task.md`: T9 addendum noting the sanity check was
   invalid rather than the metric, T39 moved to Done.

### Tests

- `tests/test_speaker_node.py`
  - Stage 1a: recordings with `segment_turns` rows group by tag, not by cosine.
  - Stage 1b: a synthetic two-voice recording splits into exactly 2 groups at
    0.45; a one-voice recording stays as 1.
  - Stage 2 cannot-link: two groups sharing a `recording_key` never merge, even
    when their centroids are identical.
  - Pooled centroids are L2-normalized; `centroid_cosine` non-null for every row.
  - `_CLUSTER_SAMPLE_MAX` is gone — assert no sampling path remains.
- `tests/test_segment_turns.py` (new): sidecar basename join; `SPEAKER_UNKNOWN`
  rows skipped; provenance anti-join is idempotent on re-run.
- `tests/test_run_many.py`: `speaker.turns` never calls `connect()` when `conn`
  is injected.
- `tests/test_filter_node.py`: **unchanged** — this plan does not touch
  `filter.decide`.

---

## 8. Impact on canto-tts (must be communicated)

- **Every segment's `speaker_id` changes, and `ref_audio` changes with it.**
  New and old manifests cannot be mixed; canto-tts must re-consume in full.
- canto-tts's own pairwise `ECAPA cos ≥ 0.70` gate rejects **33.66% of genuine
  same-speaker pairs** on this corpus's measured distribution (§1.2). That gate
  is not too loose — it is **too tight**. Recommendation: keep it as an
  independent check (its value as a second opinion is real), but tell them the
  number; 0.55 is the measured FAR≈1% operating point if they want to retune.

---

## 9. Risks and limitations (stated, not hidden)

- **Trial-set size.** 217 recordings / 852 recording-speakers is a solid but not
  huge sample, drawn only from legacy sidecars that happened to carry real tags
  — those are the recordings where pyannote succeeded, which may skew toward
  cleaner audio. The 0.55 operating point should be re-measured if the corpus
  composition shifts materially.
- **Sidecar tags are pyannote output, not human labels.** They are ground truth
  by convention, not by verification. Diarization errors propagate into both the
  trial sets and Stage 1a grouping.
- **Stage 1b assumes one channel per recording.** Recordings with a phone-in
  guest or mixed archive footage violate this; those fall back to ordinary
  cosine clustering within the recording, which is what happens today anyway.
- **The 6.9× over-split figure comes from 29 files.** Directionally certain
  (independently corroborated by the 48.3% genuine-pair loss at 0.75), but the
  exact multiplier is not precise.
- **Memory.** Stage 2's precomputed matrix scales as O(N²). 44k is an estimate;
  if Stage 1 yields materially more groups, the per-source-then-link fallback
  (§5) applies.

---

## 10. Reproducing the measurements

The probe scripts used for §1 are throwaway and live in this session's
scratchpad, not the repo. They are trivially re-derivable from this document:
the trial sets are defined entirely by (a) `diarization_turns` files with one
distinct `speaker_tag`, and (b) `_segments.jsonl` sidecars with ≥2 real
`SPEAKER_NN` tags, joined to `speaker_embeddings.embedding` (stored inline in
DuckDB as `FLOAT[192]`, no `.npy` loading needed).

If the calibration is ever revisited, promote them to
`tests/` or `pipeline/tools/` rather than re-writing them ad hoc.

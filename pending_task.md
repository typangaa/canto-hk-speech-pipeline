# Pending Tasks

> **Maintenance rule**: this file must be updated whenever a task here is completed —
> move it to `done_task.md` (with the completion date + commit/ref if applicable) instead
> of deleting it, and update `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6 disposition
> table if the task closes one of that doc's numbered issues. Keep this file's Tier
> ordering current if priorities shift. This file should only ever hold open work — see
> `CLAUDE.md` for the standing instruction to keep both files in sync.

Source: round-2 post-execution review of `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6,
2026-07-11. Re-derive priorities from that doc if this file and it ever disagree.

---

## 🔴 Tier 1 — data-trust-critical, do first

(T45 done 2026-07-30, see `done_task.md` — 84-segment centroid_cosine<0.20 quarantine, shipped
via manifest.export)

---

## 🔵 Ongoing — owner-paced, not a blocker

### T1. Pilot QA batch review (Issue #15)
- **Reclassified 2026-07-23 (owner decision)**: this is NOT a hard requirement and NOT a
  blocking gate on anything downstream — moved out of Tier 1. Owner reviews this as
  opportunistic sampling whenever free, no fixed target, no deadline, no dependency chain
  waits on it. Kept as its own "Ongoing" entry (not Tier 4/optional) because it's still
  the only mechanism that grows `gold` tier and spot-checks whether the tier thresholds
  hold up — just not something anything else needs to wait for.
- **Update 2026-07-19 (stale-excluded prune — see T25 in `done_task.md`)**: found 172 (later 221 at
  a second look, after 72 more offline decisions were flushed) queue rows still `pending`
  whose segment had since been auto-excluded by T20/T22/T23's gate catch-up — these can
  never become `gold`, so reviewing them was wasted effort. Pruned via the new
  `prune_excluded_pending()` node function (`pipe calibrate prune-excluded` CLI, or the
  "🧹 Prune excluded" button now in `pipe calibrate serve`'s UI). Queue is now **299
  total, 243 reviewed, 56 pending** (all genuinely reviewable — 0 excluded-tier pending
  left). Run this anytime a queued batch might have drifted stale against later gate
  changes; it's idempotent and safe to click even when there's nothing to prune.
- **Update 2026-07-18 (queue reset — see "Near-incident" in `done_task.md`)**: owner asked to empty
  the accumulated pending queue so `calibrate.sample`/Refill can re-sample fresh going
  forward. `calibration_review` is now **171 total rows, 0 pending** (149 `verified` / 21
  `rejected` / 1 `flagged` — all prior review decisions preserved intact, see the
  Near-incident writeup for why a bulk delete of `pending` rows nearly discarded 113 of
  them and how it was recovered). All the tier/code-switch progress numbers below (2,342
  pending, code-switch 1,237, etc.) are now **stale** — the queue starts fresh from here;
  run `pipe calibrate progress` for current numbers before resuming review.
- **Update 2026-07-18 (see T20/T21 in `done_task.md`)**: found and fixed a real gap while reviewing
  this queue — 44 of the currently-pending segments were already auto-excluded by T20's
  new audio-based Mandarin gate (`filters.fail_reason='mandarin_audio'`) before you get to
  them; reviewing them is no longer load-bearing for `text_verified` but still useful as a
  sanity-check on the `labels_lang` classifier if you want to spot-check a few. New
  batches can now be biased toward the riskiest segments instead of pure-random within a
  tier: `pipe run calibrate.sample --order agreement_asc` (composable with
  `--tier`/`--code-switch`), also exposed as a "Sample:" dropdown in `pipe calibrate
  serve`. The browser UI's separate "Order" dropdown (`agreement_asc`/`agreement_desc`)
  already let you re-sort items *already queued* — that was pre-existing, unrelated to
  this fix.
- **What**: **corrected 2026-07-17** — actual queue is **10 sample batches, 2,400 segments
  total** in `calibration_review` (the "3 queued 300-segment pilot batches (~900)" figure
  below was stale/undercounted; batches accumulated across several sessions via repeated
  `calibrate.sample` calls). **58 already reviewed** (all `verified`, all in one batch,
  flipped to `gold`) — **2,342 still pending**. Tier split of the pending pool: auto_gold
  ~1,030, silver ~382, bronze ~917, excluded ~13 (drifted post-queue, e.g. a since-rejected
  id). Run `pipe calibrate progress` anytime for a live breakdown (see tool below).
- **Owner decision 2026-07-17**: pure-Cantonese segments are assumed already-adequate
  quality — **review priority is code-switch segments** (`filters.english_ratio > 0`), not
  a flat pass over the whole queue. Of the 2,342 pending, 787 are already code-switch by
  incidental distribution (not deliberately oversampled); T18's `--code-switch only` sample
  flag (built 2026-07-15, never yet used to queue a batch) is available to queue a
  dedicated, oversampled code-switch batch on top of that if/when wanted — see T18 in `done_task.md`
  for `recommended_sample_n(..., code_switch=True)`'s suggested sizes (auto_gold 1,250,
  silver 10,366, bronze capped at 100%/50,524 — those are full-population figures, a
  smaller pilot slice is the practical near-term ask, not a full pass).
- **Code-switch pilot batch queued 2026-07-17**: owner chose a small dedicated pilot
  (150/tier, not T18's full oversampled recommendation) — `pipe run calibrate.sample --tier
  {auto_gold,silver,bronze} --code-switch only --n 150` ×3, run_ids
  `calibrate_sample_888979e8434c` (auto_gold), `calibrate_sample_c215b57afdff` (silver),
  `calibrate_sample_aea932ef4a8d` (bronze). Queue is now **2,850 total / 2,792 pending**,
  code-switch pending up to 1,237 (from 787).
- **New tool (2026-07-17)**: `pipe calibrate progress` — read-only CLI command
  (`pipeline/nodes/calibrate.py::progress_report()` /  `run_calibrate_progress()`, CLI
  wiring in `pipeline/cli.py::cmd_calibrate_progress`) that breaks the whole review queue
  down by tier x code-switch status x decision, so the backlog can be checked anytime
  without hand-writing a query. 3 new tests in `tests/test_calibrate_node.py` (57/57
  passing). Built specifically so the owner can track progress against the code-switch
  focus above without me touching the review process itself (owner explicitly kept T1
  review itself human-only, not delegable).
- **How**: work through them via the live `pipe calibrate serve` browser UI.
- **Why it matters (not "why first" — see 2026-07-23 reclassification above)**: this is
  the only way to validate whether the 2026-07-11 tightened tier thresholds (0.95 / 0.85 /
  0.70 + `canto_ft` confidence gate) actually hold up, and the only path to grow `gold`
  beyond spot-check size. Nothing downstream is blocked waiting on it.
- **Effort**: manual, owner-paced — **owner decision 2026-07-17 (reaffirmed 2026-07-23):
  no fixed completion target, stop whenever, review as free time allows**.
- **Depends on**: nothing. Nothing depends on it either (T9 below still nominally "depends
  on T1" for threshold calibration, but is itself Tier 3, not urgent).
- **Owner**: human (not delegable to Claude).
- **Update 2026-07-13**: `calibrate serve` no longer blocks while a long batch node (T15's
  `asr.transcribe`) holds the DuckDB writer lock — it falls back to a JSON snapshot for reads
  and buffers every decision to a local JSONL, replayed via `pipe calibrate flush-pending` once
  the writer frees up (see DECISIONS.md 2026-07-13). To review DURING a long batch run: first
  run `pipe calibrate export-snapshot` while the catalog is free (or use whatever snapshot is
  already on disk), then `pipe calibrate serve` works throughout the run; run
  `pipe calibrate flush-pending` afterward to land the decisions.

---

## 🟠 Tier 2 — functional gaps, close before P6

(T42 done 2026-07-29, see `done_task.md` — Speaker ID v2 Phase A ran the "run diarization over
the untagged recordings so they take path 1a instead" option this entry called expensive but
principled)

(T23 done 2026-07-18, see `done_task.md`)

---

## 🟡 Tier 3 — engineering cleanup, schedule into P6

(T9 — see `done_task.md`: mechanism built, gating deferred pending real calibration, 2026-07-25)

### T10. Content-hash linkage (§5 external best-practice gap)
- **Owner decision 2026-07-16**: defer until canto-tts training actually starts consuming
  the corpus (not just "training is coming up" — the trigger is the training run itself).
- **What**: audio↔metadata linkage currently relies on absolute paths + `shard_index()`
  discipline; another drive migration would require a full P5-C-style rebalance again.
- **How**: add a content-hash column on `segments`; compute on new writes, backfill the
  rest slowly (io-bound, can run in background).
- **Effort**: small design, long backlog fill (618k+ files); low priority.

### T44. Gender labeling — schema advertises it, nothing populates it (found 2026-07-29)
- **What**: `docs/MANIFEST_SCHEMA.md` documents `gender` as a `male`/`female`/`unknown` enum
  ("may be inferred from speaker clustering, program metadata"), but the corpus has **never
  had it populated** — verified live: `speakers.gender` is `'unknown'` for all 1,241,586 rows
  (`speaker.cluster` hardcodes the literal string, never classifies anything — see
  `pipeline/nodes/speaker.py:1330`); `segments.gender` (legacy) is `NULL` for 786,311 rows and
  `'unknown'` for the rest — zero rows anywhere have a real `male`/`female` value. Already
  flagged once, narrowly, in `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` §2.4 ("both sides have no
  real gender signal") when deciding `ref_audio`'s source column didn't matter — this entry is
  the general tracking item.
- **Owner decision 2026-07-29**: defer — not blocking Speaker ID v2 Phase B or anything else
  in flight. Logged here rather than acted on.
- **Progress 2026-07-30 — built, tested, not yet run corpus-wide (commit `bba3c08`)**: new
  `speaker.gender` node (`pipeline/nodes/speaker_gender.py`), model
  `audeering/wav2vec2-large-robust-24-ft-age-gender` (CC-BY-NC-SA-4.0, non-commercial internal
  use), up to 3 sampled segments/speaker averaged, `GENDER_CONFIDENCE_MIN = 0.5` owner-
  provisional threshold (not yet spot-checked against Cantonese ground truth). Writes a new
  standalone `speaker_gender` table (keyed by `speaker_id`), NOT a `speakers` column —
  `speaker.cluster` is `speakers`' sole full-row writer and reassigns speaker_id from scratch
  every recompute, so a column living there would get silently clobbered back to `'unknown'`.
  `manifest.py` LEFT JOINs it and prefers it over legacy `segments.gender`, same pattern as
  Phase B's `speaker_id_local`. 17 new tests (13 node + 4 manifest), full suite green.
- **Progress 2026-08-02 — full corpus-wide run done, node optimized (~1.8x), real counts
  measured; manifest re-export still outstanding.** Ran the full backlog: **31,985/31,985
  speakers classified, 0 errors** — male 20,356 (63.6%), female 11,359 (35.5%), unknown 270
  (0.8%) by speaker count; 989.2h/597.0h/0.5h by segment-hours (plus 442.5h of passing segments
  with no `speaker_id` at all — a `speaker.cluster` coverage gap, not a gender-labeling issue).
  Gender skews male vs. female ~63/37 — not yet checked against Cantonese ground truth (model
  is English/German-centric per its own docstring). Optimized the node same session (batched
  attention-masked inference + fp16 + parallel decode + moving off a contended GPU0 onto idle
  GPU1 — see `docs/T14_CPU_GPU_UTILIZATION.md`'s "cross-job GPU contention" finding for the
  same lesson class): ~13.9→25 speakers/s, ~1.8x. **Remaining before this can close**:
  `manifest.export` hasn't been re-run since `speaker_gender` was populated, so the current
  `metadata/manifest.jsonl` (916,589 entries, exported 2026-08-02 before this run) does not yet
  carry the new gender values — re-export whenever convenient, then `speaker.gender` is fully
  done.
- **Depends on**: nothing. Independent of [[T41]]/[[T42]]/Speaker ID v2 Phase B/C/D.

(T15 — see `done_task.md`: fully drained, 2026-07-17)

### T14. Full CPU+GPU utilization during chained node runs (found 2026-07-12)
- **Full write-up moved to `docs/T14_CPU_GPU_UTILIZATION.md`** (2026-08-02 cleanup — this
  entry had grown to ~800 lines across many sessions; the doc has the complete problem
  statement, every shipped fix (chain_runner/colive/GPU ports/UPSERT_BULK_THRESHOLD batch-write
  fix/oversubscription fixes), and every finding, with dates and measured numbers preserved.
- **Still open (Tier 3, not a blocker)** — see the doc's "Pending / open items" section for
  full detail on each:
  1. `filter.acoustic`'s `batch_size=8` default — never benchmarked against the same
     `UPSERT_BULK_THRESHOLD` cliff already fixed for `pregate.snr`/`asr.transcribe`. Cheapest
     next step in this whole thread.
  2. `chain_runner.py`'s `--devices` forwarding gap for round 9 (`filter.acoustic`) — never
     patched, worked around by hand per-session.
  3. CUDA MPS experiment — deferred pending an idle GPU.
  4. Qwen3-ASR's naive static batching (blocks on longest sequence in a batch) — architectural,
     needs a continuous-batching-capable serving layer, out of scope for this thread.
  5. `label.suite` OSD batching — investigated, real fix is a bigger deferred sliding-window
     rewrite (changes `overlap_ratio` for every labeled segment, needs re-validation against
     `quality_tier`'s A/B split before trusting corpus-wide).
  6. `label.suite`'s `--prefetch` double-buffer — implemented + protocol-smoke-tested, never
     exercised at real corpus scale (needs a fresh backlog to measure against).
  7. Cantonese-specific Silero VAD tuning (`threshold`/`speech_pad_ms`/
     `min_silence_duration_ms`) — changes segmentation output, needs validation before flipping
     the corpus-wide default. Low urgency, `vad_cut`'s backlog is fully drained.


---

## 🟢 Tier 4 — optional / nice-to-have

### T28. Report `tied`-confidence Jyutping tokens upstream to canto-hk-g2p — deferred, waiting on more human-verified data

**What**: canto-hk-g2p v2.0.0's `convert_candidates()` exposes per-token `confidence`
("certain"/"ranked"/"tied") + `source`. `"tied"` = a rime-cantonese arbitrary tie-break with
no real context-aware disambiguation signal — the highest-risk case for a wrong reading.

**Decision (2026-07-19)**: disambiguation logic belongs in canto-hk-g2p itself, not as a
pipeline-local `user_dict` patch (would duplicate/drift from upstream dictionary data). Any
genuine gap gets reported as a GitHub issue on `typangaa/canto-hk-g2p` — problem listing
only (token + example sentences + candidates), no suggested "correct" reading claimed.

**Status**: ran a one-time offline audit (scanned `asr_agreement` where `text_verified=true`,
collected every `tied`-confidence token via `_G2P.convert_candidates()`). Only **189**
human-verified segments exist right now (gold tier via `pipe calibrate serve` — small,
calibration is still early) — found 46 distinct tied tokens, 9 of them seen 2+ times
(`嗰個` 9x, `呢啲` 7x, `使用` 3x, plus `成日`/`同行`/`立場`/`人物`/`教堂`/`入邊` 2x each).
Owner decided to **wait for more human-verified data** before opening the issue — 189
sentences is too small a sample to be confident which findings are real vs. noise.

**To resume**: the audit script + full report + a draft GitHub issue body were written to
the session scratchpad (ephemeral, not in this repo) — the script is short and reruns in
seconds even against the full corpus (read-only via `connect_ro()`, no catalog writes), so
just re-ask for the audit once the gold-tier verified count has grown meaningfully. No code
changes needed in this repo either way — this is a reporting-only task, not an
implementation.

**Not done**: GitHub issue not opened, no `user_dict` override added anywhere (by design).

---

## Suggested execution order

```
Ongoing, non-blocking:     T1 (human QA, owner-paced, code-switch focus — reclassified 2026-07-23)
Schedule into P6 proper:   T9 (depends on T1), T10 (merge design with T43's layer-3 audio
                           fingerprint — build ONE hasher, not two), T14 levers (3)+(4)
                           live-validation, T44 (gender labeling)
```

(2026-07-30: T41 and T45 both closed this pass — see `done_task.md`. Nothing currently in
Tier 1/2. Full history of what landed and when, including everything superseded above, is in
`done_task.md` and `DECISIONS.md`.)

---

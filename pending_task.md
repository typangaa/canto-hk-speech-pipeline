# Pending Tasks

> **Maintenance rule**: this file must be updated whenever a task here is completed —
> move it to the "Done" section (with the completion date + commit/ref if applicable)
> instead of deleting it, and update `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6 disposition
> table if the task closes one of that doc's numbered issues. Keep this file's Tier
> ordering current if priorities shift. See `CLAUDE.md` for the standing instruction to
> keep this file in sync.

Source: round-2 post-execution review of `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6,
2026-07-11. Re-derive priorities from that doc if this file and it ever disagree.

---

## 🔴 Tier 1 — data-trust-critical, do first

### T45. ASR hallucination bypasses language filters — English audio passes as verified Cantonese (found 2026-07-30)

- **What**: found while ground-truth spot-checking [[T41]]. Two segments (`2fd0220a23b4`,
  `fb518a3c871a`, both under `speaker_id=spk_026287`, recordings
  `podcast/20250710_sbs廣東話新聞...` / `podcast/20250811_sbs廣東話新聞...`) are `filters.pass
  = TRUE`, `detected_language = 'yue'` (confidence 0.5 / 1.0), `mandarin_ratio = 0` /
  `english_ratio = 0` — i.e. clean pass through every language gate. **Owner listened to
  both: the audio is English.** The ASR (`Qwen3-ASR-1.7B+Cantonese`) hallucinated fluent,
  grammatically valid Cantonese text (e.g. "數千個花圈在法國被燒燬") that has nothing to do with
  the actual audio content. Because `mandarin_ratio`/`english_ratio` are computed from the
  ASR **text**, not the audio, a confident wrong transcript sails straight through every
  language gate — a real blind spot with no existing coverage.
- **Correction (checked before acting): these 2 specific segments are NOT currently live in
  the corpus.** `asr_agreement.agreement` is 0.0 / 0.056 for the two (the ASR models
  hallucinated *differently* from each other, so cross-model agreement independently caught
  them) — `tiers.tier` is already `'excluded'` (`provenance='tier_assign'`), and a direct
  grep of `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl` confirms 0 hits for either id.
  No quarantine action was needed for these two. **The real, still-open risk is other
  segments with the same profile** (low `centroid_cosine`, hallucinated-but-fluent text)
  where the ASR models happen to hallucinate *consistently* with each other, which would
  produce high agreement and slip past the gate that caught these two by accident.
- **Signal that did catch these two, incidentally**: `speakers.centroid_cosine` (built for
  [[T9]], gate never turned on) is **0.048** and **0.195** — both extreme outliers within
  their cluster. This is a different, independent signal from the agreement-based gate above.
- **Scoped properly (re-run against manifest.py's actual eligibility logic, not just
  `filters.pass`)**: of the 699,164 segments that pass every other manifest-eligibility gate
  (`filters.pass`, `g2p.valid_fraction >= 0.80`, `tiers.tier IN INCLUDED_TIERS`),
  centroid_cosine distribution: below 0.75 → 61,919 (way too many to blindly cut — see the T9
  falsification note below); below 0.50 → 2,683; **below 0.20 → 84**. This 84-segment
  population is the real, currently-live-eligible risk set — a tractable audit size.
- **T9's blanket 0.75 cutoff is NOT supported by existing ground truth — do not just flip
  the gate on.** Cross-checked against `calibration_review`'s existing `not_single_speaker`
  flags (17 rows, a different failure mode — within-clip multi-speaker, not cross-cluster
  chaining): mean centroid_cosine 0.81, min 0.46 — these known-bad segments mostly score
  *above* 0.75, which is exactly the T9 plan's own documented abort condition. Centroid
  cosine looks like a strong signal for *this* failure mode (cross-cluster intruder / T41
  chaining) but an unreliable one for T9's original target (in-clip multi-speaker), and n=2
  is nowhere near enough to calibrate a real threshold for the former either.
- **✅ Audited and quarantined 2026-07-30 — all 84 segments excluded.** Split by ASR text:
  54 segments / 6 `speaker_id`s share one boilerplate disclaimer sentence (agreement=1.0
  each); 30 segments / 24 `speaker_id`s have unique text. Sampled 14 (6 disclaimer + 8
  other), owner listened to all: **14/14 confirmed bad** — the disclaimer bucket is one
  shared bumper-audio clip reused verbatim across different podcast shows and misattributed
  to whichever show's host cluster it landed near (attribution bug, not language-purity —
  text is genuine accurate Cantonese); the "other" bucket is 8/8 confirmed a different real
  speaker than the assigned `speaker_id`'s host. Cross-checked 5 sampled ids directly against
  `metadata/manifest.jsonl`/`train.jsonl` — all present (this population was live
  contamination, unlike the 2 examples above). Given the 14/14 hit rate on a small, tightly
  bounded population, owner decided to act on all 84 rather than listen individually to the
  rest: all set `tiers.tier='excluded'`, `provenance='t45_centroid_cosine_audit'`. Verified:
  0 remain in the manifest-eligible `<0.20` population; `pipe catalog verify` 17/17 PASS.
- **✅ `manifest.export` re-run 2026-07-30** once both T41 and T45 were wrapped (deferred
  from immediately after the quarantine, per owner decision, to run once at the end): fresh
  export is 699,080 entries / 1,586.6h / 10,504 speakers. Confirmed 0 hits for the 84
  quarantined ids in `metadata/manifest.jsonl`/`train.jsonl`. `pipe catalog verify` 17/17
  PASS. **T45 is now fully shipped — nothing further required for this pass.** Still
  unscoped: other copies of the same disclaimer-bumper audio may exist outside the `<0.20`
  population if they landed in a tighter cluster — not searched for, a candidate for a future
  pass if revisited.
- **Depends on**: found via [[T41]] ground-truth spot-check; reuses [[T9]]'s
  `speakers.centroid_cosine` column (mechanism only, not its proposed 0.75 gate).

---

## 🔵 Ongoing — owner-paced, not a blocker

### T1. Pilot QA batch review (Issue #15)
- **Reclassified 2026-07-23 (owner decision)**: this is NOT a hard requirement and NOT a
  blocking gate on anything downstream — moved out of Tier 1. Owner reviews this as
  opportunistic sampling whenever free, no fixed target, no deadline, no dependency chain
  waits on it. Kept as its own "Ongoing" entry (not Tier 4/optional) because it's still
  the only mechanism that grows `gold` tier and spot-checks whether the tier thresholds
  hold up — just not something anything else needs to wait for.
- **Update 2026-07-19 (stale-excluded prune — see T25 in Done)**: found 172 (later 221 at
  a second look, after 72 more offline decisions were flushed) queue rows still `pending`
  whose segment had since been auto-excluded by T20/T22/T23's gate catch-up — these can
  never become `gold`, so reviewing them was wasted effort. Pruned via the new
  `prune_excluded_pending()` node function (`pipe calibrate prune-excluded` CLI, or the
  "🧹 Prune excluded" button now in `pipe calibrate serve`'s UI). Queue is now **299
  total, 243 reviewed, 56 pending** (all genuinely reviewable — 0 excluded-tier pending
  left). Run this anytime a queued batch might have drifted stale against later gate
  changes; it's idempotent and safe to click even when there's nothing to prune.
- **Update 2026-07-18 (queue reset — see "Near-incident" in Done)**: owner asked to empty
  the accumulated pending queue so `calibrate.sample`/Refill can re-sample fresh going
  forward. `calibration_review` is now **171 total rows, 0 pending** (149 `verified` / 21
  `rejected` / 1 `flagged` — all prior review decisions preserved intact, see the
  Near-incident writeup for why a bulk delete of `pending` rows nearly discarded 113 of
  them and how it was recovered). All the tier/code-switch progress numbers below (2,342
  pending, code-switch 1,237, etc.) are now **stale** — the queue starts fresh from here;
  run `pipe calibrate progress` for current numbers before resuming review.
- **Update 2026-07-18 (see T20/T21 in Done)**: found and fixed a real gap while reviewing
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
  dedicated, oversampled code-switch batch on top of that if/when wanted — see T18 in Done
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

(T42 done 2026-07-29, see Done section — Speaker ID v2 Phase A ran the "run diarization over
the untagged recordings so they take path 1a instead" option this entry called expensive but
principled)

(T23 done 2026-07-18, see Done section)

---

## 🟡 Tier 3 — engineering cleanup, schedule into P6

(T9 — see Done section: mechanism built, gating deferred pending real calibration, 2026-07-25)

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
- **How, if picked up** (owner's stated preference, not yet decided as final): per-speaker
  classification with a pretrained gender model (e.g. a wav2vec2/ECAPA-based classifier) run
  once per clustered `speakers.speaker_id` (~21,943 inferences), then propagated to every
  segment under that speaker — cheap relative to per-segment (would be ~1.24M inferences) and
  consistent with how `speaker.cluster` already treats `speaker_id` as the unit of identity.
  Model choice, `speakers.gender` write path, and whether to also backfill legacy
  `segments.gender` are all undecided.
- **Depends on**: nothing. Independent of [[T41]]/[[T42]]/Speaker ID v2 Phase B/C/D.

(T15 — see Done section: fully drained, 2026-07-17)

### T14. Full CPU+GPU utilization during chained node runs (found 2026-07-12)
- **Owner decision 2026-07-16**: wants levers (3)+(4) done — approved.
- **Progress 2026-07-17 — levers (3) and (4) both built, (3) live-validated, (4)
  unit-tested but not yet live-validated against a real GPU stage:**
  1. **Re-test of the original stall case (owner's recommended first step) —
     CONFIRMED FIXED.** `pipe run-many ingest.probe -- speaker.cluster` (real
     backlog: 4,086-row `ingest.probe` backlog from the same-day download round +
     a full 3-source `speaker.cluster` recompute, 1,241,586 segments → 14,330
     speakers) completed in **212s total, zero stalling** — both nodes' log lines
     interleaved throughout, confirming genuine concurrency, not serialization.
     This is the same class of pairing that stalled 30+ minutes in T15 points 3-5
     before the 2026-07-16 `upsert_rows()` bulk-write fix. Lever (3)'s premise is
     now viable.
  2. **Lever (3) built**: `pipeline/tools/chain_runner.py` (`pipe chain run`) —
     a committed replacement for the ad-hoc `run_t7_chain.sh`-style scripts that
     were hand-written and thrown away each time. Codifies the full
     ingest→quality_tier DAG as 12 ordered rounds; two rounds pair genuinely
     independent nodes via `run-many` instead of a strict waterfall: round 2
     (`ingest.probe` + `lang_screen.auto`, both read `raw_files` only, write
     disjoint tables) and round 11 (`g2p` + `tier.assign` + `speaker.cluster`,
     the direct stand-in for the historically-stalled pairing — all three read
     already-landed tables and write disjoint ones). `--only`/`--skip` (comma
     round numbers), `--devices` (threaded to the 3 GPU rounds only), `--dry-run`.
     Every round's discovery is an idempotent anti-join, so re-running the full
     chain when a round has nothing to do just no-ops fast — safe default.
     18 new tests in `tests/test_chain_runner.py` (command construction, ordering,
     only/skip filtering, failure short-circuit, log file). Live-validated: full
     `--dry-run` round plan correct, `--only 1` (`ingest.commit`) ran for real.
  3. **Lever (4) built, NOT yet live-validated against a real GPU stage**:
     `pipeline/tools/stream_drain.py` (`pipe chain stream`) — backgrounds the
     upstream GPU node (e.g. `asr.transcribe`) via `Popen`, then re-invokes the
     downstream node(s) (solo `pipe run` or `run-many` if more than one) on a
     poll interval (default 300s) while the upstream process is still alive,
     plus one final drain pass after it exits. Relies on the same idempotent-
     anti-join property lever (3) does — no coordination between the two
     processes beyond the catalog itself. 9 new tests in `tests/test_stream_drain.py`
     (`FakePopen`-based, injectable `sleep_fn`, no real wall-clock sleeps) —
     command construction and poll/drain sequencing verified, but this has
     **not been run against a real long-running `asr.transcribe` pass yet** —
     no large ASR backlog was queued this session (the new download round
     hadn't reached segmentation/ASR by session end). **Live-validate the next
     time a real multi-hour `asr.transcribe` pass is queued** — pair with
     `asr.agreement` (or `asr.agreement g2p` once g2p has backlog again) and
     confirm the poll loop actually drains mid-run, not just at the end.
  - Historical context retained below (original problem statement + lever menu
    + the lever (2) `filter.acoustic` tuning result, already concluded — leave
    as-is, don't change).
- **What**: measured during the T7 chain resume run — `asr.agreement` (CPU-only stage)
  used only 471% CPU (4.7 of 48 cores, `load average` 7.06/48); during the preceding
  `asr.transcribe` stage each GPU sat at pool `target=1` using only ~2.7GB/24GB VRAM per
  model. The `run_t7_chain.sh`-style orchestration also runs every stage as a strict
  waterfall (`ingest.probe` → ... → `tier.assign`, each fully blocking the next), so GPUs
  are 100% idle during every CPU-only stage and CPU cores are ~90% idle during every
  GPU-only stage — despite `pipe run-many` (all 23/23 node call sites have `conn=`
  injection, confirmed done 2026-07-07 per `docs/ORCHESTRATOR_PLAN.md` line 3 — **T8 above
  was stale, already fully done, moved to Done section below**) already providing the
  mechanism to run independent nodes concurrently under one shared DuckDB connection.
- **How** (four independent levers, can be landed separately):
  1. **GPU pool `target` bump**: `asr.transcribe`/`segment.diarize`/`speaker.embed` VRAM
     headroom (~11% used per model on a 24GB card) suggests 2+ concurrent workers per GPU
     is safe — try e.g. `--devices cuda:0,cuda:0,cuda:1,cuda:1` (same device listed twice)
     and measure real throughput gain vs. VRAM/compute contention.
  2. **CPU-stage internal parallelism**: `filter.acoustic` already has `--workers` (mind
     the DNSMOS onnxruntime thread-oversubscription trap from earlier sessions — set
     `OMP_NUM_THREADS=1` per worker); `asr.agreement`, `g2p`, `filter.text`,
     `speaker.cluster`, `tier.assign` appear to run as a single process with no
     `--workers`/multiprocessing option — audit each and add worker-pool parallelism
     where the per-item work is independent (most of these are pure-Python/DuckDB CPU
     loops, good multiprocessing candidates).
  3. **Overlap independent stages via `run-many` in the chain script**: rewrite
     `run_t7_chain.sh`'s strict waterfall to pair genuinely independent nodes in the same
     `run-many` invocation when their discovery sets don't conflict — e.g. next round's
     `ingest.probe`/`lang_screen.auto` can run alongside this round's `asr.transcribe`
     (disjoint catalog tables, no lock contention).
  4. **(Bigger lift) Streaming pipeline via poll loop**: because every node's discovery
     is an idempotent anti-join, downstream CPU stages (`asr.agreement` → `filter.*` →
     `g2p`) could in principle drain newly-landed rows continuously while an upstream GPU
     stage (`asr.transcribe`) is still running, instead of waiting for the entire GPU
     stage to finish first. Needs a wrapper that re-invokes `run-many` for the downstream
     nodes on an interval until the upstream stage's process exits, then a final drain
     pass. Biggest potential wall-clock win (GPU+CPU already-idle window observed was a
     large fraction of total chain time), but needs script engineering + testing to avoid
     redundant no-op invocations spamming the log.
- **Effort**: (1)+(2) are quick, low-risk, testable independently against the real
  catalog with `--limit`; (3) is a script-only change; (4) is a half-day-plus design+build.
- **Depends on**: nothing blocking; safe to pick off individually. Do (1)/(2) first since
  they're cheapest to validate.
- **Lever (2) tested live 2026-07-12 — CLI default is already the best config found,
  do not change it.** Measured 3 configs against the real T7 `filter.acoustic` backlog,
  each read via a proper steady-state sample (several deltas 40s+ after worker startup,
  not the first minute — an early reading looked like +25% and was actually just
  worker-startup transient, corrected after longer sampling):
  - `--workers 4 --threads 4` (CLI default): steady-state **~38-43/s**, ~1993% CPU
    (~20 cores), load average ~7-23 depending on what else is running. **Best of the 3.**
  - `--workers 8 --threads 3`: steady-state **~17-19/s** (worse) — fewer threads/worker
    slows each DNSMOS inference enough that 8 workers don't compensate; total CPU stayed
    flat at ~19-20 cores (same budget, split into smaller/less-efficient units).
  - `--workers 8 --threads 4`: steady-state **~11-12/s** (worst) — CPU shot up to
    ~3459% (~35 cores), `load average` hit 42/48 — classic oversubscription/thrashing,
    8 concurrent ONNX sessions contending for L3 cache/memory bandwidth. More cores used,
    less work done.
  - **Conclusion**: `filter.acoustic`'s bottleneck is not raw core count — it's
    per-worker ONNX inference efficiency, which degrades if threads-per-worker drops
    below the default, and CPU/cache contention, which appears fast if worker count
    rises without a matching drop in total nominal threads. Leave `filter.acoustic` at
    its CLI default; do not spend more time tuning this specific stage's own
    workers/threads knobs. The bigger win is still lever (3)/(4) (stage-waterfall idle
    time) — worth remembering as a general lesson before tuning any other CPU-pool node
    in this codebase (`asr.agreement`, `g2p`, etc. if multiprocessing is added there
    later): always verify with a steady-state sample, not the first 1-2 minutes.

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
Next up (2026-07-26):      T41 scope-reduced (5 speakers) -> Phase C -> Phase D
Ongoing, non-blocking:     T1 (human QA, owner-paced, code-switch focus — reclassified 2026-07-23)
Schedule into P6 proper:   T9 (depends on T1), T10 (merge design with T43's layer-3 audio
                           fingerprint — build ONE hasher, not two), T14 levers (3)+(4)
                           live-validation, T43 phase 2 (MinHash over group representatives)
Pulled by training needs:  T13
```
(2026-07-29: **T42 is DONE** — Speaker ID v2 Phase A (A4–A6), see Done section. Note this ran
independently of, and does not replace, the scope-reduced T41 measurement below — T41's
speaker_ids are now stale from A6's recluster and need re-measuring before acting on them.)
(2026-07-26: **T43 is DONE** — 47,529 duplicated segments removed, manifest 746,474 → 699,164
entries / 1,689.0h → 1,586.7h. Phase C's per-speaker/per-program hour distributions must now
be re-read from the CURRENT manifest, not from any figure quoted before this date. The
scope-reduced T41 still goes ahead of C for the same reason. T42 is unsequenced — no
dependency either way.)
(updated 2026-07-23 — T1 reclassified from Tier 1/"do now" to an ongoing, non-blocking
owner-paced item; see the "Ongoing" section above. Nothing else in this list currently
depends on it landing by any particular point. Prior update 2026-07-19 — the T23+T24
combined follow-up (filter.decide re-run + full manifest re-export) is DONE, see the
"T23+T24 follow-up" Done entry below; nothing left queued behind it. T24 (canto-hk-g2p
1.5.0→1.9.0 upgrade + phonological validation + corpus-wide reprocess) and T23
(label.suite chain-wiring) both in Done. T20/T21/T22 + the calibration_review
near-incident moved to Done 2026-07-18. T5/T6/T16/T15-remaining-chain moved to Done in
the prior 2026-07-17 update; see Done section for what actually landed and when.)

---

## Done

> Entries dated 2026-07-16 and earlier rotated out to `DECISIONS.md` (2026-07-19 cleanup pass) to keep this file to the recent working window — same rotation `PROGRESS.md` uses. Full history is in `DECISIONS.md`, chronological, nothing lost.

### T41. Speaker over-merge: the extreme tail survives threshold calibration — closed 2026-07-30 (tail confirmed genuine, not a bug)

- **Full write-up**: `DECISIONS.md` 2026-07-26 (T40, original T41 finding) through 2026-07-30
  (six dated 2026-07-30 entries: re-measurement against Phase C, first listening round on
  `spk_000658`, second round + T45 discovery via `spk_026287`, tail metric re-scoped to
  manifest-eligible segments, and rounds 3-6 of listening checks).
- **What it looked like at first**: after T40 fixed the bulk of cross-recording over-merge,
  a residual tail remained — speaker_ids spanning an implausible number of distinct
  recordings (up to 2,189 raw-segment-scope). Raising Stage 2's merge threshold (Phase C,
  0.688→0.80) cut the measured pairwise FAR by ~99× (0.99%→0.01%) but didn't shrink the tail
  at all — ruling out further threshold tuning as a fix and leaving 4 structural candidates
  on the table (cluster-size cap, targeted re-split, genuinely global Stage 2, complete
  linkage).
- **What it turned out to be**: the raw-segment recording-count metric was measuring the
  wrong population — it counted every segment under a speaker_id regardless of whether
  `filters.pass`/`tiers.tier` would ever let it into the manifest. Re-scoped to
  `manifest.py`'s actual eligibility conditions, the tail shrank from 33→22 speakers (>400
  recordings) and the max from 2,177→842. All 22 speakers in the corrected cohort were
  individually or pattern-confirmed by ear (owner listened) to be genuine prolific hosts —
  TVB `無綫新聞` anchors and SBS Cantonese news presenters correctly linked across hundreds of
  real episodes, not clustering chaining.
- **One real intruder found, already fixed as a side effect**: `spk_026287` (raw-segment
  scope, dropped out once corrected) turned out to be mostly a correctly-clustered repeated
  English NBN ad-read (T43-style, ~5,966/5,968 segments already filtered out) plus 2
  genuinely misattributed segments — confirmed a different speaker from the ad-reader via
  listening. Those 2 segments (`centroid_cosine` 0.048/0.195) were independently caught and
  excluded by [[T45]]'s `centroid_cosine < 0.20` quarantine — no separate fix needed.
- **Verdict**: no structural fix implemented or needed. The 4 candidate fixes are shelved,
  not because they're wrong in principle but because this session found no evidence of the
  problem they'd be solving, once measured correctly.
- **Depends on**: [[T40]] (fixed the bulk, motivated this entry), [[T43]] (same
  correctly-clustered-repeated-content pattern recognized in `spk_026287`), [[T45]] (fixed
  the one real defect this investigation surfaced).

### T42. Stage 1b fragments untagged recordings — done 2026-07-29 (Speaker ID v2 Phase A)

- **Full write-up**: `DECISIONS.md` 2026-07-29 "Speaker ID v2 Phase A (A4–A6)"; plan doc
  `docs/SPEAKER_ID_V2_PLAN.md`.
- **Fix**: not a Stage 1b algorithm change — took the "run diarization over the untagged
  recordings so they take path 1a instead" option this entry originally flagged as expensive.
  A4 GPU-re-diarized the 12,173-raw_id backlog (8,848 done, 89,680s, two RTX 4090s); A5 (new
  tool `pipeline/tools/backfill_segment_turns.py`) backfilled `segment_turns` for 747,597/797,406
  (93.8%) segments via time-overlap against the fresh diarization turns; A6 re-ran
  `speaker.cluster` corpus-wide (1,241,586 segs → 21,943 speakers).
- **Result**: untagged podcast episode distinct `speaker_id` p50/p90/max: **7/23/50 → 4/7/16**.
  Missed the plan's soft target (p50 1–3) by one unit; did not trigger the plan's own written
  abort condition (p50 > 5). **Owner decision 2026-07-29: accept 4 as reasonable**, proceed to
  Phase B rather than iterate further on Stage 1b/2 thresholds.
- **Open question, not chased**: full-corpus distinct `speaker_id` barely moved (21,930 →
  21,943) against the plan's expectation of a "significant" drop — plausibly two opposite
  corrections (less over-split within-recording, less over-merge across recordings via A5's new
  cannot-link-constrained groups) cancelling out, but unconfirmed — no pre-A6 snapshot existed
  to diff against. See DECISIONS.md entry for full reasoning.
- **Depends on**: nothing further. [[T41]]'s speaker_ids are now stale from this recluster —
  see that entry's 2026-07-29 update.

### T43. Repeated-boilerplate / duplicate-audio gate — new `dedup.scan` node — done 2026-07-26

- **Full write-up**: `DECISIONS.md` 2026-07-26 "T43" entry. Everything below is the original
  plan + measurement, kept verbatim because `DECISIONS.md` cites its tables and its
  "Rejected alternatives" section by name.
- **Shipped**: new node `pipeline/nodes/dedup.py` (`dedup.scan`, CPU, whole-scope recompute,
  13s over 1,241,610 segments); new `labels_dupe` sidecar + `filters.dupe_checked` /
  `filters.dupe_group_id`; `duplicate_audio` gate wired last in `filter.decide`'s cascade;
  `pipe run dedup.scan --min-recordings/--max-spread/--sources/--limit` + `run-many` adapter;
  44 new tests (`tests/test_dedup_node.py` 31, `tests/test_filter_node.py` +12,
  `tests/test_run_many.py` +1).
- **Two deviations from the plan below, both correctness rather than polish** — full rationale
  in `DECISIONS.md`:
  1. `choose_representative` prefers a copy that passes every *other* gate before ranking on
     agreement/DNSMOS/id. Without it, 892 groups would have lost their last usable copy
     (removals 47,529 → 48,421) because the kept copy failed DNSMOS and the good copies had
     already been marked non-representative. Verified post-run: **0** groups have an eligible
     member but an ineligible representative.
  2. `DECIDE_DISCOVER_SQL` needs **four** re-trigger clauses, not the one the
     `lang_label_checked`/`speaker_checked` pattern uses, because `dedup.scan` is a recompute
     rather than an append-only labeller: row lands, row *disappears* (group fell below K),
     and representative flips in either direction. The flip clauses self-clear — verified live,
     `discover_decide()` returned 0 immediately after the corpus-wide run.
- **Corpus-wide**: 69,290 groups / 199,415 member rows / 130,125 non-representative →
  **47,529** newly excluded as `duplicate_audio`. Manifest **746,474 → 699,164 entries**,
  **1,689.0h → 1,586.7h**, speakers 6,477 → 6,458, train/val 690,607/8,557. Tiers gold
  197→183, auto_gold 369,819→336,663, silver 257,926→246,147, bronze 118,532→116,171.
  `report.build` **10/10 criteria, overall=READY**. `pytest` 619/619, `catalog verify` clean.
- **Sanity check** (rollout step 4, weighted to the 2-recording band and 8–15-char texts, the
  two riskiest places): every sampled group was same-day/next-day re-broadcast news across
  different video IDs with durations matching to the centisecond; the ≥20-recording sample was
  100% boilerplate (SBS idents, app promos, recurring programme-open clips). Zero coincidental
  matches.
- **Still open, deliberately**: exact-normalized matching under-collapses groups when ASR
  renders the same utterance differently (~8 groups for one NBN ad). Phase 2 = character n-gram
  MinHash over group representatives; phase 3 = audio fingerprint, to be designed together with
  [[T10]] rather than as a second hasher. See items 8–10 below.


**Trigger**: measuring [[T41]] found that 3 of the 4 worst "over-merge" clusters are **not
clustering errors at all** — they are correctly-clustered repeated advertisements and station
identifications (SBS NBN sponsor read in Cantonese *and* English, SBS Facebook/podcast-app
ident). The clustering was right; the corpus content is wrong. `spk_000634` alone ships
**4,667 manifest-eligible copies of one NBN ad read**.

#### Measured evidence (2026-07-26, full catalog, 1,240,500 segments with `best_text`)

> Every "47,523" below is the pre-implementation estimate; the shipped run removed **47,529**.
> The 6-segment drift is the catalog moving between the measurement and the run, not a
> modelling error — the group count matched exactly (69,290). Do not chase it.

Normalized-text (`NFKC` → lowercase → strip non-word/non-CJK) cross-recording repeat groups:

| appears in ≥N recordings | groups | segments | manifest-eligible | keep-one would remove |
|---|---|---|---|---|
| **≥2** | **71,898** | **211,748** | **86,704** | **50,481** |
| ≥3 | 22,180 | 103,658 | 34,728 | 24,756 |
| ≥5 | 2,477 | 32,173 | 8,611 | 7,574 |
| ≥10 | 242 | 18,405 | 4,331 | 4,261 |
| ≥20 | 100 | 16,491 | 4,002 | 3,968 |

**Not an SBS-only problem** (≥5 recordings, segments): podcast 18,132 / **youtube 12,842** /
rthk 1,199.

**The repeats are the same audio, not re-reads** — this is what makes keep-one lossless:

| band | groups | median duration spread | <5% spread | single `speaker_id` |
|---|---|---|---|---|
| **2 rec** | **49,718** | **0.003** | **92%** | **85%** |
| 3–4 rec | 19,703 | 0.007 | 89% | 77% |
| 5–9 rec | 2,235 | 0.014 | 81% | 72% |
| 10–19 rec | 142 | 0.061 | 43% | 66% |
| ≥20 rec | 100 | 0.059 | 47% | 50% |

Duration agreeing to **0.3–0.7%** across different recordings is byte-identical audio
re-broadcast. A human re-reading the same script never lands that close.

**The 2-recording band is the SAFEST, not the riskiest** — counter-intuitive, but the
mechanism is clear: a 2-recording group is a pure re-broadcast pair, whereas the high bands
mix in boilerplate that was re-recorded or re-mixed over the years (hence their looser 0.059–
0.061 spreads). False-positive ceiling in the 2-rec band, using "duration spread > 20%" as the
proxy for *not* the same audio:

| normalized text length | groups | keep-one removes | groups with spread > 20% | at-risk removals |
|---|---|---|---|---|
| 8–15 chars | 2,678 | 942 | 1% | 9 |
| 16–25 chars | 14,776 | 7,453 | 0% | 70 |
| 26–40 chars | 15,461 | 8,623 | 0% | 36 |
| >40 chars | 16,766 | 8,703 | 0% | 32 |

**147 at-risk out of 25,725 removals = 0.57%, and that is a ceiling.** Hand-sampling 18
random 2-rec groups: all full sentences, spreads 0.00–0.06, zero coincidental matches.
Hand-sampling 12 groups from the 8–15-character band (the highest coincidence risk): 11 of 12
still identical audio.

**Minor bonus — train/val leakage.** 46 duplicate groups straddle the train/val boundary,
so **53 val segments (0.61% of the 8,684-segment val set) have their exact audio also sitting
in train**. Small, because `train_val_split()` already partitions by `speaker_id` and
duplicates usually share one — report it as hygiene, not as the headline justification.

**Two populations, both correctly handled by keep-one:**
- **3–19 recordings** — overwhelmingly re-broadcast news packages (TVB running the same story
  across morning/noon/evening bulletins). The *content* is good; the duplicate copies add zero
  phonetic diversity and are pure memorization / prosody-bias risk.
- **≥20 recordings** — 100% boilerplate in a 26-group hand check: SBS/RTHK sponsor reads,
  station idents, disclaimers, programme intros. Most high-`music_prob` ones already fail
  filters; what leaks into the manifest is the **low-music voice-over ad reads**
  (`瀏覽nbn.com.au…` at 1,067 + 491 + 381 + 317 + 194 + 176 + 152 + 149 eligible copies).

**`labels_music` alone cannot do this job.** Corpus baseline `music_prob` mean 0.089 /
median 0.052. The two jingle-backed idents score 0.785 / 0.507 — but `spk_000634`, the
cluster doing the most manifest damage, scores mean 0.282 / **median 0.078**, i.e.
indistinguishable from baseline. It is a clean voice-over with no music bed. Tightening a
music gate would miss the largest offender entirely.

**Owner decisions 2026-07-26**:
1. Policy = **keep one, drop the rest** (not drop-all).
2. **Single tier only** — `K >= 2` and `duration spread <= 0.10`, nothing else. A proposed
   second tier (drop-all for boilerplate) was measured and declined; see "Rejected
   alternatives" below so it is not re-derived.

#### Superseded reasoning — do not re-derive

An earlier pass this session recommended **K=5**, reasoning that K=3 "would sweep in
legitimate short repeated conversational phrases". Hand-sampling 22 groups from each band
falsified this: *both* bands are dominated by re-broadcast news, not conversational filler.
The duration-spread measurement then showed those re-broadcasts are identical audio, which
makes keep-one lossless at **every** K. The K=5 recommendation was wrong, and wrong for a
reason that does not survive contact with the data — do not restore it without re-measuring.

#### Why this cannot live in `filter.decide`

Every existing gate (`duration`, `snr`, `dnsmos`, `english_ratio`, `mandarin_audio`,
`speaker_purity`) is **per-segment and stateless**. "Repetition" is not a property of a
segment — it exists only in relation to other segments, in other recordings. It therefore
needs a new node plus a sidecar table, wired through the established late-arrival re-trigger
pattern, not a new threshold in an existing gate.

#### Implementation (as planned — shipped essentially verbatim; the two deviations are in the Shipped block above)

**1. Schema (`pipeline/catalog/schema.sql`)** — additive, same idiom as the existing
`ADD COLUMN IF NOT EXISTS` lines. Mind the trailing-`;`-in-a-comment trap (see CLAUDE.md).
- New table `labels_dupe`: `id VARCHAR PRIMARY KEY, dupe_group_id VARCHAR, n_recordings
  INTEGER, n_segments INTEGER, is_representative BOOLEAN, method VARCHAR, provenance VARCHAR`
  — sidecar, keyed by segment `id`, exactly like `labels_music` / `labels_overlap`.
- `filters.dupe_checked BOOLEAN` — late-arrival bookkeeping, mirrors `lang_label_checked`
  and `speaker_checked`.
- `filters.dupe_group_id VARCHAR` — stored for audit alongside the `duplicate_audio`
  `fail_reason` it produces (same convention as `centroid_cosine` / `mandarin_audio_prob`).

**2. New node `pipeline/nodes/dedup.py`**
- `DEDUP_MIN_RECORDINGS = 2` and `DEDUP_MAX_DURATION_SPREAD = 0.10` module constants
  (see "Threshold" below).
- **Duration-spread guard — this is what makes the gate mean "same audio" instead of merely
  "same text".** Compute `(max(duration) - min(duration)) / mean(duration)` over a group's
  members; if it exceeds `DEDUP_MAX_DURATION_SPREAD`, emit **no rows for that group** — the
  members are different renditions (a genuine coincidence, or the same script read twice),
  and keep-one would be discarding real diversity. Measured cost of the guard at K=2: removals
  drop 50,481 → 47,523, i.e. **6%**, in exchange for eliminating the entire not-same-audio
  tail. Cheapest correctness win in this design; do not drop it to recover the 6%.
- `normalize_text(t)` — `NFKC` → `.lower()` → `re.sub(r"[^\w一-鿿]+", "", …)`. This is the
  exact function the table above was measured with; changing it invalidates every number here.
- `dupe_group_id` = `sha1(normalized_text).hexdigest()[:12]` — a **stable content hash**, not
  a sequence number, so ids survive re-runs, partial scopes, and later re-clustering.
- **Whole-scope recompute, NOT an anti-join** — same discovery contract as `speaker.cluster`,
  and for the same reason: an existing segment's group membership changes when a *new*
  recording pushes its group over K. A bare row-existence anti-join would freeze the corpus at
  its first scan (this is the `provenance` gotcha in CLAUDE.md, in a new costume).
- `choose_representative(members)` — **must be deterministic** or re-runs thrash the manifest:
  highest `asr_agreement.agreement`, tie-break highest `filters_acoustic.dnsmos_ovrl`,
  tie-break lowest `id` lexicographically. Keep the *best* copy, not an arbitrary one.
- Only groups with `n_distinct_recordings >= min_recordings` are emitted at all; everything
  else writes no row, so `labels_dupe` stays small.
- `run_dedup_scan(*, conn=None, min_recordings=DEDUP_MIN_RECORDINGS, sources=None,
  limit=None)` — the standard `conn=None` injection contract for `run-many`; writes via
  `upsert_rows` (`INSERT OR REPLACE`), chunked like `CLUSTER_WRITE_BATCH`.

**3. `pipeline/nodes/filter.py` wiring** — an exact mirror of T9's `speaker_checked` pattern.
- `decide_row()`: new trailing params `dupe_is_representative: bool | None = None,
  dupe_present: bool = False`. New cascade branch **after** the `speaker_purity` branch (last,
  same "independent trust signal runs last" placement as T20/T22/T9):
  `elif dupe_is_representative is False: final_pass, reason = False, "duplicate_audio"`.
  `None` (never scanned) skips the gate. Output row gains `"dupe_checked": dupe_present,
  "dupe_group_id": …`.
- `DECIDE_DISCOVER_SQL`: `LEFT JOIN labels_dupe d ON ft.id = d.id`, select
  `d.is_representative, (d.id IS NOT NULL) AS dupe_present`, and add
  `OR (COALESCE(f.dupe_checked, FALSE) = FALSE AND d.id IS NOT NULL)` to the re-trigger WHERE
  clause — `dedup.scan` has no ordering guarantee relative to `filter.decide`.
  **Column order in the SELECT must match `decide_row`'s new trailing params exactly** —
  verify with `--limit 5` before any full run. `run_filter_decide()` needs no change (generic
  `decide_row(*r)` unpacking).

**4. `pipeline/cli.py`**: register `dedup.scan` with `--min-recordings`, `--sources`,
  `--limit`; add the `_run_many_adapt_*` shim if it is to be paired under `run-many`.

**5. Tests**
- `tests/test_dedup_node.py` (new): `normalize_text` collapses punctuation/width/case;
  `dupe_group_id` is stable across calls and process restarts; a group below
  `min_recordings` emits nothing; a group at exactly `min_recordings` emits; **the same
  text in N segments of ONE recording is not a duplicate group** (the invariant is
  cross-*recording*, not cross-segment — a speaker legitimately repeating themselves in one
  episode must not be gated); **a group whose duration spread exceeds
  `DEDUP_MAX_DURATION_SPREAD` emits nothing even when its recording count clears K** (the
  same-audio guard — this is the test that stops the gate from degrading back into
  same-text-only matching); a group exactly at the spread limit is kept (boundary);
  `choose_representative` picks highest agreement, then highest
  dnsmos, then lowest id, and is stable when re-run on a shuffled member list; exactly one
  member per group has `is_representative = TRUE`; `run_dedup_scan` honours `conn=None`
  and returns the standard empty-input shape.
- `tests/test_filter_node.py`: `decide_row` fails a non-representative → `duplicate_audio`;
  passes a representative; passes when `dupe_is_representative=None`; a segment already
  failing an earlier gate keeps its earlier `fail_reason` (cascade-order proof); stores
  `dupe_checked` true/false. Plus four `discover_decide()` re-trigger tests copied verbatim
  from the existing `lang_label_checked` / `speaker_checked` set, substituted for
  `labels_dupe` / `dupe_checked`.
- `tests/test_catalog.py`: the manifest-count and speaker-count baselines **will move** —
  expect to update them in the same commit, with a comment saying why (same discipline as
  T40's `BASELINE_SPEAKERS` bump).
- `tests/test_run_many.py`: add `dedup.scan` to the `conn=None` contract coverage.

**6. Rollout order**
1. Land schema + node + wiring; run new unit tests.
2. `pipe run dedup.scan --limit 200` smoke test, then `pipe run filter.decide --limit 5` to
   verify SELECT/param column alignment.
3. Full `pipe run dedup.scan` (whole-scope recompute, CPU, no audio I/O — should be minutes,
   not hours).
4. **Sanity check before the corpus-wide `filter.decide` — report numbers before
   proceeding.** Sample 30 groups at the chosen K and confirm (a) they are boilerplate or
   re-broadcast, not distinct content that merely normalizes alike, and (b) the chosen
   representative really is the best-quality copy. Abort/report if a large fraction of
   sampled groups contain acoustically *different* renditions, which would mean the
   duration-spread guard is not doing its job. Because K=2 is the aggressive end of the
   measured range, weight this sample toward the 2-recording band and toward short
   (8–15-character) texts — the two places a coincidental match is most plausible.
5. Full `pipe run filter.decide` (the `dupe_checked` re-trigger means essentially the whole
   corpus re-decides — comparable scope to T33/T34/T9's corpus-wide passes).
6. `manifest.build` → `manifest.export` → `report.build`.
7. `pipe catalog verify` + full `pytest`.
8. `DECISIONS.md` entry (with real exclusion counts) + move this entry to Done.

**7. Threshold — `DEDUP_MIN_RECORDINGS = 2` + `DEDUP_MAX_DURATION_SPREAD = 0.10`.**

| K | keep-one removes | % of the 763,375 eligible | marginal band's median duration spread |
|---|---|---|---|
| **2 (recommended)** | **50,481** → **47,523** with the guard | 6.2% | 0.003 |
| 3 | 24,756 | 3.2% | 0.007 |
| 5 | 7,574 | 1.0% | 0.014 |
| 20 | 3,968 | 0.5% | 0.059 |

K=2 was measured after an owner request and it **inverted the expected risk gradient**: the
marginal band is the tightest-matching of all (median spread 0.003, 92% under 5%, 85% single
`speaker_id`), with a 0.57% false-positive *ceiling* that the duration-spread guard then
removes. Quantity is not the binding constraint on this corpus (1,689h against a canto-tts
need far below it), so trading 6.2% of eligible segments — all of them literal duplicate
audio — for the removal of memorization/prosody-bias risk is strongly favourable.

**This is reversible.** Nothing is deleted from disk; `filters.pass` is recomputed, and
`filters.dupe_group_id` records exactly which group drove each exclusion. K can be raised and
the manifest re-exported without re-scanning. That is what justifies picking the aggressive
end of the range rather than the cautious one.

#### Rejected alternatives — measured 2026-07-26, do not re-derive

A **second tier** was proposed: on top of keep-one, *drop-all* for groups judged to be pure
boilerplate. It was measured against the single-tier baseline of 47,523 removals and
**declined by the owner**. Keep the numbers here so the idea is not re-litigated:

| proposed second tier (drop-all) | groups hit | removals beyond single-tier |
|---|---|---|
| K ≥ 5 | 2,227 | **+926 — harmful, see below** |
| K ≥ 10 | 170 | +36 |
| K ≥ 20 | 69 | +19 |
| time span ≥ 90 days | 711 | +150 |
| time span ≥ 180 days | 384 | +77 |
| time span ≥ 365 days | 95 | +17 |

Two findings from that measurement are worth keeping even though the tier was declined:

1. **`K >= 5` would have been actively harmful.** Recording count is a poor proxy for
   "boilerplate": the 5–9 band's median publication-date span is **0 days** with median
   `music_prob` 0.059 (= the corpus baseline), i.e. same-day news re-broadcast, not
   advertising. Its +926 removals are the *last remaining copy* of ~900 legitimate news
   sentences. If a boilerplate tier is ever revisited, do not use K for it.
2. **Publication-date span is the real discriminator**, and the break is at 10 recordings,
   not 5 — news is time-bound, advertising is not:

   | band | median span (days) | median `music_prob` |
   |---|---|---|
   | 2 rec | 0 | 0.058 |
   | 3–4 rec | 0 | 0.059 |
   | 5–9 rec | 0 | 0.059 |
   | 10–19 rec | **199** | **0.693** |
   | 20–49 rec | 313 | 0.788 |
   | ≥50 rec | 350 | 0.710 |

   A span rule also catches low-count boilerplate that no K rule can reach — Shopify /
   Patreon / merch / Apple-TV promos appearing in only 2–6 recordings spread 183–544 days
   apart. `raw_files.pub_date` is populated for all 15,897 rows, so this costs no new
   computation if it is ever wanted.

**Why every second tier is marginal**: the existing gates (English/other-language, music,
DNSMOS) already reject ~96% of boilerplate copies, and keep-one removes all but one of the
rest. A drop-all tier can only take that final representative — a few dozen segments. The
single tier already captures essentially all of the available benefit, which is what makes
declining the second tier the right call rather than a compromise.

**8. Known limitation — ASR variance under-collapses groups.** The single NBN ad occupies
**~8 distinct normalized-text groups** (465 / 381 / 311 / 172 / 163 / 136 / 126 … recordings
each) because the ASR renders the URL differently every time
(`瀏覽mbn.com.au` / `瀏覽www.mbn.com.au` / `瀏覽nbn.com.au` / `瀏覽嘅mbn.com.au` /
`瀏覽啊,mbn.com.au` …). Exact-normalized matching therefore keeps ~8 copies where 1 would do.
Fix is a **second pass: character n-gram MinHash + Jaccard over group representatives** —
standard LLM-corpus dedup practice. Ship exact-normalized first (it captures the mass and is
trivially auditable), then MinHash as a measured phase 2.

**9. Layer 3 — audio fingerprint.** The fully robust answer is a content hash over the audio
(Chromaprint/AcoustID, or an in-house mel-spectrogram spectral-peak hash), which collapses
every ASR variant at once and needs no text. This is **the same mechanism as [[T10]]
(content-hash linkage), one level down** (segment rather than file) — design the two together
rather than building two hashers.

**10. Caveat on the "same audio" claim.** One group (`你聽緊嘅系SBS電台廣東話節目。`,
166 recordings) has duration spread 3.19 — some groups mix a short ident with longer
utterances that happen to normalize identically. Harmless under keep-one (it keeps the
best copy), but `dupe_group_id` is *not* a strict proof of byte-identical audio, and should
not be documented as one.
> **As shipped**: that particular group is now *rejected outright* — 3.19 is far past
> `DEDUP_MAX_DURATION_SPREAD = 0.10`, so it emits no rows at all and its 166 copies all stay
> in the corpus. The caveat still stands in principle for groups *inside* the guard (10% of
> mean duration is loose enough to admit some variation), so keep treating `dupe_group_id`
> as "same utterance, near-identical length", not as a byte-identity proof.

**Sequencing** (resolved — T43 ran first, as argued here): removing the duplicated segments
shifts per-speaker and per-program hour distributions, which are exactly Phase C (diversity
rebalance)'s inputs. Actual movement was **746,474 → 699,164 entries, 1,689.0h → 1,586.7h**
(the estimate above said ~699,000 / ~1,580h). Phase C must therefore re-read its distributions
from the current manifest; every per-speaker/per-program figure quoted before 2026-07-26 is
stale by 102 hours. Same argument still puts the scope-reduced [[T41]] ahead of C.

- **Depends on**: nothing. Related: [[T41]] (which surfaced it), [[T10]] (shared hashing
  design), [[T42]].

### T40. Speaker calibration split into two spaces + cannot-link scoped to 1a — done 2026-07-26
- **What**: full write-up `DECISIONS.md` 2026-07-26 — read that, this is a summary. A
  live-catalog audit (prompted by an owner "what's the next phase?" request, with Tier 1/2
  empty and the DAG fully drained) found cross-recording **over-merge**, which T39 Phase 2
  had never measured at all. Root cause: T39 froze ONE constant (0.55) measured on
  segment-to-segment cosine, then applied it to both Stage 1b (segment space — correct) and
  Stage 2 (pooled-group-centroid space — a different curve). Re-measured at both levels, 0.55
  was simultaneously **too strict** for 1b (FRR 10.70%) and **8.5× too loose** for Stage 2
  (FAR 8.57% against the plan doc's own stated ~1% purity-biased intent, with the bias
  inverted). Second defect: cannot-link was binding path-1b splits, which are clustering
  output rather than diarization evidence — circular, and it made those splits permanent.
- **Shipped**: calibration **v1 → v2** (`stage1_split_cosine=0.459` + `stage2_merge_cosine=0.688`
  replacing `stage_merge_cosine=0.55`); cannot-link scoped to path-1a groups only;
  `--stage1-threshold`/`--stage2-threshold` CLI; probe promoted to
  `pipeline/tools/speaker_calibration_probe.py` (plan doc §10 asked for this); 7 new
  regression tests. `docs/SPEAKER_RECLUSTER_PLAN.md` §3 marked SUPERSEDED in place.
- **Corpus-wide**: 1,241,586 segs → 100,028 groups (was 117,902) → 21,930 speakers (was
  17,000). Manifest-eligible speakers 5,458 → 6,477. Entries/hours unchanged (746,474 /
  1,689.0h). Speakers hiding a whole sub-program below the same-speaker bar **68 → 2**;
  intruder signature 181 → 59; eligible singletons 42.9% → 31.7%; merge error held at
  **0/2,226**. `pytest` 575/575, `catalog verify` 17/17.
- **Not fixed, tracked as [[T41]] and [[T42]]**: the extreme over-merge tail (22 speakers
  still span >500 recordings, max 2,189 — average-linkage chaining, which a threshold cannot
  reach) and Stage 1b's residual fragmentation of untagged recordings (median 7 distinct
  speaker_ids per untagged episode). AS-Norm re-measured (EER 1.95% → 1.48%) and deferred a
  second time. The "261 single-tag recordings → ratio 1.000" figure is **structural, not
  evidence** — those recordings are 100% tagged.

### T39. Speaker re-clustering — two-stage rewrite, corpus-wide — done 2026-07-25
- **What**: full plan `docs/SPEAKER_RECLUSTER_PLAN.md`; full write-up `DECISIONS.md`
  2026-07-25 "T39 Phase 2" entry — read that for the complete story, this is a summary.
  Phase 1 (recording linkage) done earlier the same day. Phase 2 replaced
  `cluster_embeddings()`'s single-stage per-source flat clustering (measured 6.9x
  over-split root cause) with two-stage clustering: `stage1_within_recording()` +
  `pooled_centroids()` + `stage2_global_link()` in `pipeline/nodes/speaker.py`, frozen
  `metadata/labels/speaker_calibration.json` (v1, `stage_merge_cosine=0.55`).
- **Two real bugs found and fixed before/during rollout** (both now regression-tested):
  (1) average-linkage dilution let the cannot-link constraint get silently violated once
  enough other low-distance points joined a cluster (measured live: 65/596 rthk
  recordings) — fixed with `_enforce_cannot_link()`, a deterministic post-process pass;
  (2) the real corpus produced 117,902 Stage-1 groups (2.7x the plan's ~44k estimate),
  OOM-killing the naive single-pass Stage 2 (confirmed via `dmesg`, ~252GB RSS on a
  251GB host) — implemented the plan's own per-source-then-cross-source fallback
  (`STAGE2_MAX_GROUPS_EXACT=90,000`), and while building it found the cross-source pass
  needs each per-source cluster's FULL recording_key set (not a placeholder) to keep the
  constraint transitive through the rollup — caught by hand-tracing before it ever hit
  real data.
- **Corpus-wide run**: 1,241,586 segments → 117,902 groups → 17,000 raw speakers (was
  14,330). Manifest-eligible speakers (the number canto-tts actually consumes):
  **11,419 → 5,458 (52% reduction)**. Over-split on the 38 known single-speaker files:
  205→71 distinct `speaker_id` (5.39x→1.87x) — a large improvement but **short of the
  plan's stated ≤1.2x target**, documented rather than silently claimed met; two
  plausible unquantified contributors noted in the DECISIONS.md entry. Merge error held
  at 0/2,226 recordings both before and after.
- **Verify**: `manifest.export`/`report.build` re-run (746,474 entries/1,689.0h unchanged,
  10/10 acceptance criteria PASS), `pipe catalog verify` 17/17 PASS, full `pytest`
  568/568 passed, `test_manifest_build_matches_expected_corpus_totals`'s
  `BASELINE_SPEAKERS` updated 11419→5458.
- **Not done**: canto-tts must re-consume the new manifest/`speaker_id`/`ref_audio` in
  full (every value changed). Residual 1.87x over-split not further isolated or re-tuned.
  `corpus.duckdb.pre_t39_phase2_pilot_backup` (5.4GB) not yet deleted.

### T9. Speaker-centroid cosine pruning — mechanism built, gating deferred — done 2026-07-25
- **What**: owner approved implementing at the literature-standard threshold (cosine <
  0.75 pruned) now rather than waiting further on thin T1 ground truth, conditional on a
  cheap pre-rollout sanity check against the existing (17 `not_single_speaker`-flagged,
  198 `verified`) ground truth.
- **Built**: `speakers.centroid_cosine` (per-segment cosine to its own cluster centroid,
  computed uniformly for both `cluster_embeddings()` paths in `pipeline/nodes/speaker.py`)
  + `filter.decide` plumbing (`filters.speaker_checked`/`centroid_cosine` audit columns,
  `DECIDE_DISCOVER_SQL` LEFT JOIN `speakers` with the same late-arrival re-trigger pattern
  as T20/T22's `lang_label_checked`).
- **Sanity check FAILED**: after a corpus-wide `speaker.cluster` recompute (1,241,586
  segments, 108s), 0.75 caught only 4/17 (23.5%) known-bad segments and would have
  falsely excluded 12/198 (6.1%) known-good ones — the two populations don't separate at
  that cut point for this embedding/clustering setup. Full numbers and a plausible
  contributing-factor hypothesis (100% of the corpus goes through the large-N
  sample-then-assign approximate clustering path) in DECISIONS.md 2026-07-25.
- **Result**: gate NOT activated — `decide_row()`'s `speaker_purity` branch was reverted
  (confirmed 0 segments excluded via it). `centroid_cosine` stays computed corpus-wide and
  stored (informational/audit only) for a future real calibration once T1 grows. No impact
  on manifest/report — corpus counts unchanged. 540/540 pytest passed, catalog verify
  17/17 PASS.
- **Next time this is revisited**: needs either (a) a substantially larger T1 ground-truth
  sample to find a real separating threshold (current n=17 known-bad is too small), or (b)
  investigating whether exact (non-approximate) clustering gives a cleaner cosine signal
  than the sample-then-assign path every source in this corpus currently uses.
- **2026-07-25 addendum (external best-practice research, no code change)**: two findings
  that refine (a)/(b) above rather than replace them. **(c) Likely root cause — no score
  normalization.** Speaker-verification literature is consistent that raw cosine on
  ECAPA-TDNN embeddings is poorly calibrated on its own; production systems apply AS-Norm
  (adaptive symmetric score normalization against a cohort) or a PLDA back-end before
  picking an operating threshold, and pick that threshold from the corpus's own
  genuine/impostor score distribution (EER point), never a borrowed constant — which is
  exactly why an imported "literature-standard 0.75" failed the sanity check here: it was
  never fit to this embedding+clustering setup. **(d) This gate was never really "single
  speaker per segment"** — that's a structural guarantee from `segment.diarize` +
  `segment.vad_cut` (Hard Constraint 5), matching how Emilia/WenetSpeech4TTS's published
  pipelines get single-speaker segments (upstream diarization, not a post-hoc embedding
  purity filter). `centroid_cosine` actually measures a different thing — cross-recording
  speaker_id clustering correctness (did this segment get grouped into the right person's
  bucket) — so any future recalibration should be framed and reported as an ID-linking
  quality metric, not a single-speaker-segment metric. **(e) The lever to grow (a) already
  exists and is idle**: `calibrate serve`'s `speaker_ref_segment()` / "Wrong speaker ID"
  cross-check (added 2026-07-24, commit `42f91fa`) is the right tool to generate real
  genuine/impostor trial pairs, but only 1 `wrong_speaker_id` flag exists across 499
  reviewed rows as of today — it's essentially unused. Before any recalibration attempt,
  deliberately queue/prioritize samples for this cross-check (not just text verification)
  to build a trial set large enough to locate a real EER point.

### T38. manifest.build: speaker_id source switched to `speakers` cluster table + `ref_audio` field — done 2026-07-25
- **What**: canto-tts (sibling repo) sent a normalization proposal asking for one of (a)
  guarantee `.embed.npy` sidecar as a stable contract, (b) add `speaker_conf` field, or
  (c) emit `ref_audio` directly — their own ECAPA-embedding-based reference-audio pairing
  was flagged as fragile/duplicative. Investigation found the real root cause:
  `manifest.build` was still reading the legacy `segments.speaker_id` column (P0-import
  only, 40.9% `_unk` fallback) instead of the corpus-wide `speakers` cluster table, which
  reached 100% coverage across all 3 sources as of T9's full recompute the same day.
- **Decision**: replace the speaker_id source directly (breaking change to every segment's
  speaker_id string — do not hard-code values downstream); emit `ref_audio` as another
  same-speaker segment's `audio_path` via a new deterministic ring-pairing post-step
  (`_assign_ref_audio()`); did NOT adopt the sidecar-contract option (a) — found it's
  already less robust than the DB-native `speaker_embeddings.embedding` column that
  already exists. Full investigation + rationale in `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md`.
- **Result** (full corpus re-export + verify): `_unk` rate 40.9% → 0.003%, n_speakers
  8,718 → 11,419, `ref_audio` covers 99.71% of entries. count/hours/tier distribution
  unchanged. `pipe catalog verify` 17/17 PASS, `report.build` 10/10 criteria PASS
  (READY), full pytest 545/545 (1 baseline constant updated:
  `test_manifest_build_matches_expected_corpus_totals`'s `BASELINE_SPEAKERS`).
- **Depends on**: T9's corpus-wide `speaker.cluster` recompute (same day) — this was the
  gap-closer that made the switch safe.

### T37. Remove `text_verified` as an Acceptance Criteria gate — done 2026-07-24
- **What**: owner asked directly to remove the `text_verified = 0.0% (require 100%)` row
  from the Acceptance Criteria and update documentation accordingly. This formalizes what
  the code already treated as true — `manifest.py` has long noted "text_verified is
  tracked but not yet enforced", and the `tier.assign` verification-confidence system
  (`gold`/`auto_gold`/`silver`/`bronze`) was specifically built as a statistical
  substitute for exhaustive human review; T1 above was already reclassified 2026-07-23 as
  owner-paced/ongoing, not a blocker. Full rationale + change list in DECISIONS.md
  2026-07-24 T37.
- **Changed**: `CLAUDE.md` Acceptance Criteria table (row removed + explanatory note);
  `pipeline/nodes/report.py` (`ACCEPT`/`generate_report()` no longer compute a
  `text_verified` PASS/FAIL, docstring counts updated 12→11/11→10; the Summary-table
  `text_verified %` stays, informational only); `docs/QUALITY_SPEC.md` (Hard Gates table,
  §4 "Final gate" paragraph, filter-order step 0, Acceptance Thresholds table);
  `docs/MANIFEST_SCHEMA.md` (`text_verified` field constraint, `asr_agreement` field's
  gate note, validation-script example); `tests/test_report.py` (both
  `len(criteria) == 11` assertions → `== 10`).
- **Verify**: `pytest tests/test_report.py` 15/15 passed; full suite + `catalog verify`
  re-run same session (see below). `pipe run report.build` re-run — **10/10 remaining
  criteria now PASS, overall flips to READY FOR TRAINING** (746,474 entries / 1689.0h /
  8,718 speakers, unchanged — no catalog data touched, report-logic-only change).

### T33. Corpus-wide Simplified→Traditional-HK backfill for `asr_results`/`asr_agreement`/`tiers` — done 2026-07-23
- **What**: owner asked "please backfill all the corpus" — full corpus-wide fix for the
  Simplified-Chinese contamination found the same session (originally scoped, before this
  ran, as ~194k `best_text` rows / 15.6% — the real scope at the raw-candidate level turned
  out over 2× larger, see below). Script: `backfill_t32.py` (scratchpad), full
  backup→bulk-UPDATE→verify discipline — file-level `corpus.duckdb` copy taken before any
  writes (5.5GB, kept for now, not yet deleted — see Residual finding below).
- **Step 1 (raw fix)**: scanned 2,483,216 active-model (`qwen3_asr`+`sense_voice`)
  `asr_results` rows; **830,261 rows (33.4%) contained Simplified characters** (detector:
  `OpenCC('s2t')`), all reconverted via `OpenCC('s2hk')`. 646,138 distinct affected segment
  ids. Row-level pre-image backed up to `asr_results_before.jsonl` before the UPDATE.
  Took 4283s — DuckDB is columnar, so 830k individual row UPDATEs is inherently the slow
  part of this script.
- **Step 2-3 (gold, 59 ids)**: `text_verified=True` rows never had their reviewer-approved
  text touched — only `asr_agreement.best_text` was script-normalized to Traditional HK in
  place. `tiers`/`text_verified` untouched, same precedent as the 2026-07-10 whisper_v3
  backfill ("text_verified deliberately never touched").
- **Step 4 (non-gold, 646,079 ids)**: `asr_agreement` (best_text + agreement) recomputed
  from the now-fixed `asr_results` via the real `compute_agreement_row()`; `tiers` rows
  with `provenance='tier_assign'` recomputed via the real `assign_tier()`.
  **430,354 ids (66.6%) shifted tier** — 429,835 upgrades vs. only 519 downgrades:
  `excluded→silver` 134,477 · `bronze→silver` 120,005 · `excluded→bronze` 107,190 ·
  `bronze→auto_gold` 39,720 · `excluded→auto_gold` 24,097 · `silver→auto_gold` 4,346 ·
  (small downgrade tail: `silver→bronze` 331, `bronze→excluded` 94, `auto_gold→silver` 92,
  `auto_gold→bronze` 1, `silver→excluded` 1). **265,764 segments moved out of `excluded`**
  — confirms the tier-assignment confound flagged when this was scoped: Simplified-vs-
  Traditional character mismatch between the two active models was silently deflating
  cross-model agreement scores this whole time, wrongly excluding/downgrading segments
  whose actual transcription content was fine. Total elapsed 4622.5s (~77 min).
- **Residual finding (important, read before deleting the backup)**: post-backfill
  verification using the *same* `s2t` detector the backfill used to find affected rows
  found 91,452 "residual" `best_text` rows — but sampling 20/20 showed **100% false
  positive**: `s2t` "corrects" characters that are already valid HK-Traditional (台/戶/搵/
  税/才) into non-HK generic-Traditional variants (臺/户/揾/稅/纔) that `s2hk` (the actual
  fixer, and the pipeline's actual runtime conversion) correctly leaves alone — `s2t` is
  the wrong tool to use as a detector against HK-targeted text. Re-checking with `s2hk`
  itself as a self-consistent detector found a much smaller **true residual: 4,434/
  1,241,610 (0.36%) in `best_text`, 9,284/2,483,216 (0.37%) in raw `asr_results`** — but
  even part of *this* tail is inflated by a genuine **OpenCC non-idempotency quirk**:
  `s2hk.convert()` is not a stable projection — applying it to text that is already correct
  HK Traditional can flip specific phrases back into Simplified via a phrase-dictionary
  lookup (confirmed live: id `6f480dd2a824`'s current `best_text` already correctly reads
  肥皂**劇**, but re-running `s2hk.convert()` on that exact already-correct string turns it
  into 肥皂**剧** — a bug in OpenCC's own s2hk phrase table, not a pipeline defect).
  **Do not run a further blind bulk `s2hk` pass on this tail** — it risks *introducing*
  new contamination into already-correct text via this same quirk; treat the ~0.3–0.4%
  remainder as accepted residual noise unless/until a sample-verified (not blind-bulk)
  approach is built.
- **Verify**: main backfill script exited 0; tier-shift direction and magnitude checked
  against `non_gold_before.json` pre-image; 20-sample manual diff review of the s2t-flagged
  "residual" confirmed false-positive theory; live diff of one s2hk-flagged "residual"
  confirmed the OpenCC non-idempotency theory. Full `pytest`/`catalog verify` not re-run
  this session (no code changed, only data) — recommend running both next session as a
  sanity check before deleting the 5.5GB backup.
- **Follow-up (2026-07-24, closed)**: `manifest.export`+`report.build` re-run together
  with T34 below — see that entry for the combined post-both-backfills numbers. Full
  `pytest` (529 passed) + `catalog verify` (17/17 PASS) also re-run then. Still open:
  `corpus.duckdb.pre_t32_backup` (5.5GB, scratchpad) not yet deleted; DECISIONS.md dated
  entry for T33/T34 not yet written.

### T34. English-case + full-width-Latin normalization for `char_agreement()` — done 2026-07-24
- **What**: owner follow-up to T33 — "we should also normal[ize] english and punctuation
  mark to make sure both asr output are consistent, please check and advise." Checked:
  punctuation was already handled (Issue #20, 2026-07-13, `_normalize_for_agreement()`
  strips all Unicode punctuation before comparing). Found a real, previously-unnoticed
  second instance of the same bug class T33 fixed: `sense_voice` (CTC) consistently
  lowercases English spans (e.g. `"it gave me confidence to speak english"`) while
  `qwen3_asr` (AR/LM) properly-cases the identical content (`"It gave me confidence to
  speak English."`) — pure `SequenceMatcher` char comparison sees these as disagreeing,
  deflating agreement on encoding alone, same mechanism as the Simplified/Traditional
  issue. Also found a rare full-width-Latin-letter ASR artifact (e.g. "CＮ").
- **Fix**: `_normalize_for_agreement()` (`pipeline/nodes/asr.py`) now does
  `unicodedata.normalize("NFKC", text).lower()` before the existing punctuation-strip +
  digit-fold — NFKC folds full-width Latin/digits to standard ASCII, `.lower()` folds
  case. Comparison-only, same as the existing digit-folding — never touches stored
  `asr_agreement.best_text`/manifest text. 2 new tests added
  (`test_char_agreement_ignores_english_case_mismatch`,
  `test_char_agreement_folds_fullwidth_latin_letters`), `test_asr_node.py` 58/58 passed.
- **Backfill**: ran a read-only dry-run first to size impact before committing to a
  corpus-wide write (owner precedent from T33: confirm scope first) — projected 124,088
  agreement changes / 43,029 tier shifts across 1,241,412 non-gold ids (198 gold ids
  excluded from scope, same `text_verified` precedent as T33). Owner said "please
  proceed" — ran for real (`backfill_t34.py`, full-file `corpus.duckdb` backup taken
  first): **actual results matched the dry-run exactly** — 124,088 agreement value
  changes, **43,029 tier shifts (42,947 up / 82 down)**:
  `bronze→silver` 23,999 · `excluded→bronze` 9,141 · `silver→auto_gold` 8,204 ·
  `bronze→auto_gold` 951 · `excluded→silver` 638 · `excluded→auto_gold` 14 · (down:
  `bronze→excluded` 59, `silver→bronze` 18, `silver→excluded` 5). Took 120.4s (much
  faster than T33's 4622.5s — this backfill only recomputes+upserts, no 830k-row
  individual-`UPDATE` step).
- **Post-backfill (combined T33+T34) manifest rebuild**: `manifest.export` re-run —
  **594,010 → 741,824 entries (+147,814), 1,328.6h → 1,680.2h, 8,682 → 8,705 speakers**
  (gold=197 auto_gold=351,491 silver=256,852 bronze=133,284). `report.build` re-run,
  `DATASET_REPORT.md` regenerated — 10/11 acceptance criteria PASS (only `text_verified`
  fails, expected — that criterion requires `--min-tier gold` scoping per CLAUDE.md).
  Updated `tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals`'s
  hardcoded baseline to the new verified totals (was stale from ordinary drift already;
  its own docstring requires updating only after an intentional, verified
  `manifest.export` re-run — this was one). Full suite 529/529 passed, `catalog verify`
  17/17 PASS.
- **Follow-up (same session)**: both scratchpad backup files deleted after verification;
  DECISIONS.md dated entry for T33+T34 combined written; all committed (`42f91fa`).

### T35. Whitespace normalization for `char_agreement()` — done 2026-07-24
- **What**: owner spotted a live example (segment `71d2807c1236`) where English still
  looked inconsistent after T34's case fix — `qwen3_asr` "...睇唔出X有咩唔舒服。" vs
  `sense_voice` "...睇唔出 x 有咩唔舒服。". Diagnosed: `sense_voice` (CTC) systematically
  pads a space around English/code-switch spans that `qwen3_asr` (AR) never inserts.
  `_normalize_for_agreement()` folded case (T34) but never stripped whitespace, so the
  extra space chars still deflated `SequenceMatcher` agreement — same bug class as
  T33/T34, third instance. Separately confirmed (owner asked "should x/X always be one
  case?") that the *stored* `best_text`/manifest text does NOT need forced case
  normalization: `compute_agreement_row()`'s tie-break (`ORDER BY r.model` + `max()`
  keeps first-on-tie) already deterministically prefers `qwen3_asr`'s properly-cased
  text whenever both models report the nominal 1.0 confidence (empirically verified:
  1,554 uppercase vs. 38 lowercase isolated "X"/"x" in `best_text`, ~97.6% already
  consistent) — case carries real orthographic info (e.g. "WhatsApp", "CNN") and
  pronunciation doesn't depend on it, so forcing uniform case would only destroy
  information for no training benefit. No fix needed there.
- **Fix**: `_normalize_for_agreement()` (`pipeline/nodes/asr.py`) now also strips all
  whitespace (`"".join(text.split())`) after the existing NFKC-fold/lowercase/
  punctuation-strip/digit-fold. Comparison-only — never touches stored
  `asr_agreement.best_text`/manifest text. 1 new test added
  (`test_char_agreement_ignores_whitespace_around_english`), `test_asr_node.py` 59/59
  passed.
- **Backfill**: read-only dry-run first (same T33/T34 precedent) — projected 232,626
  agreement changes / ~65,922 naive-bucket shifts across 1,241,610 active-model pairs.
  Owner said "ok please proceed" — ran for real (`backfill_t35.py`, full-file
  `corpus.duckdb` backup taken first, deleted after verification): **232,590 agreement
  value changes, 51,148 real tier shifts (50,783 up / 365 down)** via the actual
  `assign_tier()` (dry-run's naive bucket heuristic over-estimated since it didn't
  apply the real DNSMOS auto_gold gate): `bronze→silver` 24,399 · `silver→auto_gold`
  17,825 · `excluded→bronze` 6,511 · `excluded→silver` 1,287 · `bronze→auto_gold` 727 ·
  `excluded→auto_gold` 34 (down: `silver→bronze` 226, `bronze→excluded` 125,
  `silver→excluded` 10, `auto_gold→silver` 4). 198 gold ids excluded from scope (same
  `text_verified` precedent). Took 118.8s.
- **Post-backfill manifest rebuild**: `manifest.export` re-run — **741,824 → 746,474
  entries (+4,650), 1,680.2h → 1,689.0h, 8,705 → 8,718 speakers** (gold=197
  auto_gold=369,819 silver=257,926 bronze=118,532). `report.build` re-run,
  `DATASET_REPORT.md` regenerated — 10/11 acceptance criteria PASS (only
  `text_verified` fails, expected). Updated
  `tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals`'s
  baseline to the new verified totals. Full suite 530/530 passed, `catalog verify`
  17/17 PASS. Spot-checked the original example: agreement 0.95 → 1.0, `best_text`
  unchanged ("X" uppercase preserved).

### T36. Upgrade `canto-hk-g2p` 2.3.0 → 2.4.2 (唔/滴 tone fix + currency-counter parsing + 離合詞 compounds) + corpus-wide g2p reprocess — done 2026-07-24
- **What**: owner had already updated the upstream `~/Documents/canto-g2p` source repo
  to v2.4.2 (HEAD `e810d51`, tag match, clean tree) — three genuine content fixes since
  v2.3.0: v2.4.0 resolves 離合詞/separable-verb-object compounds split by aspect markers,
  v2.4.1 reads postfix currency counters (蚊/圓/元/毫/仙) as cardinal not year, v2.4.2
  corrects 唔/滴 mis-tagged tone entries via `oral_hk.tsv`. Same "genuine content fix →
  immediate corpus-wide reprocess" treatment as T32.
- **Install**: `maturin build --release -m Cargo.toml` in the source repo →
  `canto_hk_g2p-2.4.2-cp38-abi3-manylinux_2_34_x86_64.whl`, then `uv pip install <wheel>
  --force-reinstall` into the pipeline `.venv` (a real wheel install this time, not the
  usual `-e` editable install — no functional difference). Verified
  `canto_hk_g2p.__version__ == "2.4.2"`.
- **Reprocess**: retagged 763,375 `g2p` rows (`provenance='g2p_node_stale_v2.3.0'`),
  `pipe run g2p` reconverted all 763,375 in 244s (~3,128/s), 763,347 accepted (100.0%
  accept rate, `run_id=g2p_c15a9609b06a`). `manifest.build`/`manifest.export`/
  `report.build` re-run — **746,474 entries / 1689.0h / 8,718 speakers, unchanged** from
  pre-upgrade (gold=197 auto_gold=369,819 silver=257,926 bronze=118,532) — expected, this
  class of fix changes jyutping text content not gate eligibility.
- **Verify**: `pipe catalog verify` 17/17 PASS before and after. Full `pytest` suite
  530/530 passed. Spot-checked `唔` resolution (`m4`, correct) across 5 sampled real
  segments. No `test_catalog.py` baseline update needed (totals identical to T35's).
- **Also delivered this session**: per-tier hour breakdown (gold 0.4h/auto_gold 858.5h/
  silver 578.0h/bronze 252.1h) and a manifest-readiness check — 10/11 acceptance criteria
  PASS, sole FAIL is `text_verified` (structural, unrelated to this upgrade, see T1
  above). See DECISIONS.md 2026-07-24 T36 for full figures.

### T32. Upgrade `canto-hk-g2p` 2.1.0 → 2.3.0 (segmentation-shadow pruning fix) + corpus-wide g2p reprocess — done 2026-07-22
- **What**: owner reported v2.3.0 released. Reinstalled (`uv pip install -e ~/Documents/canto-g2p`,
  refreshing stale 2.1.0 dist-info metadata — the editable `.so` had actually already been
  rebuilt at v2.3.0 HEAD, which is why `test_candidate_preview_unambiguous_text_returns_empty_list`
  was already failing before this task started). v2.3.0 prunes 79,610 purely-compositional
  segmentation-dict entries (e.g. 我瞓/早瞓) that used to greedily shadow real compounds
  mid-string — fixes the previously-flagged 瞓覺 ("to sleep") mis-resolution bug (was
  resolving as gok3 "to feel" instead of gaau3). See DECISIONS.md 2026-07-22 for the full
  writeup, code fallout, and current tier audio-hour distribution.
- **Reprocess**: 768,663 `g2p` rows retagged stale, 737,375 reconverted (318s, ~2,320/s,
  99.996% accept rate unchanged), `manifest.build`/`manifest.export` re-run (594,006
  entries / 1328.6h / 8,682 speakers — unchanged, this fix changes text content not
  eligibility). `label.store` NOT re-run (no g2p dependency).
- **Verify**: `tests/test_g2p_node.py` 27/27 (fixed the stale-unambiguous fixture, added a
  瞓覺 regression guard). Full suite 519 passed / 1 pre-existing unrelated failure
  (`test_manifest_build_matches_expected_corpus_totals` stale baseline, already tracked
  separately in this file). `pipe catalog verify` 17/17 PASS. Spot-checked 10/10 sampled
  `瞓覺`-containing segments (885 total in corpus) now resolve `fan3 gaau3` correctly.

### T30. Add `g2p.jyutping_cs` — code-switch-aware Jyutping (English/punct kept inline) — done 2026-07-20
- **What**: proposed by a downstream consumer (canto-tts, sibling repo) after the T29 g2p
  2.1.0 upgrade surfaced a real drift risk — canto-tts's `convert_corpus_to_moss.py`
  re-implements "text -> Jyutping" itself (via `canto_hk_g2p.Pipeline.convert()`) instead
  of using this node's `jyutping` column, purely because `jyutping` drops English/punct
  tokens entirely and canto-tts needs them kept inline for code-switch alignment. That
  duplication meant canto-tts's own `canto-hk-g2p` install could (and did) silently drift
  out of sync with this node's, with no `provenance`-based reprocess tracking on their
  side. `jyutping_cs` closes the gap: same Cantonese-token conversion as `jyutping`, but
  via `.convert()` instead of `.convert_detailed()` + `lang == "yue"` filtering, so
  canto-tts (and any other code-switch-aware consumer) can drop its own G2P call entirely
  and just read this field.
- **`pipeline/catalog/schema.sql`**: additive `ALTER TABLE g2p ADD COLUMN IF NOT EXISTS
  jyutping_cs TEXT` — same pattern as `valid_fraction`/`provenance`.
- **`pipeline/nodes/g2p.py`**: `_convert_codeswitch()` + `text_to_jyutping_codeswitch()`
  (mirrors `_convert_for_moss()`/`text_to_jyutping()`); `g2p_one()` now returns
  `{jyutping, valid_fraction, jyutping_cs}` — `jyutping_cs` is computed independently and
  is **not** part of the `valid_fraction`/accept-reject gate (it intentionally contains
  non-Jyutping tokens, so `JYUTPING_TOKEN`/`_is_valid_token()` don't apply to it — the
  existing `jyutping` field remains Hard Constraint 8's gate, untouched).
- **`pipeline/nodes/manifest.py`**: `MANIFEST_DISCOVER_SQL` + `build_entry()` thread
  `jyutping_cs` through to `metadata/manifest.jsonl` as a new (non-breaking, additive)
  key.
- **Docs**: `docs/MANIFEST_SCHEMA.md` new `jyutping_cs` section (+ corrected a stale claim
  that `jyutping` "passes English through unchanged" — it doesn't, `jyutping_cs` is the
  field that does); `CLAUDE.md` manifest schema quick-reference updated.
- **Tests**: `tests/test_g2p_node.py` (`text_to_jyutping_codeswitch()` cases +
  `g2p_one()` cases updated for the 3rd key), `tests/test_manifest_node.py` (`_row()`
  fixture tuple shape + `build_entry()` assertion). Full suite 478 passed / 2 failed —
  both pre-existing/unrelated: `test_manifest_build_matches_expected_corpus_totals`
  (known baseline-drift, same as T29's note) and
  `test_orchestrator.py::test_label_music_kill_resume_no_duplicates` (passed in isolation
  on rerun, environmental flake).
- **Corpus-wide backfill**: reset `provenance` on all 763,375 `filters.pass = TRUE` rows
  previously converted under `provenance = 'g2p_node'` (i.e. every manifest-input-eligible
  row, broader than manifest's final 594,006 — `filters.pass = TRUE` alone doesn't apply
  every downstream gate) so `jyutping_cs` gets backfilled for the whole corpus in one
  pass rather than lazily. Ran via `pipe run g2p` in the background
  (`g2p_jyutping_cs_backfill_2026_07_20` temporary provenance marker, overwritten back to
  `'g2p_node'` by the node's own upsert on completion — see T29 for why this leaves no
  non-standard state behind). Actual rate 2,679/s (much faster than the ~140/s seen on
  T29's small 961-row run, which was dominated by fixed per-run overhead, not per-row
  cost) — 763,375/763,375 converted in 285s, 763,347 accepted (99.997%, matching the
  existing `jyutping`/`valid_fraction` gate; 28 rows below 0.80 as expected, same
  acceptance semantics as before). Re-ran `manifest.export`: 594,006 entries (unchanged
  count) all now carrying `jyutping_cs` — verified 0/594,006 entries missing the field in
  `metadata/manifest.jsonl`, and spot-checked a code-switch segment (`Tesla`/`Google`/
  `wear OS` inline) came out correctly positioned.

### T29. Upgrade `canto-hk-g2p` 2.0.0 → 2.1.0 (借音字 phonetic-loan alias layer) — done 2026-07-19
- **What**: upstream v2.1.0 (now on PyPI) adds a hand-curated alias table
  (`data/variant_words.tsv`, ~20 entries) that corrects common sound-borrowing
  miswritings — e.g. `訓覺` used to resolve to `訓`'s own native reading `fan3 gok3`
  instead of the intended `瞓覺` reading `fan3 gaau3`. Purely additive: new
  `source="variant_alias"` tag on the existing 5-tuple shape, no unpack changes.
- **Reinstalled** `uv pip install -e ~/Documents/canto-g2p` to refresh the dist-info
  version metadata (was stale at 2.0.0 even though the compiled extension had already
  moved — same drift pattern as T26).
- **`pipeline/nodes/g2p.py`**: docstring-only change (new dated upgrade note); no code
  change needed — `_convert_for_moss()`'s starred unpack and `candidate_preview()`'s
  generic `source` passthrough already handle any new source-tag value.
- **Verified**: `text_to_jyutping("訓覺")` now returns `"fan3 gaau3"` (was `"fan3 gok3"`
  under 2.0.0); `convert_candidates("訓覺")` confirms `source="variant_alias"`. Full
  suite 476 passed / 1 failed — the 1 failure
  (`test_manifest_build_matches_expected_corpus_totals`, off by 4 rows against its
  live-catalog baseline) is the known baseline-drift pattern, unrelated to this
  upgrade (no g2p rows were reprocessed this round; see "Not done" below).
- **Follow-up done same day (2026-07-20)**: corpus-wide reprocess + manifest re-export
  completed. Scanned `asr_agreement.best_text` for all 17 `variant_words.tsv` entries;
  found 961 manifest-eligible (`filters.pass = TRUE`) segments already converted under
  `provenance = 'g2p_node'` that contain one — 894 of them `緊係` alone. Reset those
  961 rows' `provenance` to a temporary marker (`g2p_variant_alias_reprocess_2026_07_20`)
  so `g2p` node's anti-join discovery would pick them up again; ran `pipe run g2p`
  (961/961 converted, 100% accept, `provenance` overwritten back to the standard
  `'g2p_node'` by the node's own upsert — no non-standard state left behind).
  Sampled the flipped `緊係` rows for a segmentation-collision risk (the alias fires on
  any `緊係` 2-char match, but `講緊係` sentences are usually the unrelated `講緊`
  aspect-marker + `係` copula, not the idiom) — confirmed the segmenter's longest-match
  correctly prefers `講緊` as its own dictionary word first, so the alias only actually
  fired for genuine `梗係`-meaning usages in a 15-sample spot check. Then ran
  `pipe run manifest.export`: 594,006 entries / 1,328.6h / 8,682 speakers (count
  effectively unchanged, only jyutping content updated) — verified 1,133 `gang2 hai6`
  readings now present in `metadata/manifest.jsonl`, including former `緊係`
  mis-readings.
- **Not done**: the other ~16 lower-frequency alias words (訓覺/岩岩/林住/禁掣/etc.)
  had 0 hits each in the manifest-eligible scope this round except 果度(5)/係度(58)/
  念住(2)/令女(2) — those were included in the same 961-row reset above, so nothing
  further queued here.

### T27. Surface polyphone-candidate ambiguity in `pipe calibrate serve`'s live preview — done 2026-07-19
- **What**: T24's "Not done" list item 2 ("wire `convert_candidates()` into `pipe
  calibrate serve`'s UI to surface polyphone alternatives during human review") —
  closed out now that T26 confirmed the library's v2.0.0 `confidence`/`source` fields
  work end-to-end. Before this, the live Jyutping preview in the review textarea only
  ever showed the rank-0 reading `g2p_one()` would commit — a reviewer had no way to
  tell "g2p is confident" apart from "g2p silently picked one of 4 candidates via an
  arbitrary tie-break," since both rendered identically (a single string).
- **`pipeline/nodes/g2p.py`**: added `candidate_preview(text)` — calls
  `_G2P.convert_candidates()` (same Pipeline singleton as `g2p_one()`, so this can
  never drift from what the DAG node actually commits) and returns one
  `{token, candidates, confidence, source}` dict per Cantonese token with 2+ known
  readings; unambiguous tokens (single reading, English, punctuation) are omitted.
  The `g2p` node's own write path (`_convert_for_moss()`) is untouched — this is
  purely an additive read-only helper for the calibrate UI.
- **`pipeline/nodes/calibrate.py`**: `jyutping_preview()` now also calls
  `candidate_preview()` and returns the result as a new `ambiguous` key alongside the
  existing `jyutping`/`valid_fraction`/`accept`/`bad_tokens` fields.
- **`pipeline/tools/calibrate_server.py`**: `/api/g2p_preview` needed no change (already
  forwards whatever `jyutping_preview()` returns verbatim). Added `.amb-token` CSS
  (dotted underline; `--warn` amber for `confidence="tied"` — rime-cantonese's raw
  arbitrary tie-break, no real preference signal, most worth a second look; `--muted`
  grey for `confidence="ranked"` — a real context-aware lean, lower priority) and
  updated `refreshJyutpingPreview()`'s JS to render an "— ambiguous: …" segment with a
  hover tooltip showing `confidence via source: candidate / candidate`.
- **Verified**: `curl /api/g2p_preview?text=重` (a known polyphone: 重要"heavy" vs
  重複"repeat") returns `ambiguous: [{"token": "重", "candidates": ["cung5", "cung4",
  "zung6", "cung6"], "confidence": "ranked", "source": "tojyutping_tiebreak"}]` against
  a live `pipe calibrate serve` instance; `text=心臟病中風` (resolves via whole-word
  dictionary entries, no per-character ambiguity) returns `ambiguous: []`. 5 new tests
  (`test_g2p_node.py`: empty/unambiguous/polyphone/English+punct-exclusion cases for
  `candidate_preview()`; `test_calibrate_node.py`: `jyutping_preview()`'s `ambiguous`
  key, including the exact-dict-equality empty-text test). Full suite 477 passed / 0
  failed (was 472 before this change).
- **Not done** (out of scope this round): using `confidence`/`source` to build the
  `user_dict` override candidate list (T24's "Not done" item 1) — that's a separate,
  offline corpus-wide audit script, not a UI change; still queued.

### T26. Upgrade `canto-hk-g2p` 1.9.0 → 2.0.0 (breaking tuple-arity change) — done 2026-07-19
- **What**: upstream `canto-hk-g2p` v2.0.0 (closes
  [#12](https://github.com/typangaa/canto-hk-g2p/issues/12) and
  [#13](https://github.com/typangaa/canto-hk-g2p/issues/13), both filed during T24) added
  two new trailing fields — `confidence`, `source` — to `convert_detailed()`'s per-token
  tuples, `(token, jyutping, lang)` → `(token, jyutping, lang, confidence, source)`.
  `pipeline/nodes/g2p.py`'s `_convert_for_moss()` unpacked that tuple by fixed arity
  (`for _, jp, lang in tokens`), so every `g2p_one()` call started raising
  `ValueError: too many values to unpack (expected 3)` — caught internally and logged,
  degrading silently to `jyutping="" / valid_fraction=0.0` (a hard reject) for every
  segment, not a crash. Surfaced via 4 failing tests
  (`test_g2p_node.py::test_text_to_jyutping_basic` /
  `test_text_to_jyutping_excludes_english` / `test_g2p_one_valid_cantonese_text`,
  `test_calibrate_node.py::test_jyutping_preview_valid_cantonese_text`).
- **Fix (`pipeline/nodes/g2p.py`)**: unpack with a starred catch-all —
  `for _, jp, lang, *_ in tokens` — per the library's own CHANGELOG migration guide.
  `confidence`/`source` are not consumed here; same "calibration-UI feature, not a
  `g2p`-node concern" scoping as `convert_candidates()` in T24 (surfacing polyphone
  confidence to a human reviewer is a `pipe calibrate serve` UI feature, still not
  started — see T24's "Not done" list). Module docstring updated with a dated note.
- **Reinstall**: `uv pip install -e ~/Documents/canto-g2p` — the source repo's compiled
  extension and `pyproject.toml` version had already moved to 2.0.0, but the `.venv`'s
  editable-install dist-info metadata was stale at 1.9.0 until reinstalled;
  `canto_hk_g2p.__version__` now correctly reads `"2.0.0"`.
- **Verified**: full suite 472 passed / 0 failed (was 468 passed / 4 failed before this
  fix). No corpus-wide reprocess needed this round — this was a pure regression fix
  restoring prior behaviour, not a data-quality improvement like T24's tie-break/
  phonology changes, so there's no `provenance` reset to run.

### T25. Prune stale excluded-tier rows from the QA queue + web UI button — done 2026-07-19
- **What**: T23+T24 follow-up's `filter.decide` re-run (5,288 newly-excluded segments)
  left the `calibration_review` queue with rows still `decision='pending'` whose segment
  had since flipped to `tiers.tier='excluded'` — these can never become `gold` (a
  `verified` decision only flips `tiers.tier`, it doesn't undo an existing exclusion
  reason), so reviewing them was wasted human effort. Owner asked for a query to clean
  these up, then asked whether a web UI button could do it going forward.
- **One-off live cleanup**: flushed 72 unflushed offline decisions first (never delete
  `pending` rows without flushing immediately before — the exact lesson from the
  2026-07-18 near-incident, see that Done entry), then deleted 172 stale rows via a direct
  `DELETE ... WHERE decision='pending' AND tiers.tier='excluded'` join query. Queue went
  471 total/300 pending → **299 total/56 pending** (all genuinely reviewable).
- **Made it a permanent tool**: added `prune_excluded_pending(conn)` (the delete query
  itself, returns `{removed, pending_before, pending_after}`) and
  `run_calibrate_prune_excluded(*, conn=None, in_path=None)` (flushes the offline decision
  buffer first via `run_calibrate_flush_pending()`, then prunes — same near-incident
  safeguard as the one-off cleanup, now baked into the function) to
  `pipeline/nodes/calibrate.py`.
- **CLI**: `pipe calibrate prune-excluded` (`pipeline/cli.py::cmd_calibrate_prune_excluded`).
- **Web UI**: "🧹 Prune excluded" button next to "↻ Refill" in `pipe calibrate serve`
  (`pipeline/tools/calibrate_server.py`) — `POST /api/prune-excluded`, confirm dialog
  before running, toast shows rows removed + decisions flushed. Also clears the server's
  in-memory `_local_decisions` overlay for any id that got flushed during the call (the
  flush bypasses this server's own `/api/submit` path, so without this the overlay would
  keep serving stale 'pending' for those ids until the next server restart — the same
  class of bug as the 2026-07-18 near-incident's residual double-counting issue, this time
  fixed at the source instead of needing a manual restart).
- **Tests**: 4 new tests in `tests/test_calibrate_node.py` (`prune_excluded_pending`
  removes only pending+excluded rows and no-ops when nothing's stale;
  `run_calibrate_prune_excluded` flushes a buffered decision before pruning, spares a row
  that was buffered-verified even though its tier is excluded, and no-ops on an empty
  buffer). Full suite 472/472 passing.
- **Live-restarted** `pipe calibrate serve` (old PID 374410 → new PID 652205) to pick up
  the new endpoint/button, smoke-tested `POST /api/prune-excluded` against the live
  catalog (returned `{"removed": 0, ...}` — correctly idempotent, nothing left to prune
  since the one-off cleanup already ran).
- **Not committed to git yet** — implementation only, no commit/push requested this
  session.

### T23+T24 follow-up. `filter.decide` re-run + full manifest re-export — done 2026-07-19
- **What**: T23's label.suite catch-up and T24's g2p reprocess both landed on the same
  day, each leaving its own pending "make it actually reach filters.pass/manifest.jsonl"
  follow-up (see both entries below). Closed both in one combined pass rather than
  re-exporting twice for two catalog changes landing the same week.
- **`lang_label_checked` reset turned out to be unnecessary**: re-reading
  `DECIDE_DISCOVER_SQL` (`pipeline/nodes/filter.py`) showed it already self-heals —
  `(COALESCE(f.lang_label_checked, FALSE) = FALSE AND ll.id IS NOT NULL)` re-triggers a
  decided row the moment a `labels_lang` row lands for it later, no manual `UPDATE`
  needed (unlike T20's original rollout, which genuinely needed one because it was
  deploying new gate *logic* onto rows already marked `lang_label_checked = TRUE` from
  before the gate existed — a different scenario). Verified live: querying
  `DECIDE_DISCOVER_SQL` directly showed 785,680 rows already in scope before touching
  anything. The "needs a manual reset" note in T23's write-up below was an
  overcautious inference, not re-checked against the live query at the time — corrected
  here.
- **`filter.decide` re-run**: `pipe run filter.decide`, 785,680 rows re-decided in 21s
  (37,724/s at completion), 319,427 passed this batch, 0 errors,
  `run_id=filter_decide_7df33c041aff`. Net effect on `filters`: pass 768,663→**763,375**
  (-5,288), driven entirely by the three audio-language gates now seeing labels_lang for
  segments they never had it for before: `mandarin_audio` 10,940→**13,979** (+3,039),
  `other_language_audio` 546→**2,322** (+1,776), `english_audio` 70→**543** (+473). Every
  other fail_reason (snr/mandarin_ratio/text_too_short/dnsmos/english_ratio/
  text_too_long/dnsmos_error) unchanged, as expected — those gates don't read
  `labels_lang`. `catalog verify` 17/17 PASS before and after.
- **Manifest re-export**: all 7 cuts re-exported (default + 6 derived, same set as
  T20/T22's rollout) —
  - default (`manifest.jsonl`/`train.jsonl`/`val.jsonl`): 596,089→**594,010** entries,
    1331.6h→**1328.6h**, 8,682 speakers
  - `--min-tier auto_gold`: **274,848** / 634.0h
  - `--min-tier silver`: **427,757** / 959.6h
  - `--min-tier bronze`: **594,010** / 1328.6h (same population as default)
  - `--code-switch only`: **83,510** / 224.3h
  - `--code-switch exclude`: **510,500** / 1104.3h
  - `--min-tier auto_gold --min-quality-tier B`: **55,360** / 151.6h
  `report.build` re-run: 594,010 entries, 10/11 acceptance criteria pass (unchanged
  pattern, `text_verified` still the only failure). `grep -c "/mnt/Drive1/"` = 0 across
  manifest.jsonl/train.jsonl/val.jsonl. `catalog verify` 17/17 PASS.
- **Test baseline refresh**: `tests/test_catalog.py::test_manifest_build_matches_
  expected_corpus_totals` had already drifted stale from T22's 2026-07-18 re-export
  (596,571 floor vs. that session's actual 596,089 — flagged but not fixed in T23's
  write-up) and this session's further legitimate drop widened the gap. Per the test's
  own documented update policy ("update this baseline only after an intentional,
  verified manifest.export re-run" — exactly what this entry is), refreshed all 6
  baseline constants to this session's real values (count=594010, speakers=8682,
  gold=149, auto_gold=274699, silver=152909, bronze=166253) with a dated comment
  explaining the drop. Full suite: 468 passed, 0 failed (was 467 passed / 1 failed
  before this fix).
- **Git**: all of this session's changes (T24 code + T23/T24 follow-up) committed
  together — see commit referenced at the top of this file's git log.

### T24. Upgrade `canto-hk-g2p` 1.5.0 → 1.9.0 + phonological validation — done 2026-07-19
- **What**: the pipeline's `.venv` had `canto_hk_g2p` pinned at 1.5.0 while the local
  source repo (`~/Documents/canto-g2p`, this pipeline's own upstream dependency) had
  already shipped four releases on top of that (v1.6.0 inventory/segment API, v1.7.0/
  v1.7.1 polyphone tie-break data fixes, v1.8.0 `user_dict` runtime override, v1.9.0
  `convert_candidates()`) — all already tagged/published on PyPI, confirmed via
  `gh release list` + PyPI JSON API. `pipeline/nodes/g2p.py`'s Jyutping validity check
  was also regex-shape-only (`^[a-z]+[1-6]$`), which accepts syllable-shaped garbage
  like `"zzz1"` that isn't a real Cantonese syllable — a real gap against Hard
  Constraint #8's intent, closeable now that v1.6.0 exposes the LSHK phonology inventory.
- **Reinstall**: `uv pip install -e ~/Documents/canto-g2p --force-reinstall --no-deps`
  (editable, source repo already at `df8c552`/v1.9.0) — `.venv` now reports
  `canto_hk_g2p.__version__ == "1.9.0"`.
- **Code change (`pipeline/nodes/g2p.py`)**: added `_is_valid_token()` — a token must
  pass both the existing regex AND `canto_hk_g2p.segment(token) is not None` (v1.6.0).
  `validate_jyutping()` now calls this instead of the bare regex. Module docstring
  updated with a dated note explaining the upgrade, what changed, and what was
  deliberately NOT adopted this round (see below). 6 new tests in
  `tests/test_g2p_node.py` (`_is_valid_token` accept/reject cases including the
  `"zzz1"`-passes-regex-but-not-phonology case, plus a `validate_jyutping`-level
  regression test) — 19/19 passing in that file; full suite 467 passed / 1 failed
  (the same pre-existing `test_manifest_build_matches_expected_corpus_totals` baseline
  staleness flagged in T23's write-up below, unrelated to this change).
- **Corpus-wide reprocess**: sampled 3,000 already-converted rows comparing old
  regex-only vs. new segment()-gated validation — **zero accept/reject flips** (real
  ASR-derived text essentially never produces phonologically-invalid-but-regex-shaped
  garbage), so the stricter check was safe to roll out corpus-wide with no expected
  manifest-eligibility impact. Separately, a 500-row before/after diff showed **287/500
  (57%) rows got a corrected `jyutping` string** from the v1.7.0/v1.7.1 tie-break data
  fix alone (e.g. `一本正經` `zing1`→`zing3`, `沉重` `zung6`→`cung5`), with 0
  valid_fraction regressions — confirmed the reprocess is a pure correctness win, not a
  gate-shifting risk. Reset `provenance = NULL` for all 780,215 `g2p_node`-tagged rows
  (same idempotent-reset pattern as T20/T22's `lang_label_checked`) and re-ran
  `pipe run g2p` in the background (`nohup`, `metadata/logs/g2p_reprocess_20260719.log`)
  — **768,663 converted, 768,634 accepted (99.996%), 29 rejected (valid_fraction <
  0.80), 0 errors, 225s (3,412/s), `run_id=g2p_e1d6091188a0`** (the ~11,552-row drop
  from 780,215 to 768,663 is expected: discovery is scoped to `filters.pass = TRUE`
  ids, same anti-join shape as every other run — a handful of ids lost `filters.pass`
  between the original g2p run and this reprocess, e.g. via T20/T22's later gate
  tightening, and correctly fell out of scope rather than being force-reprocessed
  anyway).
- **Deliberately NOT adopted this round** (scoped out, tracked as follow-ups, not
  spec-first-guessed without real data): v1.8.0's `Pipeline(user_dict=...)` override —
  no curated correction list exists yet; needs sourcing from `calibrate.sample` QA
  reject/flag patterns first (RTHK/YouTube/podcast presenter names, programme titles
  are the likely candidates, per the earlier advisory conversation). v1.9.0's
  `convert_candidates()` — a `pipe calibrate serve` UI feature (surface ambiguous
  polyphone alternatives to the human reviewer instead of blind-trusting rank-0), not a
  `g2p` node concern; needs its own design pass on the calibrate UI.
- **Upstream requests filed** (per the earlier advisory): 3 issues opened against
  `typangaa/canto-hk-g2p` — [#11](https://github.com/typangaa/canto-hk-g2p/issues/11)
  `convert_candidates_batch()` (throughput parity with the rest of the batch-capable
  API), [#12](https://github.com/typangaa/canto-hk-g2p/issues/12) a confidence/frequency
  weight per candidate (to distinguish a strong lean from a genuine tie when deciding
  what's worth a human QA look), [#13](https://github.com/typangaa/canto-hk-g2p/issues/13)
  exposing which dictionary layer resolved a token (word_dict/rime/ToJyutping/oral_hk/
  user_dict — would make building the `user_dict` override list evidence-based instead
  of guesswork).
- **Not done** (explicit follow-ups, not started this session):
  1. Build the actual `user_dict` override list from real QA-reject evidence once T1's
     review queue has enough samples flagging G2P mispronunciations specifically (as
     opposed to ASR-text errors) — needs a way to distinguish the two failure modes in
     `calibrate.sample`'s existing flag taxonomy, which doesn't exist yet either.
  2. ~~Wire `convert_candidates()` into `pipe calibrate serve`'s UI to surface polyphone
     alternatives during human review.~~ — **done 2026-07-19**, see T27 above.
  3. ~~`manifest.jsonl` still holds pre-reprocess jyutping strings~~ — **done
     2026-07-19**, see "T23+T24 follow-up" entry above (bundled with T23's re-export
     rather than exporting twice).

### T23. Wire `label.suite` into `pipeline/tools/chain_runner.py` — done 2026-07-18
- **What**: `label.suite` (writes `labels_lang`/`labels_overlap`/`labels_music` — the
  per-segment audio-based lang-id T20/T22's `filter.decide` gates depend on, plus the
  music/overlap signals T13's `quality_tier.assign` depends on) was last run manually
  2026-07-03 and was entirely absent from all 12 `chain_runner.py` rounds — not a one-off
  oversight, the round list simply never included it. Every other stage kept advancing
  via `pipe chain run` automation while `label.suite` silently fell behind: coverage
  stalled at 36.72% (455,930/1,241,610 segments) for 15 days, growing a 785,480-segment
  backlog. Found while investigating why a recurring NBN-advertisement text (embedded in
  18 SBS podcast episodes) was still passing `filter.decide` — 10/18 occurrences had
  `labels_lang` = NULL, so the T20/T22 audio-language elif branches never fired.
- **Immediate mitigation (2026-07-18)**: ran the 785,480-row backlog in the background
  (`nohup .venv/bin/python -m pipeline.cli run label.suite`, PID 452882, both GPUs,
  `metadata/logs/label_suite_backlog_20260718.log`) — finished cleanly, 785,480
  processed, 0 errors, 16,209s (48.5/s), `run_id=label_suite_2e8e5702fa46`. Coverage now
  100%. This alone was only the one-time catch-up; the structural fix is below.
  **Follow-up done 2026-07-19** (see "T23+T24 follow-up" entry above): `filter.decide`
  re-run + full manifest re-export. Turned out `lang_label_checked` did NOT need a
  manual reset — `DECIDE_DISCOVER_SQL` already self-heals on a newly-landed
  `labels_lang` row; the note originally here assumed it needed the same manual reset
  T20's rollout required, which was checked and found unnecessary this time (different
  scenario — see the follow-up entry for why).
- **Fix (differs slightly from the original plan)**: rather than inserting `label.suite`
  as a brand-new round (which would have renumbered rounds 5-12 to 6-13), it was merged
  directly into the existing round 5 as a run-many pair with `pregate.snr` — same DAG
  position, zero renumbering needed elsewhere. `pregate.snr` is CPU-only (CLI help says
  "CPU, pipeline-cut segments only", no `--devices` arg) and `label.suite` is GPU-only
  (`cuda:0,cuda:1`) — no device contention, unlike pairing two different GPU models on
  one device (2026-07-13 starvation finding). Both read only `segments`; writes are fully
  disjoint (`pregate` vs `labels_lang`/`labels_overlap`/`labels_music`) — same safety
  shape as the existing round 2 (`ingest.probe`+`lang_screen.auto`) and round 11 pairings.
  Round 5 now lands before round 10 (`filter.decide`, consumes `labels_lang`) and round
  12 (`quality_tier.assign`, consumes `labels_music`/`labels_overlap`), so both stay
  automatically current on every future `pipe chain run` pass — no more silent drift.
  ```
  1. ingest.commit
  2. ingest.probe + lang_screen.auto
  3. segment.diarize
  4. segment.vad_cut
  5. pregate.snr + label.suite        <- CHANGED: label.suite added, run-many
  6. asr.transcribe                    (unchanged)
  7. asr.agreement
  8. filter.text
  9. filter.acoustic
  10. filter.decide                    (now sees fresh labels_lang every pass)
  11. g2p + tier.assign + speaker.cluster
  12. quality_tier.assign              (now sees fresh labels_music/overlap every pass)
  ```
- **Edits made**:
  1. `pipeline/tools/chain_runner.py`: `build_rounds()` round 5 →
     `Round(5, "pregate.snr + label.suite", ["pregate.snr", "label.suite"],
     extra_args={"label.suite": device_args} if devices else {})`. Module docstring's
     round table, `--devices` CLI help text, and `--devices` argparse help string all
     updated to reflect `label.suite` now being a GPU round threaded via `--devices`.
     Round count unchanged at 12 (no renumbering needed).
  2. `tests/test_chain_runner.py`: `test_build_rounds_expected_run_many_pairs` and
     `test_build_rounds_solo_rounds_are_single_node` updated for round 5 now being
     run-many; `test_build_rounds_devices_threaded_only_to_gpu_rounds` extended to assert
     `label.suite` gets `--devices` while `pregate.snr` doesn't; 2 new tests
     (`test_run_chain_run_many_round_5_pairs_pregate_and_label_suite`,
     `test_run_chain_run_many_round_5_threads_devices_to_label_suite_only`) mirroring the
     existing round-2 pairing/device-threading test pattern. 20/20 passing in this file.
  3. No catalog/schema changes — `label.suite` was already `RUN_MANY_ADAPTERS`-registered
     (`conn=` injection already done) and already accepted `--devices`/`--gpu-policy`/
     `--batch`/`--mem-fraction`/`--limit` via its existing CLI parser.
- **Verified**: `pipe chain run --dry-run` shows the correct 12-round plan with round 5 as
  `pregate.snr + label.suite [run-many]`; `tests/test_chain_runner.py` 20/20 passing; full
  suite 462/463 passing (1 unrelated pre-existing failure, see below).
- **Unrelated pre-existing test failure found while verifying (not fixed, out of scope)**:
  `tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals` fails —
  live count is 596,089 but the test's `BASELINE_COUNT` floor is 596,571. This is T22's
  same-session re-export (`default 596,577→596,089`, see T22 above) never having been
  reflected back into this test's baseline constants — a pure test-staleness gap, not
  caused by this T23 change (T23 doesn't touch `filters`/manifest counts, only
  `chain_runner.py` round wiring). Flagging for a future baseline refresh; left as-is
  since it's outside T23's stated scope.
- **Not done**: the `lang_label_checked` reset + `filter.decide` re-run + manifest
  re-export that would make the 785,480-row catch-up's newly-covered `labels_lang` rows
  actually affect `filters.pass` — this is the same downstream step T20/T22 each did
  after their own production rollout, still pending as a separate follow-up.

### T20. Audio-based Mandarin gate wired into `filter.decide` — done 2026-07-18
- **What**: found while the owner was reviewing the T1 QA queue and asked why Mandarin
  segments were showing up despite "having a language filter." Both existing
  segment-level gates were weak: `lang_screen.auto` is raw-FILE-level and deliberately
  lets `mixed` files through; `filter.text`'s `mandarin_ratio()` is a TEXT heuristic over
  the ASR transcript that under-detects genuine spoken Mandarin transcribed into fluent
  standard written Chinese. `labels_lang` (mms-lid-126, computed by `label.suite` from
  AUDIO) was a much stronger signal but was never read by `filter.decide`/`tier.assign` at
  all — confirmed live: 48 segments already in the QA queue were `lang='cmn'` at 92-99%
  confidence yet had already cleared `filter.decide`.
- **Fix**: `filter.decide` now hard-fails `lang='cmn' AND cmn_prob >= 0.8`
  (`MANDARIN_AUDIO_PROB_MIN`) as `fail_reason='mandarin_audio'`, checked last (after
  text/acoustic gates). New `filters.lang_label_checked`/`mandarin_audio_prob` columns;
  `manifest.build`/`manifest.export` need no change (already `filters.pass = TRUE`-gated).
- **Result**: backfill against the live catalog — 455,894 rows re-decided in 18s,
  **10,940 segments flipped from pass to `mandarin_audio` fail** (~1.4% of the
  then-780,219-strong passing pool). `catalog verify` 17/17 PASS after. Gate only fires
  going forward for segments `label.suite` has reached (455,894/1,241,610 at run time). 44
  of the flipped rows were already sitting in the pending QA queue — left in place rather
  than pruned (still useful as a human sanity-check on the audio classifier).
- **Re-export 2026-07-18**: default manifest + all 6 derived cuts re-exported to actually
  drop the 10,940 rows from every on-disk file that reads `filters.pass`:
  - default: 606,775→**596,577** entries, 1349.3h→**1332.1h**
  - `--min-tier auto_gold`: **275,064** / 634.3h (was the canto-tts pretrain input)
  - `--min-tier silver`: **428,714** / 960.9h
  - `--min-tier bronze`: **596,577** / 1332.1h (same population as default — bronze is the
    manifest-eligibility floor)
  - `--code-switch only`: **84,167** / 225.4h
  - `--code-switch exclude`: **512,410** / 1106.8h
  - `--min-tier auto_gold --min-quality-tier B`: **55,365** / 151.6h (the canto-tts clean
    fine-tune input)
  `report.build` also re-run: 596,577 entries, 10/11 acceptance criteria (unchanged —
  `text_verified` still the only failure, expected, see T1).
- **Tests**: 9 new in `tests/test_filter_node.py`. Full detail: DECISIONS.md 2026-07-18.

### T21. Low-agreement-first QA sampling order (`calibrate.sample --order`) — done 2026-07-18
- **What**: companion finding from the same investigation — `calibrate.sample` always
  sampled uniformly at random within its scoped tier/min-agreement/code-switch
  population, so e.g. an `auto_gold`-scoped batch skewed to agreement~0.95-1.0 (where
  most of the tier's mass sits) with no way to deliberately pull the riskiest
  boundary-agreement segments into review. (Distinct from `next_pending()`'s pre-existing
  browsing `order` param, which only re-sorts items already queued.)
- **Fix**: added `order_by` (`'random'` default / `'agreement_asc'`) to `calibrate.sample`
  (`discover()`/`run_calibrate_sample()`, CLI `--order`, and a new "Sample:" panel
  dropdown in `pipe calibrate serve`), composable with tier/min-agreement/code-switch —
  e.g. `--tier bronze --code-switch only --order agreement_asc`.
- **Tests**: 5 new in `tests/test_calibrate_node.py`. Full detail: DECISIONS.md 2026-07-18.

### Near-incident: `calibration_review` pending-queue cleanup — caught + recovered, done 2026-07-18
- **What happened**: owner asked to empty the 3,392-row `pending` backlog (16 accumulated
  `calibrate.sample` batches), OK with those segments being re-sampled later, explicitly
  **not** wanting a hard delete. Explained that `discover()`'s anti-join is on row
  EXISTENCE, not `decision` value, so soft-marking rows `skipped` would block re-sampling
  exactly as permanently as leaving them `pending` — only an actual `DELETE` frees the id
  for re-sampling, and since all 3,392 rows were undecided (`pending`), deleting them loses
  zero review data by construction. Owner approved on that basis.
- **What went wrong**: `calibrate_server.py`'s offline-decision buffer
  (`metadata/calibration_pending_decisions.jsonl`, see DECISIONS.md 2026-07-13) meant 113
  unique ids from the day's active review session had a real verified/rejected/flagged
  decision sitting unflushed in that buffer while their `calibration_review` row still
  read `pending` — the bulk `DELETE FROM calibration_review WHERE decision='pending'`
  removed those 113 rows too. `record_decision()` (what `flush-pending` replays through) is
  a plain `UPDATE ... WHERE id = ?`; against a missing row it silently affects 0 rows, so a
  `flush-pending` run at that point would have discarded all 113 decisions with zero error
  output anywhere.
- **Caught pre-loss**: a fresh DB query (58 verified) didn't match the live server's
  `/api/stats` (149 verified) — the gap was `_stats_with_overlay()`'s in-memory buffer
  overlay. Cross-checked against the still-intact JSONL buffer *before* calling
  `flush-pending`, so nothing was actually lost.
- **Recovery**: reinserted 113 placeholder `pending` rows (id + `sample_batch` from the
  buffer + `original_best_text` reconstructed from `asr_agreement.best_text`, still
  accurate since the real flush had never run), then `pipe calibrate flush-pending`
  (113/113, 0 errors). Verified actual side effects, not just counts: 149 `verified` rows
  all have `text_verified=TRUE`+`tiers.tier='gold'`, 21 `rejected` all have
  `tiers.tier='excluded'` — exact pre-incident state reproduced.
- **Residual bug fixed in passing**: `calibrate_server.py`'s `_local_decisions` module
  global loads once at process start and never learns about an externally-run
  `flush-pending`, so the long-running `pipe calibrate serve` process kept double-counting
  the same 113 decisions in `/api/stats` (showing 240/42/2/284) even after the DB was
  correct. Not a data bug — fixed by restarting the server process so it reloads the
  (now-empty) buffer file. **Not yet fixed at the code level** — if this bites again,
  `_local_decisions` should be diffed/reconciled against the DB periodically, or the
  server should re-`load_pending_decisions()` after every `flush-pending`-capable write
  path, rather than relying on a manual restart. Low priority: only matters when
  `flush-pending` is run from a process other than the server itself while the server stays
  up, which is a maintenance-script pattern, not the normal owner workflow.
- **Final state**: `calibration_review` — 171 rows, 0 pending, 149 verified / 21 rejected /
  1 flagged, all downstream side effects correct. Full writeup: DECISIONS.md 2026-07-18.

### "English only" / "Other language" one-click reject buttons — done 2026-07-18
- **What**: owner reported some queued segments are English-only or another
  non-Cantonese/non-Mandarin language; asked for one-click buttons matching the existing
  Mandarin button (T19, 2026-07-15).
- **Done**: `ENGLISH_ONLY_FLAG_REASON`/`OTHER_LANGUAGE_FLAG_REASON` constants in
  `pipeline/nodes/calibrate.py`, same pattern as `MANDARIN_FLAG_REASON` exactly — both
  submit `decision='rejected'` (excludes via `tiers.tier='excluded'`, same as Mandarin —
  CLAUDE.md Hard Constraint #1 language-purity violations, not text-quality issues). Two
  new buttons in `pipe calibrate serve` ("English only (E)" / "Other language (O)"), same
  red styling, keyboard shortcuts `E`/`O`. No schema change — reused the existing
  `flag_reason` TEXT column and `top_flag_reasons` leaderboard (already scoped to
  `rejected`+`flagged` with a reason). 2 new tests in `tests/test_calibrate_node.py`
  (66/66 in that file). Live `calibrate serve` process restarted to pick up the new
  buttons — confirmed present in the served HTML.
- **Also fixed same session**: `tests/test_catalog.py`'s
  `test_manifest_build_matches_expected_corpus_totals` baseline was stale from before
  T20's `mandarin_audio` gate (the earlier T20 work in this same session dropped the
  manifest-eligible pool below the old floor-only `BASELINE_COUNT`, which the test's own
  docstring anticipates: "Update this baseline only after an intentional, verified
  manifest.export re-run" — exactly what T20's re-export was). Refreshed all 6 baselines
  to today's live-catalog numbers (count 606,775→596,571; speakers 9,023→8,715; gold
  58→149 from the recovered T1 review session; auto_gold/silver/bronze similarly down from
  the mandarin_audio exclusions). Full suite green after (455/455).

### T22. Audio-based English/other-language gate wired into `filter.decide` — done 2026-07-18
- **What**: same-day follow-up to the English-only/Other-language buttons above — checked
  whether an automated filter equivalent to T20's Mandarin gate existed for these two
  cases. It didn't: `english_ratio()` is TEXT-only and has no "other language" concept at
  all; `lang_screen.auto`'s low-Cantonese-ratio reject band incidentally catches
  non-Cantonese raw files as a side effect, but is file-level, not segment-level, and not
  an intentional English/other detector.
- **Impact check before building**: 634 segments have `labels_lang.lang NOT IN
  ('yue','cmn')` at `lang_prob >= 0.8`, 616 of them currently passing `filter.decide`
  (169 vie, 147 tha, 125 kor, 70 eng, 32 jpn, 28 mya, long noisy tail of exotic-language
  misclassifications on short clips). For the 70 audio-English segments, `english_ratio()`
  missed all 70 (avg 0.039) — ASR hallucinated fluent Chinese text over English audio,
  same blind spot as the pre-T20 Mandarin gap. Only 0.75h impact, 0 already in QA queue.
- **Fix**: `decide_row()` gains `english_audio`/`other_language_audio` fail reasons (split,
  not merged — matches the two new buttons, per owner decision), gated on
  `labels_lang.lang_prob >= NON_CANTONESE_AUDIO_PROB_MIN` (0.8, same as
  `MANDARIN_AUDIO_PROB_MIN`). New `filters.audio_lang_prob` audit column.
- **Production backfill subtlety**: T20's `lang_label_checked` versioning column was
  already `TRUE` for all 455,894 rows with a label, so a plain `filter.decide` re-run
  would NOT have retroactively applied the new gate — had to
  `UPDATE filters SET lang_label_checked = FALSE WHERE lang_label_checked = TRUE` first to
  force re-discovery (reused T20's existing mechanism, no new code needed).
- **Result**: 455,930 rows re-decided in 15s. New counts matched the pre-check prediction
  exactly: **70 english_audio, 546 other_language_audio** (616 total). `mandarin_audio`
  unchanged at 10,940. `catalog verify` 17/17 PASS. `manifest.build`/`export` need no code
  change (already `filters.pass`-gated).
- **Tests**: 6 new in `tests/test_filter_node.py`. 461/461 full suite green before the
  production run. Full detail: DECISIONS.md 2026-07-18.
- **Re-export (owner requested same session)**: default + all 6 derived cuts re-exported
  — default 596,577→**596,089** entries, 1332.1h→**1331.6h**; auto_gold 275,030/634.3h;
  silver 428,434/960.6h; bronze 596,089/1331.6h; codeswitch_only 84,044/225.2h;
  codeswitch_exclude 512,045/1106.4h; auto_gold+qualityB 55,360/151.6h. `report.build`
  re-run (10/11 criteria, unchanged pattern). `catalog verify` 17/17 PASS. Full numbers:
  DECISIONS.md 2026-07-18.

### T5. Filter/tier re-evaluation mechanism (Issue #4) — done 2026-07-17
- **What**: `filter.text`/`filter.decide`/`tier.assign` discovery was a bare row-existence
  anti-join — a later ASR model improving `asr_agreement.best_text` did NOT trigger
  re-evaluation of already-filtered/tiered segments. Owner chose to do this now (full
  3-node scope) rather than defer to the next new ASR model.
- **How (built)**: rather than a separate version/timestamp column, reused
  `asr_agreement.model_count` (already increments whenever a new active ASR model lands
  for an id — see `asr.agreement`) as the version signal, snapshotted at evaluation time:
  - `filters_text.asr_model_count` (schema.sql), compared against `asr_agreement.model_count`
    in `TEXT_DISCOVER_SQL` — re-evaluates on "no row OR stale count".
  - `filters.text_model_count`, compared against `filters_text.asr_model_count` in
    `DECIDE_DISCOVER_SQL` — catches filter.decide going stale when filter.text re-evaluates
    underneath it, even if filter.decide itself was never touched by a new ASR model directly.
  - `tiers.asr_model_count`, compared against `asr_agreement.model_count` in
    `TIER_DISCOVER_SQL`.
  - `filter.acoustic` deliberately untouched — it only reads `segments.audio_path` (never
    `asr_agreement`), so its output can never go stale from an ASR model change; its existing
    `fa.id IS NULL` discovery was already correct.
- **Bug found while implementing (data-trust-relevant)**: `tier.assign`'s OLD discovery
  anti-joined via `LEFT JOIN tiers t ON a.id = t.id AND t.provenance = 'tier_assign'` — a
  human review decision written by `calibrate.py`'s `record_decision()` carries a DIFFERENT
  provenance (`'calibrate_verify'`/`'calibrate_reject'`), so it always looked like "not yet
  tiered by this node" and got silently re-processed by the very next `tier.assign` run.
  Confirmed live against the real catalog: all 58 currently-`verified` rows had already had
  their provenance silently overwritten `calibrate_verify` → `tier_assign` by a prior
  full-backlog run (harmless here since `text_verified=True` deterministically re-computes
  `'gold'` either way) — but a `'rejected'` row would NOT have been harmless: `assign_tier
  (False, ...)` recomputes from agreement/dnsmos alone and could silently promote a
  human-rejected segment straight back into the manifest-eligible pool, undoing T19's
  'rejected' propagation fix. No `'rejected'` decisions exist in the catalog yet (0 recorded),
  so this hadn't visibly corrupted data, but was a live landmine for the T1 code-switch pilot
  batch queued this same session. Fixed as part of the same discovery-SQL rewrite —
  `TIER_DISCOVER_SQL` now unconditionally excludes `provenance IN ('calibrate_verify',
  'calibrate_reject')` from re-discovery, regardless of `model_count`, making a human decision
  permanently terminal (matches `assign_tier()`'s own documented invariant).
- **Migration + backfill**: `pipeline/catalog/schema.sql` gained 3 `ALTER TABLE ... ADD
  COLUMN IF NOT EXISTS` (idempotent, applied automatically via `init_schema()` on next
  `connect()`). Ran a one-time backfill against the real catalog immediately after migrating
  (all 1,241,610 rows in `filters_text`/`filters`/`tiers` would otherwise have `NULL` version
  columns and look simultaneously "stale" — verified this WOULD have triggered an
  unintended full-corpus reprocess before backfilling, confirmed 0-row discovery backlogs
  after). `catalog verify` re-run clean, 17/17 PASS.
- **Tests**: 14 new (`tests/test_filter_node.py` — discover_text/discover_decide
  re-evaluation + legacy-NULL cases; `tests/test_tier_node.py` — discover() re-evaluation +
  both human-decision-protection regression tests). 437/437 total passing.
- **Not done / left as-is**: no attempt to backfill or re-run the actual filter/tier logic
  for any segment (nothing changed operationally this session — no new ASR model landed —
  this was purely the mechanism + a preventative correctness fix + the version-column
  backfill needed to ship it safely).

### T15. Drain the reingest.pending backlog through the full DAG (found 2026-07-12) — done 2026-07-17
- **What**: `docs/archive/IO_OPTIMIZATION_PLAN.md` diagnosed Drive4's file-count skew (2.55M
  files, dentry-cache thrashing was the real `speaker.cluster` I/O bottleneck, not
  clustering compute or GPU availability — see that doc §1-2). Phase 0
  (`vm.vfs_cache_pressure=50`) and Phase 1 (archive-then-delete 1,310,284 dead legacy
  `.transcript.json`/`.pregate.json` sidecars, verified 100% superseded by
  `asr_results`/`orphan_segments` via a 5,500-file sample, tar'd to
  `/mnt/Drive3/canto/archive/` first) are both done — Drive4 file count
  2,547,466 → 1,237,182. Phase 2 was **re-scoped by owner decision (2026-07-12)**: rather
  than delete the 578,889-row `orphan_segments.status='pending_delete'` queue (≈411GB,
  classified by the one-time `recover.orphans` node using LEGACY ASR/pregate evidence),
  re-admit it into `segments` for a fresh pass through the CURRENT 3-model ASR ensemble
  (`canto_ft`/`qwen3_asr`/`sense_voice` — qwen3_asr measured ~0.4% CER vs 17-36% for the
  legacy ASR, so many of these may pass now that failed before). New node
  `recover.reingest_pending` (`pipeline/nodes/recover_orphans.py`,
  `pipe run recover.reingest_pending`) does the catalog admission (no pre-seeded ASR
  text — a clean re-transcription is the point); `orphan_segments.status` flips
  `pending_delete` → `re_admitted`. Smoke-tested `--limit 100`, then launched the full
  578,784-row run in the background (`metadata/logs/reingest_pending_20260712.log`).
  **Admission finished 2026-07-12 15:57** — 578,784 scanned, 578,784 admitted, 0
  unreadable; `orphan_segments` now shows 0 `pending_delete` rows (all flipped to
  `re_admitted`, 578,889 total incl. the earlier 105-row smoke test); `segments` grew
  662,721 → 1,241,610; 578,889 segments now have no `asr_results` row (fresh backlog for
  the drain step below).
  **Correction (2026-07-12, verified by direct catalog query)**: an earlier note here
  claimed `asr.transcribe`/`asr.agreement` "have since been run over the full backlog" —
  this was **wrong**. Verified via direct query: all 2,640,929 `asr_results` rows belong
  only to the pre-existing 662,721-segment population (per-model counts match 662,721
  exactly for the 3 active models); the 578,889 new T15 segments have **zero**
  `asr_results` rows and zero `asr_agreement` rows. No `asr_transcribe_*` log file exists
  after the 15:57 admission either — it was never actually launched. `filters_text`/
  `filters_acoustic`/`filters`/`tiers` are similarly still exactly 662,721 (unchanged) —
  none of the T15 backlog has been filtered/tiered yet. `g2p` is 517,666 (145,055 rows of
  the *old* population still lack g2p, unrelated to T15 — pre-existing gap).
  **Phase 3 embedding migration + T15's `speaker.embed` — done 2026-07-12 20:25**:
  `embed.backfill` (one-time npy→`speaker_embeddings.embedding` column migration, 662,997
  rows total) and T15's own `speaker.embed` (578,589 segments, GPU ECAPA-TDNN) were first
  tried together via `pipe run-many embed.backfill -- speaker.embed` — `embed.backfill`
  ran fine but `speaker.embed`'s discovery query never returned after 25+ minutes (zero
  log output, zero GPU worker spawned, process state `R`/high CPU) — killed and re-run as
  two **separate solo** `pipe run` processes instead (no shared-connection contention).
  `embed.backfill` solo: 457,492 remaining rows, 3,850s, 0 errors. `speaker.embed` solo:
  under the same solo invocation its discover+reuse-check scan of 578,589 rows completed
  in seconds (vs. 25+min stuck under run-many) and GPU workers spawned immediately —
  confirms the hang was `run-many`'s shared-cursor contention on a big query, not a code
  bug. 578,589 GPU-computed, 0 errors, 6,127s (1.7h), run_id=`speaker_embed_58d83b91854a`.
  `speaker_embeddings` now covers 1,241,586/1,241,610 segments (24 pre-existing
  `read_failed` rows, unrelated). **Lesson**: don't pair `embed.backfill`/`speaker.embed`
  (or any node with a large anti-join discovery query) together under `run-many` without
  testing at small scale first — run heavy discovery-query nodes solo.
- **How** (remaining, corrected order per the 2026-07-12 verification above): `asr.transcribe`
  (all 3 active backends over the 578,889 T15 segments) → `asr.agreement` → `filter.text`
  → `filter.acoustic` → `filter.decide` → `g2p` → `tier.assign`, same order as T7's chain.
  `speaker.cluster` (whole-source recompute — will re-cluster all ~1.24M segments, not just
  the new 578,889) is **independent** of ASR/filter/g2p/tier (reads only
  `speaker_embeddings`, already 100% covered).
  **Attempted 2026-07-12 22:51-23:56** (owner asked to run both `asr.transcribe` and
  `speaker.cluster` together with full dual-GPU utilization the whole time) — three tries,
  full postmortem below because the root cause took a while to nail down correctly:
  1. First attempt: `pipe run-many asr.transcribe --models canto_ft,canto_ft,qwen3_asr,qwen3_asr,sense_voice,sense_voice --devices cuda:0,cuda:1,cuda:0,cuda:1,cuda:0,cuda:1 -- speaker.cluster`
     (6-way ASR device split, smoke-tested at `--limit 20`/`--limit 300` first, 0 errors).
     Full run stalled: only 1 of 6 `asr.transcribe` workers ever spawned; `speaker.cluster`'s
     `podcast` source (538,310 embeddings) finished its clustering, then everything went
     silent for 30+ min. Misdiagnosed at the time as "`cluster_embeddings()` is a synchronous
     CPU-bound sklearn call blocking the shared asyncio event loop."
  2. Applied a `run_in_executor()` wrap around `cluster_embeddings()` to offload it to a
     thread, re-tested — **still stalled** the same way under `run-many`. Also broke solo
     performance: sklearn's joblib parallel backend generally needs the main thread to
     fork/spawn its worker pool, so calling from an executor thread pushed it into a
     single-threaded fallback — a solo `speaker.cluster` run went from ~13s/source to 5+ min
     for the same source. **Reverted** the `run_in_executor` change entirely (see the
     `pipeline/nodes/speaker.py` inline note at `run_speaker_cluster`'s clustering call).
  3. **Correct root cause, confirmed by direct observation**: after reverting, ran
     `speaker.cluster` solo (no `run-many`, no sibling to blame) — `podcast` clustered in
     ~12s as expected, but the run then sat at 300-390% CPU for 9+ minutes with **no**
     hang — it was genuinely computing. The `podcast: N segs -> M speakers` log line
     prints *before* `upsert_rows()` writes that source's rows into `speakers`; `upsert_rows()`
     does a plain `conn.executemany("INSERT OR REPLACE INTO speakers ...", tuples)` — one
     parameterised statement per row (`pipeline/catalog/catalog.py`) — which is slow at
     500k+-row scale (per-row constraint/index checking, no bulk/columnar path). This was
     never a new bug: it matches the historical T7 solo `speaker.cluster` run's 6,117s for
     662,697 segments almost exactly (~100 rows/s). The Phase 3 IO_OPTIMIZATION_PLAN
     columnar-`embedding`-column read only fixed the *read* side (which used to dominate via
     ext4 dentry-cache thrashing on per-file `.npy` opens) — the *write* side was always
     this slow, just not exercised by the small `--limit 300`/`--limit 20` smoke tests that
     made earlier attempts look "fast." **This — not asyncio contention — is why pairing
     under `run-many` stalls `asr.transcribe`'s worker spawn**: `upsert_rows()`'s multi-minute
     `executemany` call for a large source is itself a long synchronous call with no await
     points, blocking the shared event loop for its real (long) duration, same failure mode
     as `cluster_embeddings()` was wrongly blamed for.
  4. **Correction (2026-07-13, owner flagged this): the "11 hours, barely progressing" solo
     `speaker.cluster` run that followed was a false alarm — the machine was suspended for
     part of that window, inflating wall-clock `etime` without reflecting real stuck-ness.**
     Killed that run out of caution before this came to light; verified afterward it had NOT
     actually hung — real progress had landed: `podcast` 538,310/538,334 done, `rthk`
     63,057/106,341, `youtube` 361,227/596,935, all cleanly committed (`provenance='speaker_cluster'`,
     no partial/corrupt rows from the `kill -9`). So point 3's "`upsert_rows()` is
     ~100 rows/s at 500k+ scale" throughput estimate is UNRELIABLE (it was computed against
     suspend-inflated elapsed time) — the true per-row upsert cost may be much better than
     that; **do not treat "several hours for one source's upsert" as an established fact**,
     it was never cleanly measured end-to-end without a suspend in the window.
     **Decision, made together with the owner after re-asking**: retry the original
     `run-many` combined approach (owner's read: the original 30-min "stall" in attempt #1
     might also have been a measurement artifact, not proven asyncio contention — worth
     one more clean attempt now that the false lead is identified). Re-launched 2026-07-13
     10:56: `pipe run-many asr.transcribe --models canto_ft,canto_ft,qwen3_asr,qwen3_asr,sense_voice,sense_voice --devices cuda:0,cuda:1,cuda:0,cuda:1,cuda:0,cuda:1 -- speaker.cluster`,
     PID 1518406, log `metadata/logs/t15_asr_transcribe_speaker_cluster_20260713_v2.log`.
     **Lesson for future monitoring**: when a background job looks stalled after a long
     `ScheduleWakeup` gap, check for a machine suspend/resume in the window (e.g. compare
     `uptime`/last-suspend evidence, or just distrust a single huge `etime` jump) before
     concluding it's hung and killing it — verify via actual forward-progress signals
     (`/proc/<pid>/io` write_bytes delta over a short live interval, not cumulative elapsed
     time) first.
  5. **Clean re-confirmation, 2026-07-13 10:56-11:29, no suspend this time** (verified via
     `uptime -s` showing continuous boot since 2026-07-02 and a live `/proc/<pid>/io`
     `write_bytes` delta check per the lesson above): the SAME stall reproduced exactly —
     32+ min elapsed, only `canto_ft@cuda:0` ever spawned, `podcast` clustering finished at
     10:57:06 then silence, GPU0 at 0% the whole time. The `write_bytes` delta check showed
     genuine forward progress (+5MB over 8s, ~630KB/s, process state `D`) — so it is NOT a
     deadlock, but IS a genuinely slow, long-running synchronous `upsert_rows()` call
     (`podcast`'s 538,310-row `executemany`) that blocks the shared event loop for its whole
     (apparently 30+ minute) real duration, confirming point 3's original diagnosis was
     correct after all — the "11h" measurement was suspend-corrupted, but the underlying
     slow-executemany mechanism is real, just possibly faster than the corrupted number
     suggested (order of tens of minutes per large source, not hours, based on this cleaner
     partial observation). Killed (PID 1518406) after this clean confirmation.
     **Conclusion: `run-many` pairing of `asr.transcribe` + `speaker.cluster` is not viable
     until `upsert_rows()`'s large-batch cost is fixed.** Go with sequential solo execution
     (as originally decided) unless/until the batching fix below is implemented and verified.
  6. **Solo `asr.transcribe` (3 active models, 6 workers interleaved on 2 GPUs) — throughput
     far below estimate.** Launched standalone (no `speaker.cluster` pairing), confirmed all
     6 workers up and GPUs at 93-95% via `nvidia-smi`, but the combined rate stabilized at
     only **9.2/s** — projecting a ~51h ETA for the 578,889-segment backlog, vs. the original
     5-7h estimate. Killed to investigate.
  7. **Sequential-exclusive fix attempt, disproven.** Hypothesis: 3 different ASR backends
     sharing each GPU's per-device pool (`target=1` semaphore) causes expensive
     context-switching overhead. Rewrote as `run_t15_asr_sequential.sh` — each model gets
     exclusive access to both GPUs, one after another. Result: `canto_ft`-alone-on-both-GPUs
     still measured only **8.9/s** — nearly identical to the interleaved rate, disproving the
     context-switching hypothesis outright.
  8. **Red herring investigated and disproven via `nvidia-smi pmon`.** While running the
     canto_ft-alone stage, every `registry.snapshot()` debug log line showed exactly one
     device pool `in_use:1`, the other `in_use:0` — suggestive of serialization even across
     separate devices/GPUs. Directly measured with `nvidia-smi pmon -c 5` (no sudo needed):
     both canto_ft worker PIDs (one per GPU) showed 66-88% SM utilization **simultaneously**
     across all 5 samples — true parallel GPU execution confirmed. The log pattern was
     purely a timing artifact of when that debug line fires (right after a batch completes),
     not real serialization. `py-spy dump --pid <pid>` was attempted repeatedly for deeper
     stack-trace diagnosis and always failed with a permission error (`sudo -n` also fails,
     no password configured) — all diagnosis this session used `/proc/<pid>/wchan`,
     `/proc/<pid>/io`, `top -H`, and `nvidia-smi pmon` instead.
  9. **Root cause found via code reading, not experimentation.**
     `TranscribeWorker.forward_batch()` (`pipeline/nodes/asr.py`, faster-whisper/ctranslate2
     backend — used by canto_ft) does explicit sequential per-item decode
     (`return [self._transcribe_one(y16) for y16 in items]`) — no batched-tensor API — matching
     the legacy script's behaviour for golden-parity. This is an inherent architectural
     ceiling (~4.45/s/GPU), not a bug or a tunable parameter. Fully explains points 6-7.
  10. **`BatchedInferencePipeline` researched (owner instruction: use `agy`/`weir` +
      WebSearch) and ruled out.** `agy -p "..." --model "Gemini 3.1 Pro (High)"` plus two
      WebSearch queries converged on the same conclusion: `faster-whisper`'s
      `BatchedInferencePipeline` gives **no speedup** for our segments — they're already
      pre-cut to 3-20s, each fitting in ≤1 internal VAD chunk, so the pipeline's batching
      produces an effective batch size of 1. It also carries a confirmed accuracy/parity
      risk (GitHub issue #1179: "degrades transcription quality heavily" via lost
      cross-chunk context and different VAD-boundary chunking) — incompatible with this
      project's golden-parity discipline (Hard Constraint #7/#8-adjacent). A separate
      experimental method, `transcribe_batch_multiple_audios` (unmerged/recent PRs
      #1302/#1359), might suit batching multiple distinct short files together but is
      unproven — not pursued.
  11. **Decision: `canto_ft` retired (2026-07-13, owner confirmed via AskUserQuestion), same
      mechanism as `whisper_v3`'s 2026-07-10 retirement.** Cross-checked against existing
      calibration-review CER data: canto_ft measured in the same poor 17-36% band as the
      already-retired whisper_v3, vs. qwen3_asr's ~0.4% — same "slow AND inaccurate"
      profile. `ASR_MODELS["canto_ft"]["enabled"] = False`, added to
      `EXCLUDED_FROM_AGREEMENT`, `pipeline/cli.py`'s stale `--models canto_ft,whisper_v3`
      default fixed to `qwen3_asr,sense_voice`. 8 unit tests in `tests/test_asr_node.py`
      updated to reflect canto_ft's exclusion (mirroring the existing whisper_v3-exclusion
      test pattern) — full suite green afterward except 2 pre-existing, unrelated
      live-catalog staleness failures (see below). Full writeup in `DECISIONS.md`
      2026-07-13 entry. The already-running canto_ft stage (PID 1565755, ~2:08 elapsed,
      ~5.8-11万 segments' worth of now-retired-model rows written) was killed immediately
      to stop wasting GPU time once the retirement was confirmed.
  12. **New consequence, NOT yet resolved: `tier.assign`'s `auto_gold` gate has no
      confidence signal left.** `auto_gold` requires `agreement >= 0.95 AND
      canto_ft_confidence > 0.8` — canto_ft was deliberately chosen for that gate because
      it was the only active model with a real logprob-derived confidence (qwen3_asr/
      sense_voice both report a nominal `1.0` placeholder, explicitly rejected as a
      confidence source in the 2026-07-10 decision). With canto_ft retired,
      `canto_ft_confidence` is always `None` for new segments — `assign_tier()` already
      treats that as failing the gate (no code change needed, fails closed automatically),
      so **new segments cap at silver/bronze until a 2-model-agreement-only auto_gold
      threshold is adopted**. Owner's direction: default to qwen3_asr as primary, pick a
      new pure-agreement threshold (something higher than the current 0.95, since it's now
      the ONLY signal) — but **check real agreement-distribution statistics first**, don't
      guess a number. Needs a follow-up backfill/recompute of `asr_agreement` across the
      corpus excluding canto_ft (mirroring the 2026-07-10 whisper_v3 backfill), then a
      FINDINGS_ASR_AGREEMENT_THRESHOLDS.md-style distribution analysis, then an owner
      decision on the new bar. **Not started.**
  13. **A second, independent throughput bug found while restarting T15 with only the 2
      remaining models.** Running `qwen3_asr` + `sense_voice` interleaved on the same 2 GPUs
      (`--models qwen3_asr,qwen3_asr,sense_voice,sense_voice`) reproduced a suspiciously low
      combined rate (~16.9/s). `nvidia-smi pmon -c 5` showed the `sense_voice` workers at
      **0% SM across all 5 samples** — full starvation (not slow sharing) — while
      `qwen3_asr` held each device's `target=1` semaphore continuously. This differs from
      point 7's canto_ft-alone sequential test (which found NO benefit from avoiding
      contention, because canto_ft's own decode speed was already the binding constraint
      regardless): here, neither qwen3_asr nor sense_voice is inherently that slow, so the
      per-device semaphore contention genuinely is the bottleneck. Fixed by reverting
      `run_t15_asr_sequential.sh` to sequential-exclusive execution for the 2 remaining
      models (qwen3_asr, then sense_voice, canto_ft stage removed) — launched 2026-07-13,
      log `metadata/logs/t15_asr_transcribe_sequential_qwen_sense_20260713.log`.
  14. **A third throughput bug found the same day, in direct response to the owner's
      "is it possible to increase the GPU-Util for qwen-asr?" question — CLI `--batch`
      default (8) starved `Qwen3ASRWorker`'s tuned `max_inference_batch_size=64`.** The
      sequential run at the CLI default measured only ~17.4/s combined with 5-6GB/24.5GB
      VRAM per GPU (matching the batch≈8 region of the 2026-07-07 tuning curve in
      `load_model()`'s comment). Fixed by adding `--batch 64` to both invocations in
      `run_t15_asr_sequential.sh`, relaunched (PID 1617642, log
      `..._sequential_qwen_sense_batch64_20260713.log`). **Confirmed steady-state:
      42.6/s combined** (2.4× the batch-8 rate, above the 36.3/s historical benchmark),
      18-21GB VRAM + 50-62% SM per GPU, zero errors/OOM over 100k+ segments — qwen3_asr
      pass ETA ~3.5-4h, sense_voice pass after. Full writeup: DECISIONS.md 2026-07-13
      addendum. Structural fix (per-model `dispatch_batch` or raised CLI default) tracked
      as `docs/archive/PIPELINE_REVIEW_2026-07-13.md` Issue #19 / its Phase B2.
  **2 pre-existing test failures, unrelated to the canto_ft retirement itself** (confirmed
  by direct investigation, not swept under the rug): `test_asr_results_at_least_two_
  architectures_per_segment` (live-catalog test) currently fails because ~107,668 T15
  segments got a canto_ft-only asr_results row from the killed point-11 run before canto_ft
  was excluded — will self-heal once qwen3_asr/sense_voice cover those ids from the restarted
  run. `test_manifest_build_matches_expected_corpus_totals` fails because the corpus has
  grown beyond its hardcoded baseline tolerance from ongoing T15 tier/speaker work across
  several sessions (472,167 vs. baseline 458,843 + 5000 tolerance) — pre-existing drift,
  explicitly not to be "fixed" by guessing a new baseline until T15 fully lands and a
  deliberate re-export + verification pass is done (per the test's own docstring).
  15. **A fourth throughput bug, found while investigating why `sense_voice` ran at
      about the same speed as pre-fix `qwen3_asr` (~36/s) despite its documented ~105×
      RTF**: `SenseVoiceWorker.forward_batch()` passed `batch_size_s=300` to funasr's
      `AutoModel.generate()` — a parameter that is a **complete no-op** on the code path
      we actually take (`generate()` routes to plain `inference()` since no `vad_model`
      is configured; `inference()` only reads a literal `batch_size` kwarg, default 1;
      `batch_size_s` is exclusively consumed inside `inference_with_vad()`, never
      reached). Confirmed via log grep: 100% of ~38k logged steps showed
      `'batch_size': '1'` — every item decoded one at a time regardless of the 64-item
      chunks dispatched. **Fixed** (`pipeline/nodes/asr.py`): pass `batch_size=len(items)`
      instead. 53/53 tests in `tests/test_asr_node.py` pass (fixture updated to assert
      the real batch_size is passed). Full root-cause trace: DECISIONS.md 2026-07-13
      "`sense_voice` throughput bug" entry.
      **Applied 2026-07-13, owner confirmed kill+restart**: killed the pre-fix run (PID
      1753479/1617642, 94,720/578,849 done at kill time — that work is preserved, the
      restart resumed via the normal idempotent discovery anti-join, not from zero).
      Restarted `run_t15_asr_sequential.sh` (new PID 1772752); `qwen3_asr` correctly
      re-discovered 0 remaining rows and no-opped in ~1s (confirms its earlier pass was
      already complete), `sense_voice` picked up the remaining 479,264 segments. Log
      confirms the fix took: every `forward_batch()` call now shows `'batch_size': '64'`
      (was `'1'`), `rtf` dropped to ~0.001 (was ~0.010-0.017). Measured steady throughput
      **~87.8/s combined — 2.4× the pre-fix ~36/s**. Note: `nvidia-smi` showed low GPU
      utilization (0-4%) right after restart despite this throughput — the bottleneck
      may have shifted from GPU compute (now near-instant per 64-batch) to CPU-side
      audio load/feature-extraction between batches; not investigated further this
      session, worth a look if sense_voice throughput needs to go even higher later.
      Phase C auto-runner relaunched pointed at the new PID (background task `bbdphc24e`,
      confirmed waiting on 1772752) — will fire Phase C1+C2 once this pass finishes.
  16. **The "shifted bottleneck" from point 15 root-caused and fixed 2026-07-14 (owner-
      approved full suite, applies to FUTURE runs — the live T15 pass was left to drain
      on the old code)**: the low GPU utilisation was the decode+resample CPU stage
      running strictly serialised with the GPU forward (no overlap at either the
      supervisor or worker level). Three-part fix in `pipeline/nodes/asr.py` + CLI:
      (a) `_load_and_resample()` swapped scipy.resample_poly → `soxr` HQ (3.8× faster
      resample, measured on real corpus files); (b) `worker_main()` restructured into a
      3-stage threaded producer-consumer pipeline (stdin reader → preprocess pool →
      GPU+emit, bounded queues) so decode of batch N+1 overlaps the forward of batch N;
      (c) supervisor `worker_loop()` double-buffers dispatch (`--prefetch`, default 2,
      pool acquired around the send only; results matched by task_id), `--io-workers`
      default 8→16 passed through. 56/56 node tests green incl. 3 new supervisor
      regression tests; full-suite failures identical to the T15-writer-lock baseline.
      Full writeup: DECISIONS.md 2026-07-14. **Live-GPU validated the same day** (the
      point-17 suspend-wedge kill freed the writer lock earlier than planned):
      `--limit 512` → 512/512, 0 errors on both GPUs, then the T15 sense_voice remainder
      relaunched on the new code path (see point 17). Single-pass dual-model shared
      decode deliberately deferred until post-fix throughput data exists (owner decision
      2026-07-14).
  17. **T15's sense_voice pass wedged by a machine suspend/resume (~10:43 2026-07-14)
      and was killed a third time (owner-approved) — remainder relaunched on the new
      pipelined code.** The cuda:0 worker's main thread spun at ~85% of a core with 0%
      GPU after resume (wedged CUDA context); the supervisor burned one 64-segment batch
      per 600 s read-timeout from 10:52:59 (12 cycles / 768 segments errored — no
      asr_results rows written for those, so discovery re-surfaces them; zero loss).
      cuda:1's shard had already finished cleanly. Killed auto-runner first, then the
      T15 tree (wedged worker needed SIGKILL); verified lock free + 380k completed rows
      intact; ran the --limit 512 live validation of the point-16 code; relaunched the
      97,488-segment remainder on the new code (~85/s early rate on the longest-duration
      tail of the queue, log `metadata/logs/t15_sense_voice_remainder_pipelined_20260714.log`);
      re-pointed the Phase C auto-runner at the new supervisor PID. Full narrative:
      DECISIONS.md 2026-07-14 (second entry). **Future work**: supervisor should kill+
      respawn a worker after N consecutive read timeouts instead of feeding a wedged
      subprocess forever; avoid suspending the machine during GPU batch runs until then.
  **Future work worth doing** (not attempted, out of scope for tonight): batch
  `run_speaker_cluster`'s per-source `upsert_rows()` call into chunks (e.g. 5,000 rows,
  matching the `batch_size` convention every other node in this codebase already follows)
  instead of one `executemany` per whole source (538k+ rows in one call for `podcast`) —
  `speaker.cluster` is the one node that doesn't chunk its writes. This would very likely
  both fix the `run-many` starvation (each chunk's blocking window shrinks from tens of
  minutes to a fraction of a second) and make solo runs faster/more resumable. Worth doing
  before the NEXT time `speaker.cluster` needs to run concurrently with anything.
- **Effort**: large, mostly unattended GPU wall-clock (asr.transcribe) + several hours CPU
  wall-clock (speaker.cluster's upsert cost, unattended). **Depends on**: GPU availability;
  DuckDB writer free.
- **Follow-up**: once this backlog is scored by the current pipeline, compare its
  pass-rate/tier distribution against the original `pending_delete` classification to
  quantify how much the old legacy-ASR rejection was actually a false-negative problem —
  worth a `PROGRESS.md`/`DECISIONS.md` note either way.


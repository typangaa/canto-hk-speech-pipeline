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
  Phase B's `speaker_id_local`. 17 new tests (13 node + 4 manifest), full suite green. **Not
  yet run against the live catalog**: blocked by T14's chain_runner backlog pass holding the
  DuckDB write lock — run `pipe run speaker.gender --limit 20` smoke test then a full
  corpus-wide pass once that frees up, then re-export the manifest and report real
  male/female/unknown counts here before closing this out.
- **Depends on**: nothing. Independent of [[T41]]/[[T42]]/Speaker ID v2 Phase B/C/D.

(T15 — see `done_task.md`: fully drained, 2026-07-17)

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
- **Progress 2026-07-30 — real backlog available, lever (3) running live, lever (4) queued
  next**: new raw backlog confirmed (1,899 raw_files awaiting `ingest.probe`, 6,872 with zero
  `raw_segments`, latest download 2026-07-28, 1,663 in the trailing 7 days) — exactly the
  multi-hour GPU pass lever (4) has been waiting for. Kicked off
  `pipe chain run --only 1,2,3,4,5 --devices cuda:0,cuda:1` in the background (both GPUs
  95-98% utilized) to land the backlog through `segment.vad_cut` before ASR. **Plan once that
  reaches round 6**: pull `asr.transcribe`/`asr.agreement` OUT of `chain run`'s strict
  round-6-then-7 waterfall and run them instead via
  `pipe chain stream --upstream asr.transcribe --downstream asr.agreement` — this is the
  actual lever-(4) live-validation event flagged above as still outstanding. Resume
  `chain run --only 8,9,10,11,12` afterward (idempotent anti-join makes this safe — rounds
  6/7 will just no-op if `stream` already drained them).
  **Finding, not yet investigated**: round 3 (`segment.diarize`) logged 792 distinct `rthk`
  `.webm` raw files `soundfile`-unreadable ("Format not recognised"); the ffmpeg fallback in
  `pipeline/audio/bus.py` appears to recover them (diarize keeps producing turns for
  subsequent files, no fallback-failure lines seen) but this wasn't independently confirmed
  file-by-file. A separate, earlier "correlation read fail" warning (also ~792, likely
  `ingest.probe`'s metadata-correlation step, a different code path with no ffmpeg fallback)
  looks cosmetic but hasn't been traced to its exact call site. Worth a source-triage look at
  why this fraction of one source's recent downloads produce a container soundfile can't
  parse — not chased further this session, out of scope for T14/T44.
- **DuckDB single-writer lock note**: `metadata/corpus.duckdb` only allows one writer (in
  fact one connection at all, including read-only) at a time — a second `pipe run`/pytest
  invocation against the live catalog while `chain run` holds it open fails with
  `IOException: Could not set lock`. Not a bug, just a constraint to plan around: don't launch
  a second live-catalog process until the current one releases the file.
- **Lever (4) live-validated 2026-07-30 — found architecturally broken, not just untested.**
  Ran `pipe chain stream --upstream segment.vad_cut --upstream-args "--threads 32" --downstream
  pregate.snr --downstream label.suite --poll-interval 300` against the real round-4 backlog
  (~4,190 raw files remaining). Directly confirmed via a manual `pipe run pregate.snr --limit 1`
  invocation while `vad_cut` was mid-run: it fails immediately with the same
  `IOException: Could not set lock ... by PID <vad_cut>`. Every `stream_drain` poll hits this
  identically — `run_segment_vad_cut()` opens ONE connection at the top and holds it for its
  entire `ThreadPoolExecutor` batch (same convention as every node in this codebase, see
  `pipeline-node` skill's template), so no other process can even open a *read-only* connection
  until it exits. This isn't specific to the vad_cut/pregate.snr pairing — it applies to any
  lever-(4) upstream/downstream pair, since every node follows the same "hold one connection for
  the whole run" pattern. **Lever (4) as designed (separate OS processes each opening their own
  DuckDB connection) cannot achieve real overlap under DuckDB's single-writer file lock.** Killed
  the `stream_drain` wrapper (it was a harmless no-op every 5 min, not corrupting anything, just
  useless) and let `vad_cut --threads 32` continue alone — that half (thread-count bump from the
  default `min(16, 2*ncpu)` cap, on a 48-core/75%-idle-CPU box) is a real, valid win on its own.
  **Owner decision needed**: either (a) redesign lever (4) so upstream periodically closes/reopens
  its connection between internal batches (invasive — touches every node that would host one),
  (b) redesign it to run both nodes as coroutines inside ONE process sharing ONE connection
  (closer to how `run-many`'s round-2/round-11 pairings already work — but plain `run-many`
  doesn't re-poll a node's `discover()` mid-run, so a producer's newly-landed rows still wouldn't
  be picked up by a consumer that already snapshotted its own backlog at start; would need a new
  polling variant of the run-many adapter loop), or (c) drop lever (4) as a dead end and rely on
  lever (3)'s round-level `run-many` pairing only. No code changes made pending that decision —
  this paragraph is the live-validation result promised above, and it came back negative.
- **Lever (4) v2 ("colive") built + live-validated 2026-07-30 — option (b) above, done.**
  New `pipe chain colive` subcommand (`pipeline/tools/colive_runner.py` + `cmd_chain_colive`
  in `pipeline/cli.py`) replaces the broken cross-process `chain stream`: ONE process opens
  ONE DuckDB connection (same as `run-many`), runs the upstream node as a background
  `asyncio.Task` on `conn.cursor()`, and re-invokes the downstream node(s) via a fresh
  `conn.cursor()` on every poll interval while upstream is still alive, plus one final drain
  after it finishes — each poll's `discover()` re-snapshots, so newly-landed upstream rows get
  picked up without restarting anything. The missing piece flagged above (option (b)'s
  "would need a new polling variant") also required fixing `run_segment_vad_cut` and
  `run_pregate_snr` themselves: both blocked the event loop synchronously for their entire
  `ThreadPoolExecutor` batch (`fut.result()` / `pool.map()`, zero `await` in the hot loop), so
  even sharing one connection they'd have monopolized the loop and starved any co-scheduled
  coroutine — silently running "concurrently" but not actually overlapping. Fixed by swapping
  to `await asyncio.wrap_future(fut)` (vad_cut) and `await asyncio.gather(*(loop.run_in_executor(...)))`
  (pregate.snr) — same processing order and semantics, just cooperative. This also fixes real
  overlap for every *existing* `run-many` pairing involving these two nodes, not just colive.
  Live run: killed the old sequential vad_cut (PID 333821, 500/4190 files done, safe restart —
  anti-join discovery preserved all completed work) and its wait-then-run-many watcher, then
  launched `pipe chain colive --upstream segment.vad_cut --upstream-args "--threads 32"
  --downstream pregate.snr --downstream label.suite --poll-interval 60`. Confirmed in
  `metadata/logs/chain_colive_20260730T074941Z.log`: `Poll 1` fired 60s after upstream launch
  while vad_cut was still mid-batch, and `pregate.snr`/`label.suite` (GPU workers, PANNs/mms-lid/
  pyannote loading) started processing their own backlogs (1,519,458 and 334,540 rows
  respectively — both far larger than just what vad_cut had freshly written, so this run is
  also draining a large pre-existing backlog, not just new trickle) concurrently with vad_cut's
  32-thread CPU work, with vad_cut still producing `files done` log lines throughout. Covered
  by `tests/test_colive_concurrency.py` (6 tests: pure poll-engine behavior + proof that both
  fixed node functions yield control mid-batch + an end-to-end vad_cut+pregate.snr colive
  integration test). Full `pytest tests/` run clean except pre-existing real-catalog smoke
  tests that always fail while any writer holds the DB lock (unrelated to this change).
- **Colive CPU-oversubscription finding 2026-07-30 — lock problem solved, but CPU-bound nodes
  starve each other when co-scheduled.** After a few hours live, user reported all three nodes
  "slower than normal". Checked `uptime`/`ps`: load average 70-87 on a 48-core box, 254-286
  threads inside the single `chain colive` process (`ls /proc/<pid>/task | wc -l`). Root cause
  traced to `speechmos/dnsmos.py`'s `ort.InferenceSession(self.primary_model_path)` calls (used
  by `pregate.snr`'s DNSMOS gate) — created with no `SessionOptions`, so onnxruntime defaults
  `intra_op_num_threads` to all-CPU-cores per session; this matches the project's already-known
  gotcha ("DNSMOS onnxruntime oversubscribes ~47 thr/proc") and is *why* `filter.acoustic`
  (the older DNSMOS consumer) deliberately uses subprocess workers instead of a thread pool —
  see `pipeline/nodes/segment.py`'s `segment.vad_cut` docstring (~line 84-90), which explains
  the subprocess-vs-threadpool tradeoff for exactly this reason but wasn't applied when
  `pregate.snr` was written. Tested 3 live combos (kill+relaunch `chain colive`, ~15min each
  for a stable rate reading):
  | combo | vad_cut | pregate.snr | label.suite | threads | load avg |
  |---|---|---|---|---|---|
  | 32/32 (original) | 0.1/s | 6.0/s | 2.1/s | 286 | 70.6 |
  | vad_cut=8, pregate=8 | worse (no 50-file line in 15min) | 8.7/s | 6.5/s | 254 | 75-87 |
  | vad_cut=32, pregate=8 | still starved | <6.0/s | 8.5/s (best) | 278 | 61-66 |
  Key result: **vad_cut is CPU-starved in every combo tested, regardless of its own `--threads`
  value**, whenever `pregate.snr` is co-resident — the onnxruntime session's fixed internal
  thread pool (not `pregate.snr`'s own `--threads`) is the actual contention source, so shrinking
  `pregate.snr`'s Python-level thread count only partially helps. Reducing `pregate.snr`'s
  threads alone *does* clearly help `label.suite` (2.1/s -> 8.5/s) and `pregate.snr` itself
  (6.0/s -> 8.7/s at 8/8) since both are lighter on CPU than vad_cut's Silero VAD inference.
  **Changed strategy**: colive's actual value is "no DuckDB lock conflict", not "everything must
  run in the same time window" — since vad_cut's remaining backlog (~2048 raw files) is small
  vs. `pregate.snr`'s (1.5M+ rows), split into two sequential phases in ONE writer lineage
  instead of forcing a 3-way overlap: **Phase 1** — `pipe run segment.vad_cut --threads 32`
  alone (no colive, no downstream), confirmed back to full historical speed (0.43-0.5 files/s,
  4-5x the colive-combo rate, load avg dropped to ~13.6, threads down to 174) once it isn't
  sharing cores with `pregate.snr`'s DNSMOS. **Phase 2** (auto-chained via a watcher script
  polling `ps -p <phase1_pid>` every 30s, launches on Phase 1 exit) — `pipe run-many pregate.snr
  --threads 8 -- label.suite`, no vad_cut in the mix at all, so both downstream nodes get the
  full CPU budget `pregate.snr`'s DNSMOS needs without vad_cut contention.
  **Root cause fixed 2026-07-31** (same session, user asked "why can't we just cap
  pregate.snr's thread pool" — turned out we already had a proven pattern for exactly this).
  `pipeline/nodes/filter.py` already has `_build_capped_dnsmos(threads, gpu_id=None)`
  (line ~611) for `filter.acoustic`'s subprocess workers — builds a `DNSMOS` instance directly
  (`DNSMOS.__new__` + manual `onnx_sess`/`p808_onnx_sess` assignment) with an explicit
  `ort.SessionOptions(intra_op_num_threads=threads, inter_op_num_threads=1)`, bypassing
  `speechmos.dnsmos.run()`'s uncapped module-global lazy singleton entirely — no
  monkeypatching of `onnxruntime.InferenceSession` needed (that's what the old "not safe across
  threads" caution was about; this sidesteps it by never touching the global class). onnxruntime
  sessions are documented thread-safe for concurrent `.run()` calls, so ONE such capped instance,
  built once before `pregate.snr`'s `ThreadPoolExecutor` starts (single-threaded context — safe),
  can be shared by every worker thread. Wired into `pregate.snr`: `_pregate_one()` gained an
  optional `dnsmos_instance` param (falls back to the old uncapped `speechmos.dnsmos.run()` path
  when `None`, so direct unit-test calls are unaffected); `run_pregate_snr()` gained
  `dnsmos_threads: int = 4`, builds `_build_capped_dnsmos(dnsmos_threads)` once (only when
  `min_dnsmos > 0`, only after the empty-backlog early-return so zero-row test/prod runs never
  pay for it) and passes it into every `_task()` call. New CLI flag `--dnsmos-threads` on
  `pipe run pregate.snr` (default 4, both the standalone command and the `run-many`/`colive`
  adapter). Sanity-checked standalone (`_build_capped_dnsmos(2)` + a synthetic sine wave through
  `instance(wav, sr, False)` — returns a valid `ovrl_mos`/`sig_mos`/`bak_mos`/`p808_mos` dict).
  Two `tests/test_colive_concurrency.py` fakes needed their `_fake_pregate_one` signature
  widened for the new trailing param, and switched to `min_dnsmos=0` (they test event-loop
  yielding, not DNSMOS scoring, so they don't need a real session built at all). Full
  `pytest tests/` clean (657 passed, same pre-existing lock-dependent failures as before, this
  time because Phase 1's `segment.vad_cut` PID 427760 held the catalog open — confirmed
  unrelated by the identical `IOException: Could not set lock ... by PID 427760` traceback on
  every failure).
  **Live-validated 2026-07-31, same session — 3-way colive retried with the fix, result:
  partial win, two-phase split kept.** User asked to go back to full 3-way parallel now that
  the session cap exists. Restarted `chain colive --upstream segment.vad_cut --threads 32
  --downstream pregate.snr --threads 8 --dnsmos-threads 4 --downstream label.suite
  --poll-interval 60` (log `metadata/logs/chain_colive_20260731_fixed_v32p8d4.log`) and
  measured ~35 minutes:
  | node | rate | vs. best pre-fix combo |
  |---|---|---|
  | `label.suite` | **13.0-13.3/s** (new best) | 8.5/s |
  | `pregate.snr` | 4.9/s (steady 5000->10000) | 8.7/s (at 8/8, worse than this fix's 32/8/4) |
  | `vad_cut` | **0.024/s** (50/580 files in 35min) | still effectively stalled either way |
  `label.suite` clearly benefits from the cap (best result across every combo tested, pre- or
  post-fix). `pregate.snr` itself got a *worse* number than one earlier uncapped combo (8/8 hit
  8.7/s) — capping `intra_op_num_threads=4` trades away DNSMOS's ability to burst across more
  cores per call in exchange for not starving everyone else; net negative for `pregate.snr`'s
  own throughput in isolation, net positive for the system. `vad_cut` is still essentially
  stalled — `ps aux` during the run showed why the DNSMOS cap alone wasn't enough: besides
  `pregate.snr`/`label.suite`, `vad_cut`'s own per-file ffmpeg-fallback subprocesses (spawned for
  every `.m4a`/`.webm`/`.mp4` `soundfile`-unreadable raw file, ~106 in 35 min this run),
  `label.suite`'s two GPU-worker processes' own CPU-side data loading (~17% each), and an
  **unrelated process on the same machine** (`canto_tts.api.app` API server, ~31% CPU) were all
  competing for the same 48 cores. The DNSMOS session was A source of the original
  oversubscription, not the ONLY one — fixing it materially helped `label.suite`/`pregate.snr`
  but doesn't clear enough headroom for `vad_cut` to also get a fair share.
  **Decision: kept the two-phase split**, now with the DNSMOS fix folded into phase 2. Killed
  the 3-way colive (PID 472236) and its `label.suite` workers, relaunched `segment.vad_cut
  --threads 32` standalone (PID 491934, small remaining backlog — 580 raw files, ETA ~20min at
  the ~0.43-0.5/s standalone rate already confirmed once before) with a second watcher
  (`phase2_watcher_b.sh`, background PID 492645, polls `ps -p 491934` every 30s) queued to
  auto-launch `pipe run-many pregate.snr --threads 8 --dnsmos-threads 4 -- label.suite` on exit —
  this time the watcher explicitly passes `--dnsmos-threads 4` (the CLI default already covers
  it, but written explicitly here for clarity/auditability). **Open question for whoever next
  revisits this**: could `vad_cut`'s per-file ffmpeg-fallback subprocess cost be reduced (e.g.
  cap ffmpeg's own thread/CPU usage per invocation, or batch-transcode the `rthk`
  `.webm`/`.m4a`/`.mp4` sources into a directly-`soundfile`-readable container once up front
  instead of falling back on every VAD-cut pass) — that's the still-open, uninvestigated finding
  from earlier in this same T14 thread, and now confirmed to be a real contributor to the
  3-way-colive CPU contention, not just cosmetic log noise.
  Considered switching the catalog off DuckDB entirely (JSON / SQLite) to sidestep the
  single-writer lock — rejected: JSON has no concurrency safety at all, and SQLite has the
  identical single-writer-across-processes limitation (WAL mode only helps reader/writer
  overlap within its own model, not multi-writer), so it would not solve the actual problem
  and would sacrifice DuckDB's columnar analytics performance for nothing.
- **What**: measured during the T7 chain resume run — `asr.agreement` (CPU-only stage)
  used only 471% CPU (4.7 of 48 cores, `load average` 7.06/48); during the preceding
  `asr.transcribe` stage each GPU sat at pool `target=1` using only ~2.7GB/24GB VRAM per
  model. The `run_t7_chain.sh`-style orchestration also runs every stage as a strict
  waterfall (`ingest.probe` → ... → `tier.assign`, each fully blocking the next), so GPUs
  are 100% idle during every CPU-only stage and CPU cores are ~90% idle during every
  GPU-only stage — despite `pipe run-many` (all 23/23 node call sites have `conn=`
  injection, confirmed done 2026-07-07 per `docs/ORCHESTRATOR_PLAN.md` line 3 — **T8 above
  was stale, already fully done, moved to `done_task.md`**) already providing the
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

- **`segment.vad_cut` own CPU-oversubscription fix, landed 2026-07-31** — same
  session as the DNSMOS cap fix above, second root cause found independently (not
  via agy-gemini, via reading our own cached upstream repo directly):
  `torch.hub.load("snakers4/silero-vad", "silero_vad", ...)` (the entrypoint
  `_get_vad_model()` in `pipeline/nodes/segment.py` uses) does **not** call
  `torch.set_num_threads(1)` automatically — only the newer `load_silero_vad()`
  package function does, via a different import path we don't use. Verified
  directly against `~/.cache/torch/hub/snakers4_silero-vad_master/`: the
  upstream README, `tests/test_basic.py`, every example notebook, and
  `src/silero_vad/model.py` itself all call `torch.set_num_threads(1)` explicitly
  as required usage for multi-threaded batch inference. Without it,
  `torch.get_num_threads()` defaults to `os.cpu_count()` (24 on this machine) and
  every `vad_cut` worker thread's forward pass contends for the same global torch
  intra-op pool — same oversubscription anti-pattern as the uncapped DNSMOS
  session, just via torch's global pool instead of N independent onnxruntime
  sessions. **Fix**: added `torch.set_num_threads(1)` in
  `run_segment_vad_cut()` (pipeline/nodes/segment.py, right before the
  `_get_vad_model()` pre-load call, before any worker thread starts). One line,
  zero effect on VAD output/segmentation results, pure performance fix. Verified:
  `pytest tests/test_segment_node.py tests/test_colive_concurrency.py
  tests/test_run_many.py -q` → 63 passed. Landed while `vad_cut`'s own backlog
  was fully drained (513/513 done, 0 errors) so no live process was disrupted.

- **VAD model research, 2026-07-31 — conclusion: keep Silero VAD, no swap.**
  Researched via `weir chat agy-gemini` (online search) then independently
  re-verified/corrected via direct code reads + WebSearch:
  - **We are already on Silero VAD v6.2.1** (confirmed via
    `~/.cache/torch/hub/snakers4_silero-vad_master/pyproject.toml`) — the
    current latest release line. v6.0 (2025-08-25) claims 16% fewer errors on
    noisy real-life audio and 11% fewer on multi-domain validation vs. prior —
    directly relevant to our noisy YouTube/podcast/BGM sources, and we get this
    for free with no code change. **Caveat**: `torch.hub.load(...,
    trust_repo=True)` only pulls `master` once and caches it forever locally —
    it will NOT auto-update if upstream ships v6.3+ later; would need
    `force_reload=True` or a cache clear to pick up a future release.
  - Corrected one inaccurate claim from the first-pass agy-gemini report: the
    `OnnxWrapper` class Silero's own `torch.hub` entrypoint returns is **not**
    safely shareable across concurrent threads as originally suggested — its
    `self._state`/`self._context` are mutable instance attributes mutated
    on every `__call__`, verified by reading
    `src/silero_vad/utils_vad.py:OnnxWrapper.__call__` directly. Only the raw
    `ort.InferenceSession.run()` call itself is thread-safe with externally
    managed state; the convenience wrapper is not. This matters for evaluating
    option (1) below.
  - Verified independently (WebSearch): TEN VAD's Apache-2.0-plus-non-compete
    clause against Agora is real (not worth the licensing complication for a
    marginal gain); Picovoice Cobra's "phone-home" framing from the first pass
    was overstated — Picovoice's own docs claim full air-gapped operation is
    supported — but it remains proprietary/AccessKey-gated, a downgrade vs.
    zero-dependency MIT Silero regardless. VoxLingua107's Cantonese (`yue`)
    coverage claim could not be confirmed either way — flagged as unverified,
    not asserted. 2026 landscape scan found no new open-source VAD that beats
    Silero for this use case — WebRTC/Silero/Cobra remain the standard
    top three, unchanged.
  - **Two follow-up options identified, both deferred — owner to prioritize
    later:**
    1. **JIT → ONNX shared session** (share one `InferenceSession` across
       worker threads instead of one PyTorch JIT model copy per thread via
       `_vad_tls`). **Recommended: do NOT do this.** The oversubscription
       problem that motivated it is already fixed by the
       `torch.set_num_threads(1)` change above. Doing it "correctly" requires
       bypassing `OnnxWrapper` entirely and hand-rolling per-thread `h`/`c`
       state management against the raw ONNX graph — real implementation
       complexity/risk for an uncertain payoff (memory savings are trivial,
       ~2MB × thread count; any inference-speed gain is unverified for our
       chunked usage pattern). `vad_cut`'s actual bottleneck is the
       ffmpeg-fallback subprocess cost (rthk `.webm`/`.m4a`/`.mp4`, flagged
       earlier in this section) and per-file I/O, not VAD forward-pass compute
       — effort is better spent there if `vad_cut` throughput is revisited.
    2. **Cantonese-specific VAD tuning**: `threshold=0.40-0.45` (from default
       0.5, to avoid dropping quiet sentence-final particles like 啦/㗎/咩/呀),
       `speech_pad_ms=200-250` (currently unset, i.e. Silero's low default —
       add safety margin at clip boundaries), `min_silence_duration_ms=400-500`
       (from current 300, to avoid splitting on BGM-obscured micro-pauses in
       broadcast sources). Unlike (1), this changes actual segmentation
       *output*, not just performance — affects where clips get cut for every
       raw file processed after the change. **Recommended: worth doing, but
       validate before flipping the corpus-wide default** — no existing
       ground-truth check for segmentation-boundary quality (unlike T9's
       `centroid_cosine` falsification check). Plan: (a) make these three
       values configurable instead of hardcoded in `_get_vad_segments_in_window()`
       (`pipeline/nodes/segment.py` ~line 280-330), (b) run a small non-catalog
       comparison (3-5 raw files, old vs. new params, inspect clip
       count/duration distribution and spot-check a few clip tails for
       truncated particles) before changing the production default. Low
       urgency right now — `vad_cut`'s backlog is fully drained as of
       2026-07-31, so no in-flight processing is affected either way; only
       matters for raw files ingested from here on.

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

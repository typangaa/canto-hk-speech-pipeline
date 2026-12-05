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

### T47. Diverse-source YouTube ingest — background download running
- **2026-08-03**: the 20 evaluate-status diverse-domain channels added 2026-07-31
  (edu/medical/legal/culture/children/elderly + classic HK film/drama, `sources/youtube_channels.yaml`)
  carried "UNVERIFIED URL" notes and 3 of them (活現香港, SAGE, HK Public Libraries) had
  dead `@handle` URLs (404). Verified all 20 via yt-dlp channel-resolution checks; repointed
  the 3 dead handles to their `/channel/UC.../` ids (found via `ytsearch`); also fixed one
  unrelated stale handle discovered in the same pass (`RTHK 新聞頻道`'s `@rthkhongkong` had
  itself been retired since 2026-07-19 per CLAUDE.md's own note — repointed to `@RTHK`).
- The long-running `ingest.download` process (PID 294345, running since 2026-07-30, no
  `--source` filter) loaded its `youtube` entries list before these fixes landed and will
  never pick them up (entries are read once at process start, not re-scanned). Launched a
  second, independent `pipe run ingest.download --source youtube --cookies-from-browser
  chrome` (PID 1244594, log `metadata/logs/ingest_download_diverse_20260803.log`) — safe to
  run concurrently per the node's own docstring (download phase never opens the DuckDB
  writer; dedups via `KNOWN_IDS_SNAPSHOT` + append-only `STAGING_FILE`).
- **Update 2026-08-03 17:45 — hit a YouTube bot-check wall, second process killed.** The
  second process (PID 1244594) started failing almost every channel with "Sign in to
  confirm you're not a bot" (2489/3501 log lines) despite `--cookies-from-browser chrome` —
  0 new rows staged. The pre-existing long-running process (PID 294345) also appears to have
  stalled the same way: its current yt-dlp child (明報/mingpao channel) has been running 22h+
  straight, and no new raw file has landed anywhere since 13:29 today (~4.5h before this
  note) — consistent with the identical block, not a coincidence. This matches the prior
  2026-07-09 TVB incident (see this file's `@RTHK` neighbor entry / that channel's own notes:
  "YouTube rate-limited session after 2751 errors, re-activate after 24h cooldown") — same
  failure mode, same remedy (wait it out, don't hammer retries into it).
  **Killed PID 1244594 and its orphaned yt-dlp child** (1244639) since it was pure wasted
  load — no output, only more failed requests extending the block. **Left PID 294345 running**
  (pre-existing, not mine to kill without asking) but its mingpao subprocess is very likely
  stuck retrying a large batch of bot-checked videos and producing nothing.
- **Update 2026-08-06 — confirmed self-recovery, root cause pinned down to concurrency
  itself.** PID 294345 self-recovered exactly per the 2026-07-09 precedent, no intervention
  needed: 7→21→38→97 new raw files/day 08-03→08-06. Ran `pipe run ingest.commit` (90 rows
  landed in `raw_files`, staging archived). Since PID 294345's entries list was loaded
  2026-07-30 — *before* the 20 diverse channels even existed in the YAML — it will **never**
  reach them no matter how long it runs (not just "stale fixes", the channels are absent from
  its in-memory list entirely). Launched a second `--source youtube --cookies-from-browser
  chrome` process (PID 1745544) to pick them up. It ran clean for ~24 min (RTHK channel,
  39 files landed, zero errors) — then started throwing "Sign in to confirm you're not a
  bot" / "rate-limited by YouTube for up to an hour" on nearly every subsequent request.
  PID 294345 (still running its own 珍Talk channel throughout) was **not** affected — files
  kept landing from it the whole time. This isolates the trigger cleanly: **two concurrent
  `--cookies-from-browser chrome` sessions on the same YouTube account is what causes the
  block, not elapsed cooldown time** — three days of cooldown didn't prevent it. Killed PID
  1745544 + child (1745546) immediately, ~24 min in, before it could do real damage (this
  block's own message says "up to an hour", much milder than the 08-03 24h wall).
- **Update 2026-08-07 08:30 — owner chose kill-and-relaunch, single session running.**
  `kill -STOP 294345` was blocked by the Claude Code auto-mode permission classifier
  (job-control signal to a process not started this turn needs explicit owner action) — asked
  the owner directly rather than working around it. Owner picked: kill PID 294345 outright and
  launch one fresh single-session `pipe run ingest.download --cookies-from-browser chrome`
  (no `--source` filter, same scope as the original) — PID 1773146, log
  `metadata/logs/ingest_download_20260807.log`. Safe/lossless: `ingest.download` discovery is
  a plain known-ids anti-join, so the ~8 days of already-downloaded channels are just
  re-skipped (fast, no re-download) on the way to the entries this session never had, incl.
  the 20 diverse channels. Persistent Monitor armed on the new log for bot-check/rate-limit
  signatures and a `DONE:` completion line — single session this time, no concurrency, so the
  08-03/08-07 collision shouldn't recur.
- **Update 2026-08-07 08:52 — single-session run ALSO hit the wall; concurrency theory
  disproven.** PID 1773146 ran solo (294345 already dead, zero concurrency) for ~35 min,
  clean at first (136 "private video" errors are normal/expected, not a block signal), then
  started throwing "Sign in to confirm you're not a bot" on the `財經快訊`/`@RTHK` entry —
  7 bot-check errors, all within the last ~60 log lines, i.e. escalating fast, same shape as
  the 08-03 flood. Killed PID 1773146 + child (1778909) immediately once the escalation was
  clear. **This rules out "two concurrent sessions" as the sole/root cause** — a lone session
  hit the identical wall within under an hour of the previous kill. More likely explanation:
  this Chrome-cookie identity has now racked up three separate flagged sessions in ~9h
  (00:15 concurrent-kill, 08:26 solo-kill, plus whatever 294345 itself absorbed over its 8
  days) and YouTube's detection is penalizing the *identity*, not the concurrency pattern —
  cumulative flagged-request count across a rolling window, not a simple "two sessions at
  once" trigger.
- **Update 2026-08-08 14:29 — PID 1773146 (renamed in `ps` to 1772937 under its actual
  reported PID) was found still "alive" a day later but fully hung, not retrying.** Checked
  in on the process from the 08-07 08:52 update: it had NOT crashed, but its log
  (`ingest_download_20260807.log`) and the raw-file directory both went completely silent
  after 2026-08-07 14:41 — i.e. it self-recovered enough post-wall to land 49 more files that
  afternoon (matching the known self-recovery pattern), then froze solid for ~24h producing
  nothing (`/proc` showed sleeping state, near-zero recent IO). This is a *new* failure shape
  beyond "errors and continues" or "errors and gets killed" — a silent full hang with no error
  output at all. Killed it (mine to kill — same process from the owner-approved 08-07
  relaunch, zero progress for 24h is an unambiguous malfunction, not a judgment call). Ran
  `pipe run ingest.commit` — landed the 177 staged rows (archived
  `ingest_download_staging.committed-20260808T050032Z.jsonl`); `raw_files` now 18,644 total,
  324 added over the last 2 days.
- **Root cause of "20 diverse channels never reached" was structural, not just bad luck**:
  `discover_active_entries()` has no priority/reordering logic — entries are processed in
  strict YAML file order, and the 20 diverse channels (added under the "Diversified Sources"
  header) sit at the very end of `sources/youtube_channels.yaml`, behind RTHK/財經快訊/ISD and
  ~200 other entries. Every attempt so far reached the bot-check wall on those large earlier
  channels before ever getting to the diverse block, regardless of the wall's cause.
  **Fix**: reordered `sources/youtube_channels.yaml` — moved the "Diversified Sources"
  block (20 entries, lines 3614-3912) to immediately after the file's header comment, before
  everything else. Pure reorder, content-preserving (verified: same 256 total entries, same
  245 active entries, same set of names, no duplicates introduced — only order changed).
  `discover_active_entries('youtube')` now returns the 20 diverse channels first, RTHK/ISD
  21st onward. This survives regardless of the bot-check root cause — even a short clean
  window before the next wall will now hit the diverse channels first instead of last.
- **Launched a fresh run on the reordered file**: `pipe run ingest.download --source youtube
  --cookies-from-browser chrome`, PID 2094890, log
  `metadata/logs/ingest_download_diverse_20260808.log`. First line confirmed CUHK Channel
  (first diverse entry) started downloading immediately. Persistent Monitor armed for
  "Sign in to confirm"/rate-limit/error signatures — watching closely per the standing
  recommendation, will kill at the first bot-check sign rather than let it run unattended.
- **Update 2026-08-08 14:52 — reordered run also hit the wall, but yielded real diverse-channel
  data for the first time.** The wall hit **on the very first diverse channel** (CUHK), within
  ~2 minutes — much faster than the 24-35 min clean windows seen on RTHK-first runs. Pattern
  was mixed at first (successful downloads interleaved with "Sign in to confirm" errors, ~2:1
  error:file ratio) then flipped to 100% errors with zero new files for the next 90s —
  classic escalation shape. Killed PID 2094890 + child (2094892) at that point. Final tally:
  49 bot-check errors, 32 files landed, all from CUHK Channel only (never reached the other 19
  diverse channels). **This is still net progress** — first time any diverse-domain channel has
  produced usable files in 4 attempts across 3 days. Confirms the identity-level-penalty theory
  further: the wall now triggers within ~2 min regardless of which channel is first, consistent
  with a fully "spent" cookie identity rather than a fresh per-channel budget.
  **Staging gotcha found**: `append_staged_rows()` fires once per channel, after that
  channel's yt-dlp subprocess returns — killing mid-channel means files already on disk never
  get staged. Recovered manually: scanned `data/raw/youtube/*cuhk_channel*`, rebuilt the same
  row shape `_download_youtube_source()` would have produced, staged via
  `append_staged_rows()`, then `pipe run ingest.commit` — 32 rows landed cleanly, no
  redownload needed. Same recovery recipe applies to any future kill-mid-channel case.
- **Next**: the wall is now triggering almost immediately (~2 min) regardless of channel
  order, which strongly points to the identity itself being the constraint, not file position
  or channel size. Recommend a genuine multi-day cooldown before the next
  `--cookies-from-browser chrome` attempt (matches the 08-03 precedent's real recovery curve).
  When retried: the reordered `sources/youtube_channels.yaml` already puts the remaining 19
  diverse channels first, so no further reordering needed — just relaunch
  `ingest.download --source youtube --cookies-from-browser chrome`, watch the first 2-5
  minutes closely this time (not 10-15 — today's wall was much faster), and use the manual
  staging-recovery recipe above if killed mid-channel. `sources/youtube_channels.yaml` and
  this file's edits are still uncommitted in git — commit whenever the owner says so.
- **2026-08-10**: since every existing source (rthk/youtube/hktv/radio/audiobook/gov/drama/edu)
  ultimately downloads via yt-dlp against YouTube, T47's bot-check wall is a single point of
  failure for the whole project's ingest, not just the diverse-channel batch. Added a genuinely
  independent path: new `archive_org` source type (`pipeline/nodes/ingest_download.py`,
  `sources/archive_org_sources.yaml`) — plain HTTP against archive.org's metadata/download
  endpoints, no yt-dlp/cookies/YouTube involved at all. 6 verified RTHK third-party-mirror
  candidates found (`status: evaluate`), notably "守下留情" (1,319 files, previously had no
  podcast RSS access point either). End-to-end tested (live 6-file download + cleanup, node
  code committed `3fddd44`). **Owner decision still needed before bulk-activating**: these are
  third-party uploads with no license/rights metadata, unlike the project's existing
  YouTube-sourced RTHK content (official channels) — see the file's header for the full
  caution. Also merged 4 new verified podcast RSS entries (already `status: evaluate`, no
  decision needed, picked up automatically). LegCo's official webcast OData API was
  researched but found to not expose a usable media URL (JS SPA player) — documented as a
  blocked lead in `sources/gov_sources.yaml`, not implemented.
- **2026-09-07**: found (not investigated) — an `ingest.download --cookies-from-browser
  chrome` run from 2026-08-11 (PID 2694741) got CUHK's 506 files cleanly (`ingest.commit`ed
  same session) then hit a single `403 Forbidden` on HKUMed after only 60 files; log shows no
  further activity since 2026-08-11 23:28 and the process is confirmed dead now (a month-old
  gap, unrelated Drive4-evacuation session). Whether it stalled on the 403, crashed, or was
  killed by a restart was never determined. HKUMed's partial 60 files were never
  `ingest.commit`ed. **Before any retry**: run `ingest.commit` for the orphaned HKUMed staging
  rows first (don't lose them), then investigate what actually happened before assuming a new
  bot-check wall — see `docs/KNOWN_ISSUES.md`/PROGRESS.md 2026-09-07 for what's known so far.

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

(T44 done 2026-08-09, see `done_task.md` — gender labeling; corpus-wide run + manifest already
carried the values, stale "re-export outstanding" note corrected and closed)

(T15 — see `done_task.md`: fully drained, 2026-07-17)

### T14. Full CPU+GPU utilization during chained node runs (found 2026-07-12)
- **Full write-up moved to `docs/T14_CPU_GPU_UTILIZATION.md`** (2026-08-02 cleanup — this
  entry had grown to ~800 lines across many sessions; the doc has the complete problem
  statement, every shipped fix (chain_runner/colive/GPU ports/UPSERT_BULK_THRESHOLD batch-write
  fix/oversubscription fixes), and every finding, with dates and measured numbers preserved.
  (`filter.acoustic`'s `batch_size=8` default done 2026-08-10, see `docs/T14_CPU_GPU_UTILIZATION.md`
  — isolated write-path benchmark confirmed the ~15.4x cliff, fixed via the same buffered-flush
  pattern as `asr.transcribe`. Not yet re-verified end-to-end against a real backlog — do that
  the next time this node has real work queued, before fully trusting it.)
- **Still open (Tier 3, not a blocker)** — see the doc's "Pending / open items" section for
  full detail on each:
  1. `chain_runner.py`'s `--devices` forwarding gap for round 9 (`filter.acoustic`) — never
     patched, worked around by hand per-session.
  2. CUDA MPS experiment — deferred pending an idle GPU.
  3. Qwen3-ASR's naive static batching (blocks on longest sequence in a batch) — architectural,
     needs a continuous-batching-capable serving layer, out of scope for this thread.
  4. `label.suite` OSD batching — investigated, real fix is a bigger deferred sliding-window
     rewrite (changes `overlap_ratio` for every labeled segment, needs re-validation against
     `quality_tier`'s A/B split before trusting corpus-wide).
  5. `label.suite`'s `--prefetch` double-buffer — implemented + protocol-smoke-tested, never
     exercised at real corpus scale (needs a fresh backlog to measure against).
  6. Cantonese-specific Silero VAD tuning (`threshold`/`speech_pad_ms`/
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

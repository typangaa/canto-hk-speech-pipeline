# T14 — Full CPU+GPU Utilization During Chained Node Runs

> Consolidates the full `pending_task.md` T14 thread (found 2026-07-12, most recent update
> 2026-08-01 — ~800 lines across many sessions) into one durable reference. `pending_task.md`
> now only carries a short pointer + the still-open items; this doc is the source of truth for
> what was tried, what shipped, what was measured, and what's still open. Tier 3 (engineering
> cleanup) in `pending_task.md`'s classification — never a hard blocker on corpus growth.

## Problem statement (2026-07-12)

Chained node runs (`run_t7_chain.sh`-style orchestration, later `pipe chain run`) executed
every stage as a strict waterfall — GPUs sat 100% idle during CPU-only stages
(`asr.agreement` measured at only 471% CPU / 48 cores) and CPU cores sat ~90% idle during
GPU-only stages (`asr.transcribe` used only ~2.7GB/24GB VRAM per model, pool `target=1`).
`pipe run-many` already existed as a mechanism to run independent nodes concurrently under one
shared DuckDB connection (confirmed fully wired 2026-07-07), but the chain orchestration wasn't
using it across stage boundaries.

Four candidate levers were identified, in ascending cost/risk:
1. **GPU pool `target` bump** — list a device twice (`cuda:0,cuda:0,cuda:1,cuda:1`) to run 2+
   concurrent workers per GPU, given ~11%-VRAM-per-model headroom on a 24GB card.
2. **CPU-stage internal parallelism** — audit CPU-only nodes lacking a `--workers` option.
3. **Overlap independent stages via `run-many`** in the chain script itself.
4. **(Bigger lift) Streaming pipeline via poll loop** — let downstream CPU stages drain
   newly-landed rows continuously while an upstream GPU stage is still running, instead of
   waiting for the whole GPU stage to finish first.

Owner approved doing levers (3)+(4) on 2026-07-16. Lever (1) was never picked up (superseded —
see the GPU-port results below, which made per-GPU worker-pool sizing the more direct lever).
Lever (2) was tested once (`filter.acoustic --workers/--threads`, 2026-07-12) and closed
immediately — see [Lever 2](#lever-2--cpu-stage-internal-parallelism-tested-closed) below.

---

## ✅ Shipped

### Lever 3 — `pipe chain run`
`pipeline/tools/chain_runner.py`, committed 2026-07-17. Replaces the old ad-hoc
`run_t7_chain.sh`-style hand-written scripts with a committed 12-round DAG (`ingest` →
`quality_tier.assign`). Two rounds pair genuinely independent nodes via `run-many` instead of a
strict waterfall: round 2 (`ingest.probe` + `lang_screen.auto`) and round 11 (`g2p` +
`tier.assign` + `speaker.cluster`). `--only`/`--skip`/`--devices`/`--dry-run` flags. Every
round's discovery is an idempotent anti-join, so re-running the full chain when a round has
nothing to do just no-ops fast. Re-tested live 2026-07-17 against a real backlog
(`ingest.probe` + `speaker.cluster` recompute, 1,241,586 segments → 14,330 speakers): 212s
total, zero stalling, log lines genuinely interleaved — confirms concurrency, not just
sequential-but-labeled-parallel. 18 tests in `tests/test_chain_runner.py`.

**Known gap, never closed**: `chain_runner.py`'s `build_rounds()` only threads `--devices`
into rounds 2/3/5/6 (the GPU rounds at the time it was written) — round 9 (`filter.acoustic`)
has no such forwarding and always defaults to CPU-only when driven via `chain run`, even though
`filter.acoustic` itself has a fully-built GPU path (see T17 below). A 2026-08-02 session hit
this directly and worked around it with a standalone `filter.acoustic --gpu 0,1` invocation
before resuming the chain — chain_runner.py itself was not patched. Worth fixing if
`chain run` keeps being the default way this corpus is driven.

### Lever 4 v1 — cross-process `chain stream` — built, live-tested, found architecturally broken
`pipeline/tools/stream_drain.py` (`pipe chain stream`), built 2026-07-17: backgrounds the
upstream GPU node via `Popen`, re-invokes downstream node(s) on a poll interval while upstream
is alive, plus a final drain pass. Live-validated 2026-07-30 against a real
`segment.vad_cut` → `pregate.snr`/`label.suite` pairing and found **broken as designed**: a
manual `pipe run pregate.snr --limit 1` invocation while `vad_cut` was mid-run failed
immediately with `IOException: Could not set lock ... by PID <vad_cut>`. DuckDB's
single-writer-**including-readers** file lock means two separate OS processes opening their
own connections can never actually overlap, regardless of what they're each doing — this
applies to any lever-4-v1 upstream/downstream pair, not just this one, since every node in the
codebase follows the "open one connection, hold it for the whole run" convention. Superseded
by v2 below; `stream_drain.py` is dead code kept only as a documented cautionary example (not
deleted — no user request to remove it).

### Lever 4 v2 — `chain colive` (the actual fix)
`pipeline/tools/colive_runner.py` + `cmd_chain_colive` in `pipeline/cli.py`, built + live-
validated 2026-07-30. **ONE process, ONE DuckDB connection** (same discipline as `run-many`):
upstream node runs as a background `asyncio.Task` on `conn.cursor()`, downstream node(s)
re-invoked via a fresh `conn.cursor()` on every poll interval while upstream is alive, plus a
final drain pass — each poll's `discover()` re-snapshots, so newly-landed upstream rows get
picked up without restarting anything. Required also fixing `run_segment_vad_cut()` and
`run_pregate_snr()` themselves: both blocked the event loop synchronously for their entire
`ThreadPoolExecutor` batch (`fut.result()`/`pool.map()`, zero `await` in the hot loop) — even
sharing one connection they'd have monopolized the loop and starved any co-scheduled coroutine.
Fixed via `await asyncio.wrap_future(fut)` (vad_cut) and
`await asyncio.gather(*(loop.run_in_executor(...)))` (pregate.snr) — same processing
order/semantics, just cooperative. This also fixes real overlap for every *existing*
`run-many` pairing involving these two nodes, not just colive. Live run confirmed `Poll 1`
firing 60s after upstream launch while `vad_cut` was still mid-batch, with `pregate.snr`/
`label.suite` processing their own (much larger, pre-existing) backlogs concurrently. 6 tests
in `tests/test_colive_concurrency.py` (pure poll-engine behavior + proof both fixed node
functions yield mid-batch + an end-to-end integration test).

### Three independent CPU-oversubscription bugs found + fixed
All three are instances of the same anti-pattern: a library defaults its internal thread pool
to `os.cpu_count()`, and N worker threads/processes each spinning up their own such pool
multiplies out to hundreds of threads fighting over 48 cores.

1. **DNSMOS's uncapped onnxruntime singleton** (root-caused 2026-07-30, fixed 2026-07-31).
   `speechmos/dnsmos.py`'s `ort.InferenceSession(...)` calls (used by `pregate.snr`'s DNSMOS
   gate) had no `SessionOptions`, so onnxruntime defaulted `intra_op_num_threads` to all cores
   per session. `filter.acoustic` (the older DNSMOS consumer) already sidestepped this via
   subprocess workers instead of a thread pool; `pregate.snr` never got the same treatment.
   Fix: reused `filter.py`'s existing `_build_capped_dnsmos(threads, gpu_id=None)` (builds a
   `DNSMOS` instance directly with an explicit `ort.SessionOptions(intra_op_num_threads=...)`,
   bypassing the uncapped module-global lazy singleton — no monkeypatching needed, onnxruntime
   sessions are documented thread-safe for concurrent `.run()`). `_pregate_one()` gained an
   optional `dnsmos_instance` param; `run_pregate_snr()` gained `--dnsmos-threads` (default 4).
2. **`segment.vad_cut` missing `torch.set_num_threads(1)`** (found + fixed 2026-07-31).
   `torch.hub.load("snakers4/silero-vad", ...)` does **not** call `torch.set_num_threads(1)`
   automatically (only the newer `load_silero_vad()` package function does, a different import
   path this codebase doesn't use) — verified directly against the upstream cached repo, whose
   own README/tests/examples all call it explicitly as required usage. Without it,
   `torch.get_num_threads()` defaults to `os.cpu_count()` and every worker thread's forward
   pass contends for the same global torch intra-op pool. One-line fix, zero effect on VAD
   output.
3. **`pregate.snr`'s own `torchaudio.transforms.Resample()` step, same gap** (found + fixed
   2026-07-31, later same day as #2). `run_pregate_snr()`'s docstring claimed "same
   architecture as segment.vad_cut" but never actually copied the `torch.set_num_threads(1)`
   call — a **579-thread live oversubscription stall** (94-97% CPU on `%nice`, essentially no
   progress) was directly observed before the fix. Fixed identically, before the
   `ThreadPoolExecutor` starts.

   **Clean solo baselines measured after all three fixes** (`--dnsmos-threads 4` held
   constant): `--threads 8` → 10.7/s (203 threads); `--threads 16` → **14.3/s** (211 threads,
   chosen as the solo/backlog-draining sweet spot); `--threads 24` → 15.2/s (219 threads,
   diminishing). `label.suite` solo: 65.8-66.5/s (over 3x the paired rate measured earlier in
   this thread, and above its old 2026-07-18 baseline of 48.5/s — not re-investigated, possibly
   a lighter backlog subset or library updates since).

### `UPSERT_BULK_THRESHOLD` batch-write bug (the highest-impact single finding in this thread)
Found 2026-08-01 while investigating why more GPU workers didn't improve `pregate.snr`
throughput. `pipeline/catalog/catalog.py`'s `upsert_rows()`/`record_batch()` fall back to
row-by-row `executemany()` below `UPSERT_BULK_THRESHOLD = 2_000` rows — quantified via a
scratch in-memory DuckDB benchmark: **500 rows = 2,479.6ms (2.3-2.7ms/row) vs. 2,000 rows =
44.6ms (0.009-0.013ms/row) vs. 5,000 rows = 68.6ms** — a ~56× cliff exactly at the threshold.
Because these are synchronous DuckDB calls inside `async def` functions, a sub-threshold batch
write **fully freezes the entire event loop** for its duration — at `pregate.snr`'s old
`batch_size=500` and ~88/s throughput, ~44% of all wall-clock was the event loop frozen
mid-write, which explains "more GPU workers doesn't help" better than the CUDA-context-
switching theory considered first (and is verifiable without touching any GPU).

**Fixed**: `pregate.snr`'s `batch_size` default bumped 500 → 2000
(`pipeline/nodes/segment.py`, `pipeline/cli.py`). `asr.transcribe` got the equivalent fix —
buffer `asr_results`/`task_runs` rows across multiple completed GPU batches in
`run_asr_transcribe` and flush in bulk at 2,000 (plus a forced final flush), rather than
writing every 64-item GPU batch immediately — this was independently found to also explain
`asr.transcribe`'s asymmetric/bursty GPU0/GPU1 utilization (whichever model's batch finishes
first stalls the other via the frozen shared event loop).

**`filter.acoustic`'s own `batch_size=8` default — benchmarked and fixed 2026-08-10.**
Backlog was 0 at benchmark time (nothing left to process), so instead of an end-to-end run
this replicated `worker_loop`'s exact write pattern (N=4 concurrent asyncio tasks doing sync
`upsert_rows()`/`record_batch()` calls against the real catalog, synthetic ids, cleaned up
after) with a concurrent 5ms heartbeat coroutine measuring how much wall-clock the event loop
spent frozen mid-write. First attempt (5,000 total rows / 4 workers = 1,250/worker) was flawed
— even the "bulk" trial never reached 2,000 rows per `upsert_rows()` call, so both trials
silently used the slow `executemany()` path. Corrected to 24,000 rows (6,000/worker, exactly
three full 2,000-row bulk calls): **batch_size=8 → 124.4 rows/s, 97.4% of wall-clock with the
event loop frozen mid-write; batch_size=2000 (write-buffer only) → 1,916.6 rows/s, 8.0%
starvation — a ~15.4× write-throughput difference**, confirming the TODO's ~69%-frozen estimate
was, if anything, conservative.

**Fixed the same way as `asr.transcribe`** (not by raising `batch_size` itself — that's also
the per-worker IPC dispatch chunk size, and 2000 DNSMOS calls before one `read_message()`
return would risk the 180s IPC timeout at this node's ~5/s-per-worker CPU throughput): added a
`flush_pending()` buffer in `run_filter_acoustic` that accumulates `filters_acoustic`/
`task_runs` rows across multiple completed IPC batches and flushes in bulk at 2,000 (plus a
forced final flush), leaving the dispatch `batch_size=8` untouched. `pipeline/nodes/filter.py`,
79 existing filter tests pass. **Not yet re-verified end-to-end against a real backlog** (none
was available at fix time) — do that the next time `filter.acoustic` has real work queued,
before trusting the isolated benchmark's exact throughput number in production.

### `pregate.snr` GPU port
Same subprocess-worker-pool architecture as `filter.acoustic`'s 2026-07-14 T17 GPU offload
(`PregateWorker(GPUWorkerBase)`, `_worker_main_pregate()`, `_run_pregate_snr_gpu()`). Shared
`onnxruntime_gpu_ld_library_path()` helper extracted into `pipeline/workers/gpu_base.py`
(previously inlined only in `filter.py`). `_pregate_one()`'s scoring core extracted into a pure
`_pregate_score(wav48, sr, min_snr, min_dnsmos, dnsmos_instance)` shared by both the CPU and
GPU paths — deliberately keeps `_pregate_one`'s fail-open-on-exception semantics (NOT
`filter.acoustic`'s fail-closed `dnsmos_error` convention; the two nodes intentionally
disagree, documented in the function's docstring). CLI: `--gpu`/`--gpu-workers` on
`p_run_pregate`, deliberately **not** exposed under `run-many`/colive (matches
`filter.acoustic`'s own precedent and CLAUDE.md's never-interleave-two-GPU-models rule).

**Correctness verified three ways**: (1) `AcousticWorker` CPU-vs-GPU on 5 real segments — 3/4
byte-identical, 1 differed by 0.01 (onnxruntime CPU-vs-CUDA provider rounding noise, doesn't
flip pass/fail — a genuine small deviation from T17's original "exact match" claim on a smaller
sample, noted honestly). (2) Standalone `spawn_worker` smoke test against the real subprocess
on 8 segments — all `pass`/`fail_reason`/`snr_db` identical to CPU, `dnsmos` within 0.002. (3)
Faithful CPU-vs-GPU comparison via the real public `run_pregate_snr()` against 1,500 real
segments in a scratch catalog — pass/fail_snr/fail_dnsmos/errors counts **identical** between
CPU and GPU (677/740/83/0 both) — the decision-level correctness that actually matters.

**Throughput — clean number, after flagging and correcting a contention confound**: initial
benchmarks (N=300/1500) ran while a live CPU `pregate.snr` job was still consuming cores,
inflating the apparent GPU speedup to 6.65×; the credible clean estimate (GPU's ~48/s absolute
rate against the clean CPU solo baseline of 14.3/s) was ~3.4×. Once the CPU job actually
finished and the GPU path ran alone against the real 1,384,865-row remaining backlog: **77.3/s
at 5,000 rows → converging to ~90-92/s by 20,000 rows**, i.e. **~6.3-6.4×** the clean CPU
baseline — in line with `filter.acoustic`'s own ~5.5× T17 result. Backlog fully cleared
(1,384,865 processed, 479,175 passed, 0 errors, 54,549s).

### `asr.transcribe --batch` default fix (8 → 64)
`chain_runner.py` doesn't pass `--batch` to any round, so `asr.transcribe` was silently hitting
the CLI's stale `--batch 8` default even after that number had been documented elsewhere as
wrong. Root cause: `Qwen3ASRWorker.load_model()` hardcoded `max_inference_batch_size=64` as a
**model-internal** cap, completely disconnected from the **supervisor's** `--batch` (which only
controls items-per-`forward_batch()`-call) — with `--batch 8 < 64`, the model's internal cap
was never reachable regardless of the CLI value. Fixed by threading
`max_inference_batch_size` through as a real parameter end-to-end; CLI default bumped 8 → 64.
Live benchmark (isolated, real backlog): batch 64 → 40.6/s, 96 → 39.1/s, 128 → 41.0/s — all
within ~3% noise, confirming the pre-existing "diminishing returns past 64" note. Kept 64 as
default (no measured benefit from higher, more memory headroom for longer segments later in
the duration-ascending queue).

### `filter.acoustic --workers/--threads` — tested once, closed
CLI default (`--workers 4 --threads 4`) tested against a real backlog and found to already be
the best of 3 configs tried: default ~38-43/s (best); `--workers 8 --threads 3` ~17-19/s
(worse — fewer threads/worker slows each DNSMOS call more than 8 workers compensates for);
`--workers 8 --threads 4` ~11-12/s (worst — classic oversubscription/thrashing, load average
hit 42/48). Conclusion: this node's bottleneck is per-worker ONNX efficiency + cache
contention, not raw core count. **Do not re-tune this node's workers/threads knobs** — general
lesson for any future CPU-pool node: always verify with a steady-state sample (40s+ after
startup), not the first 1-2 minutes (an early reading here looked like +25% and was purely a
worker-startup transient).

---

## 🔍 Findings that don't map to a shipped fix

- **`label.suite`'s `io_workers` (decode thread-pool size) tuning was a null result.**
  Investigated because `label.suite`'s decode phase and GPU forward phase never overlap
  (strictly synchronous per batch). Added a `--io-workers` CLI flag (default kept at the old
  hardcoded 6). Result: 64.4/s at `io_workers=16` vs. 65.8-66.5/s baseline — flat to slightly
  worse. A continuous 10-sample `nvidia-smi dmon -s u -d 1 -c 10` window (not a misleading
  single-shot query) confirmed both GPUs actually run 52-97% SM utilization, trending high —
  **GPU compute is already the real bottleneck for `label.suite`, not decode threading.**
- **`registry.snapshot()`/`Sampler` has a cosmetic display bug**, not a real starvation issue:
  `pools={'gpu.1': {'in_use': 0, ...}}` persisted in periodic log lines even while the `cuda:1`
  worker was confirmed (via `ps`/`nvidia-smi --query-compute-apps`) actively processing
  batches. Flagged for whoever next touches `PoolRegistry`/`Sampler`, not fixed (display-only).
- **Paired/colive execution stopped paying off for `pregate.snr` + `label.suite`** once the
  torch-thread fix landed: `pregate.snr` alone already saturates 91-96% CPU at 16 threads, so
  pairing it with anything CPU-hungry only trades one node's throughput for the other's.
  Concretely: paired, `label.suite` drops from 66.5/s to ~20/s (3.3×) while `pregate.snr` gains
  almost nothing (9.8-10.7/s either way). **Switched to strict sequential** for this pair —
  the two-phase pattern (`vad_cut` solo, then `run-many pregate.snr -- label.suite`) that the
  `pipeline_monitor_v*.sh` scripts have used since.
- **3-way colive (vad_cut + pregate.snr + label.suite) tested with all fixes applied, still a
  partial loss for `vad_cut`.** `label.suite` hit a new best (13.0-13.3/s vs. 8.5/s pre-fix)
  but `vad_cut` stayed effectively stalled (0.024/s, 50/580 files in 35min). `ps aux` during
  the run found the DNSMOS session cap wasn't the only contention source: `vad_cut`'s own
  per-file ffmpeg-fallback subprocesses (~106 in 35 min, spawned for `.m4a`/`.webm`/`.mp4` raw
  files `soundfile` can't open directly), `label.suite`'s GPU-worker CPU-side data loading
  (~17% each), and an **unrelated co-running process on the same machine**
  (`canto_tts.api.app`, ~31% CPU) were all competing for the same 48 cores. Confirmed the
  two-phase sequential split as the kept strategy, not the 3-way colive.
- **The `.webm`/`.m4a`/`.mp4` ffmpeg-fallback cost for `rthk` raw files was flagged twice in
  this thread and never chased down.** ~792 files logged a `soundfile` "Format not recognised"
  during `segment.diarize`, apparently recovered by `pipeline/audio/bus.py`'s ffmpeg fallback
  (no fallback-failure lines seen) but never confirmed file-by-file; a separate, likely-related
  ~792-count "correlation read fail" warning (possibly `ingest.probe`'s own code path) also
  looks cosmetic but was never traced to its call site. Later resurfaced as a real contributor
  to `vad_cut`'s CPU starvation in the 3-way colive test above.
- **Considered dropping DuckDB for JSON or SQLite to sidestep the single-writer lock —
  rejected.** JSON has no concurrency safety at all; SQLite has the identical
  single-writer-across-processes limitation (WAL only helps reader/writer overlap within its
  own model, not multi-writer) — would not solve the actual problem and sacrifices columnar
  analytics performance for nothing.
- **Cross-job GPU contention is an easy-to-miss throughput tax, confirmed again 2026-08-02**
  (outside this T14 thread, but the same class of finding): building [[T44]]'s `speaker.gender`
  node, an optimization pass initially looked unimpressive until `nvidia-smi` revealed GPU0 was
  81%-utilized by an unrelated co-running `canto-tts` training job — switching to the idle GPU1
  was the actual lever, not the code changes. Same lesson as this thread's DNSMOS/vad_cut/
  `canto_tts.api.app` contention findings: check `nvidia-smi`/`ps`/load average for co-running
  jobs before assuming a node's own code is the bottleneck.

---

## 🔲 Pending / open items

None of these block corpus growth — they're all throughput/engineering-cleanup, Tier 3.

(`filter.acoustic`'s `batch_size=8` default — benchmarked + fixed 2026-08-10, see above. Not
yet re-verified end-to-end against a real backlog; do that before fully trusting it.)

1. **`chain_runner.py`'s `--devices` forwarding gap for round 9 (`filter.acoustic`)** — never
   patched (see Lever 3 above); currently worked around by hand per-session when it matters.
2. **CUDA MPS experiment** — whether enabling `nvidia-cuda-mps-control` reduces per-switch
   overhead for concurrent GPU processes sharing one device (relevant to short ~18ms kernels).
   Deferred pending an idle GPU (enabling MPS's `EXCLUSIVE_PROCESS` mode needs no attached
   clients, and every GPU has been busy with a live backlog job each time this was revisited).
3. **Qwen3-ASR's naive static batching** — a batched `.transcribe()` call blocks until the
   longest sequence in the batch finishes; every shorter item pads/idles. Architectural
   limitation of the current serving approach (no continuous/dynamic batching, vLLM/TGI-style).
   Fixing properly means replacing `Qwen3ASRModel.transcribe()`'s batching with a
   continuous-batching-capable serving layer — a much larger change, explicitly out of scope
   for this thread.
4. **`label.suite`'s OSD (overlap-detection) batching — investigated, explicitly rejected as
   currently scoped, real fix identified as a bigger deferred rewrite.** `pyannote/
   segmentation-3.0`'s `PyanNet` uses a bidirectional LSTM with no `pack_padded_sequence`/
   masking, so naive zero-padded batching would let the backward pass see padding —
   `overlap_ratio` is a hard `< 0.05` gate in `quality_tier.assign`, so this isn't cosmetic.
   Deeper problem found via the upstream maintainer directly (`gh issue view 1404
   --repo pyannote/pyannote-audio`): cross-file/variable-length batching isn't supported for
   this model family at all — `label_suite.py` already calls `Inference(window="whole")` on
   full segments instead of the model's native fixed training-chunk duration, so the real fix
   is a **sliding-window rewrite** (switch to `window="sliding"`, aggregate per-chunk scores
   back to one segment-level `overlap_ratio` — aggregation rule not yet decided: mean/max/
   weighted?) that would change the computed value for every existing labeled segment and
   require re-validating against `quality_tier`'s existing A/B split before trusting corpus-
   wide. Owner decision: not implemented this thread. If picked up: (1) sliding-window switch,
   (2) define + implement aggregation, (3) full `speaker.cluster`-style recompute, (4)
   sanity-check against the 17 `not_single_speaker` + 198 `verified` `calibration_review` rows
   and current Tier A/B counts before trusting corpus-wide.
5. **`label.suite`'s `--prefetch` double-buffer — implemented + protocol-smoke-tested, never
   exercised at real corpus scale.** Ported the same double-buffer pattern already proven in
   `asr.transcribe`/`align.chars` (decode of batch N+1 overlaps GPU compute of batch N).
   Smoke-tested via a standalone `spawn_worker` script (bypassing the catalog, since the real
   backlog was drained and locked by a concurrent `pregate.snr` run at the time) — 3 batches,
   correct task_id matching, sane lang/overlap/music values, no deadlock. **Needs a real
   throughput measurement** the next time a fresh `label.suite` backlog lands (e.g. after the
   next `segment.vad_cut`/`segment.diarize` pass) — compare against the ~64-66/s solo baseline.
6. **Cantonese-specific Silero VAD tuning** (`threshold` 0.5→0.40-0.45, `speech_pad_ms`
   unset→200-250, `min_silence_duration_ms` 300→400-500) — changes actual segmentation
   *output* (unlike everything else in this doc, which is pure performance), so needs
   validation before flipping the corpus-wide default: (a) make the three values configurable
   instead of hardcoded in `_get_vad_segments_in_window()`, (b) run a small non-catalog
   comparison (3-5 raw files, old vs. new params, inspect clip count/duration distribution,
   spot-check clip tails for truncated sentence-final particles like 啦/㗎/咩/呀) before
   changing production. Low urgency — `vad_cut`'s backlog was fully drained as of 2026-07-31,
   so this only matters for raw files ingested from here on. (VAD *model* swap was researched
   and explicitly rejected — already on Silero v6.2.1, current latest; WebRTC/Silero/Cobra
   remain the standard three, no 2026 alternative found that beats Silero for this use case;
   the JIT→ONNX shared-session idea was also rejected as not worth the complexity now that the
   thread-oversubscription bug motivating it is already fixed.)

---

## Related
[[canto-corpus-rearchitecture]] memory · `pending_task.md` (short pointer entry) ·
[[T44]] speaker.gender (2026-08-02 cross-job GPU contention finding, same lesson class)

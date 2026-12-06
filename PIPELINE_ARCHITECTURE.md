# Pipeline Architecture

Comprehensive reference for the `canto-hk-speech-pipeline` catalog-driven DAG: every
stage, what it reads/writes, and how the pieces fit together. For day-to-day operating
detail (concurrency rules, tier semantics, quality thresholds, calibration workflow) see
the `corpus-pipeline` skill (`.claude/skills/corpus-pipeline/SKILL.md`) — this document is
the wider map; that skill is the operating manual. For writing a *new* node, see the
`pipeline-node` skill.

This file is generated from the live registered node list (`pipe run --help`) and each
node's actual table writes (`upsert_rows(conn, "<table>", ...)` call sites) as of
2026-07-31 — cross-checked against source, not just copied from prior docs.

---

## 1. How the DAG works

- **`metadata/corpus.duckdb` is the single source of truth.** Every node's input and
  output is a table in this one file — no node reads another node's sidecar/JSON output
  directly (sidecars like `.npy`/`.json` are used only as a *reuse-first cache* for
  expensive GPU work, e.g. embeddings/diarization turns, never as the DAG's actual edge).
- **Every node is idempotent.** Discovery is a SQL anti-join against rows the node has
  already written (tagged by its own `provenance` value where the target table is shared
  across producers). A node can be killed mid-run and re-run without redoing completed
  work or duplicating output.
- **A node is invoked as** `python -m pipeline.cli run <node.name>` (or the installed
  `pipe run <node.name>` entry point). `pipe run --help` always lists the live registered
  set; `ls pipeline/nodes/` lists the implementing files (not 1:1 — several files
  implement more than one node, e.g. `filter.py` implements three).
- **Two or more nodes can share one DuckDB connection** via `pipe run-many <node> --
  <node> ...` (concurrent `asyncio.gather` over one process, since DuckDB's write lock is
  per-*process*) or `pipe chain run` / `pipe chain colive` (full-DAG orchestration — see
  §4).

## 2. Architecture diagram

```
sources/*.yaml
     |
     v
[ingest.download] --(staging JSON, no DB)--> [ingest.commit] --> raw_files
     |                                                              |
     |                                        +---------------------+---------------------+
     |                                        v                                           v
     |                                 [ingest.probe]                              [lang_screen.auto]
     |                                  -> raw_probe                                -> lang_screen
     |                                        |                                           |
     |                                        +---------------------+---------------------+
     |                                                              v
     |                                                     [segment.diarize]
     |                                              -> diarization_turns, raw_segments
     |                                                              |
     |                                                              v
     |                                                     [segment.vad_cut]
     |                                        -> segments, segment_turns, raw_segments
     |                                                              |
     +--------------------------------------------------------------+
                                                                     |
              +-------------------------+--------------------------+--------------------------+
              v                         v                          v                          v
       [pregate.snr]            [label.suite]              [speaker.embed]            [label.prosody]
        -> pregate          -> labels_lang/overlap/music   -> speaker_embeddings      -> labels_prosody
              |                         |                          |
              v                         |                    [speaker.cluster] <- segment_turns, pregate
       [asr.transcribe]                 |                          |    -> speakers
        -> asr_results                  |                          v
              |                         |                    [speaker.gender]
              v                         |                     -> speaker_gender
       [asr.agreement]                  |                          |
        -> asr_agreement                |                          |
              |                         |                          |
     +--------+--------+                |                          |
     v                 v                |                          |
[filter.text]    [align.chars]          |                          |
 -> filters_text  -> alignments         |                          |
     |                 |                |                          |
     v                 v                |                          |
[filter.acoustic] [pause.plan]          |                          |
 -> filters_acoustic -> pause_plan      |                          |
     |                                  |                          |
     |            [dedup.scan] <-- segments + asr_agreement         |
     |               -> labels_dupe                                |
     |                                  |                          |
     +----------------+-----------------+--------------------------+
                       v
                [filter.decide]  (merges filters_text + filters_acoustic
                  -> filters       + labels_lang + speakers + labels_dupe)
                       |
        +--------------+--------------+
        v                             v
   [tier.assign]              [quality_tier.assign]
    -> tiers                   -> quality_tiers  (gold+auto_gold scope only)
        |                             |
        v                             |
  [calibrate.sample]                  |
   -> calibration_review              |
   (human review via `pipe calibrate serve`,
    flips tiers.tier='gold'/'excluded')
        |                             |
        +--------------+--------------+
                       v
              [g2p] (asr_agreement verified text -> g2p table, Jyutping)
                       |
                       v
       +---------------+---------------+
       v                                v
[manifest.build]                 [report.build]
 (in-memory only,           -> metadata/DATASET_REPORT.md
  no file write)                (Acceptance Criteria)
       |
       v
[manifest.export]
 -> metadata/manifest.jsonl, train.jsonl, val.jsonl

[label.calibrate] -> metadata/labels/calibration.json  --+
[label.store]     -> metadata/labels.jsonl  <------------+  (reads label.calibrate's output + label tables)
```

One-time / maintenance utility nodes (`raw.flac`, `rebalance.segments`, `recover.orphans`,
`recover.reingest_pending`, `embed.backfill`) sit outside the main DAG flow above — see §3.4.

## 3. Full node reference

Reads/writes below are the actual table names each node's code touches (`upsert_rows`
call sites), not summarized from an older doc — treat this table as the reads/writes
source of truth. `filters.pass = FALSE` is the single authoritative exclusion signal:
"filtered" is never a physical copy, `manifest.build`/`manifest.export`/`report.build`
all join against it directly.

### 3.1 Ingest & raw intake

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `ingest.download` | `sources/*.yaml` | staging JSON (no DB writer) | yt-dlp/RSS download for all registered sources (rthk/youtube/podcast/hktv/radio/audiobook/gov/drama/edu); native container, zero transcode |
| `ingest.commit` | staging JSON | `raw_files` | Lands `ingest.download`'s staged rows into the catalog. The *only* `ingest.*` step that opens the DuckDB writer — safe to run whenever the writer lock is free even while `ingest.download` keeps streaming in the background |
| `ingest.probe` | `raw_files` | `raw_probe` | ffprobe metadata extraction + L/R stereo-channel correlation per raw file |
| `lang_screen.auto` | `raw_files` | `lang_screen` | Raw-file-level (whole-file, sampled-window) Mandarin-vs-Cantonese pre-filter, runs **before** `segment.diarize` so a doomed Mandarin-dominant file never pays for diarization. `decision` ∈ `pass`/`mixed`/`reject`; only `reject` blocks `segment.diarize`. **Not the same table as `labels_lang`** — that's the finer-grained per-*segment* audio lang-id written by `label.suite`, which remains the real gate for intra-episode code-switching |

### 3.2 Segmentation

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `segment.diarize` | `raw_files` | `diarization_turns`, `raw_segments` | pyannote `speaker-diarization-community-1`, sidecar-reuse-first (checks for an existing `.diarization.json` before re-running the GPU model). Detects single-speaker turns within each raw recording |
| `segment.vad_cut` | `diarization_turns` | `segments`, `segment_turns`, `raw_segments` | Silero VAD *within* each diarization-detected turn cuts pause-boundary clips, so no clip ever spans a speaker change (CLAUDE.md hard constraint 5). Target 3–20s, 48kHz mono FLAC master |

### 3.3 Pre-ASR gate → transcription → agreement

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `pregate.snr` | `segments` | `pregate` | Fast SNR + DNSMOS pre-gate, CPU-only, before spending ASR GPU time on a segment likely to fail acoustic quality anyway |
| `asr.transcribe` | `segments` | `asr_results` | Multi-model ASR across both GPUs. **Active**: `qwen3_asr` (Qwen3-ASR-1.7B, `language="Cantonese"`, always `--batch 64`) and `sense_voice` (SenseVoice-Small, funasr, Simplified→Traditional via OpenCC). **Retired** (kept, never dispatched): `whisper_v3`, `canto_ft` — 17–36% CER vs. qwen3's ~0.4%. Never `language="yue"` on any Whisper-family model (decoder collapse) |
| `asr.agreement` | `asr_results` | `asr_agreement` | Cross-model character-overlap agreement (punctuation/digit-normalized), computed over active models only — an id becomes eligible once ≥2 active models have landed |

### 3.4 Filtering

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `filter.text` | `asr_agreement` | `filters_text` | Length / English-ratio / Mandarin-ratio text gates plus sample-rate/duration hard gates — no audio decode |
| `filter.acoustic` | `filters_text` (pass only) | `filters_acoustic` | SNR + DNSMOS via a CPU worker-subprocess pool (subprocess, not threads — sidesteps onnxruntime's per-session thread-oversubscription) |
| `dedup.scan` | `segments` + `asr_agreement` | `labels_dupe` | T43: same normalized ASR text appearing in ≥2 **distinct recordings** with duration spread ≤ 0.10 ("same audio, not a re-read") → keeps one copy, marks the rest. Whole-scope recompute |
| `filter.decide` | `filters_text` + `filters_acoustic` + `labels_lang` + `speakers` + `labels_dupe` | `filters` | Merges every upstream signal into the final `pass`/`fail_reason` — the single authoritative exclusion gate every downstream consumer joins against |

### 3.5 Linguistic annotation

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `g2p` | `asr_agreement` (verified text) | `g2p` | `canto-hk-g2p` Cantonese text → Jyutping romanisation, regex-validated `^[a-z]+[1-6]$` per token (reject if >5% of tokens fail) |
| `align.chars` | `asr_agreement` + `segments` | `alignments` | Qwen3-ForcedAligner-0.6B-hf character-level timestamps, `gold`+`auto_gold` tier scope only |
| `pause.plan` | `alignments` | `pause_plan` | Classifies mid-sentence punctuation gaps (`no_pause`/`short`/`long`) against frozen `metadata/labels/pause_calibration.json` cutoffs; feeds the manifest's `text_pause`/`punct_audit` fields |

### 3.6 Speaker identity

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `speaker.embed` | `segments` | `speaker_embeddings` | ECAPA-TDNN d-vector embedding, sidecar-`.npy`-reuse-first |
| `speaker.cluster` | `speaker_embeddings` + `segment_turns` + `pregate` | `speakers` | Two-stage clustering (within-recording grouping → global cross-source linkage), **whole-scope recompute every run** — the sole full-row writer of `speakers`, so anything written to a `speakers` column by another node gets clobbered on the next recluster (this is *why* `speaker.gender` uses its own table instead). Two independently-calibrated cosine thresholds (T40): `stage1_split_cosine` (segment-level) and `stage2_merge_cosine` (pooled group-centroid level) |
| `speaker.turns` | `segments` + legacy `_segments.jsonl` sidecars | `segment_turns`, `recording_turns_scan` | T39 Phase 1: backfills `segments.recording_key`/`raw_id` and imports real `SPEAKER_NN` diarization tags from legacy sidecars |
| `speaker.gender` | `speakers` (clustered `speaker_id`) | `speaker_gender` | **T44** (added 2026-07-29): per-**speaker** (not per-segment) gender classification — `audeering/wav2vec2-large-robust-24-ft-age-gender` (CC-BY-NC-SA-4.0, non-commercial-internal — fine for this corpus's private/never-published use), GPU, outputs age + 3-way [female, male, child] softmax. Classifies once per clustered speaker (~10k inferences) instead of once per segment (~1.24M). Standalone table, anti-join on `speaker_id`, so a recluster that changes speaker-id boundaries never corrupts existing gender calls — stale ids just stop matching and new ones get picked up on the next run. `manifest.py` LEFT JOINs it in at build time |

### 3.7 TTS-quality label suite

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `label.suite` | `segments` / `raw_files` | `labels_lang`, `labels_overlap`, `labels_music` | Decode-once fan-out: per-segment audio language-id (mms-lid-126), speaker-overlap detection (pyannote `segmentation-3.0`), and music tagging (PANNs) computed from a single audio decode instead of three separate ones |
| `label.music` | `segments` | `labels_music` | Standalone PANNs music-family tagging pilot — writes the same `labels_music` table `label.suite` does (both are legitimate producers of that table; not a duplicate-vs-conflict situation, just two entry points into the same output) |
| `label.prosody` | `segments` (+ `g2p`, `filters`) | `labels_prosody` | CPU-only raw prosody detector: `voiced_sec` + silence gaps (Silero VAD), F0 (parselmouth/Praat), `rate_raw` (Jyutping syllables per voiced second). Raw measurements only — per-speaker z-scoring and corpus-percentile bucketing are `label.calibrate`'s job |
| `label.calibrate` | label tables | `metadata/labels/calibration.json` | Computes rate/pitch calibration constants (percentile buckets, z-score baselines) |
| `label.store` | label tables + `calibration.json` | `metadata/labels.jsonl` | Joins and buckets all label tables into the final exported label file. Requires `label.calibrate` to have run first |

### 3.8 Tiering

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `tier.assign` | `asr_agreement` + `filters` | `tiers` | **Verification-confidence** tier: `gold` (human-verified) · `auto_gold` (agreement ≥0.92 AND dnsmos ≥3.5, never human-checked) · `silver` (≥0.85) · `bronze` (≥0.70) · `excluded` (<0.70 or gate/human-rejected) |
| `quality_tier.assign` | `tiers` + `filters` + `labels_*` | `quality_tiers` | **A/B acoustic-cleanliness** tier — a completely different axis from `tier.assign` despite the name similarity (see the `corpus-pipeline` skill's "Two tier axes" section for the disambiguation). Scoped to `gold`+`auto_gold` only. Tier B (clean fine-tune) requires `dnsmos ≥3.7 AND music_prob <0.10 AND overlap_ratio <0.05` |

### 3.9 Human calibration

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `calibrate.sample` | `asr_agreement` + `filters` + `tiers` | `calibration_review` | Queues a random sample of filter-passing segments for human text-verification review |

`pipe calibrate serve` (not a DAG node — a standalone local browser UI) is where the actual
human review happens: a `verified` decision flips `asr_agreement.text_verified` and
`tiers.tier='gold'`; a `rejected` decision flips `tiers.tier='excluded'`. Offline-safe —
decisions buffer to `metadata/calibration_pending_decisions.jsonl` and never block on the
catalog writer lock.

### 3.10 Manifest & reporting

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `manifest.build` | `filters` + `g2p` + `speakers` + `tiers` + `pause_plan` | **nothing** — in-memory only | Builds manifest rows and prints a summary. ⚠️ Despite the name, does **not** write any `.jsonl` file — that's `manifest.export`'s job |
| `manifest.export` | same join as `.build` | `metadata/manifest.jsonl`, `train.jsonl`, `val.jsonl` | The actual file-writer — final JSONL + 95/5 train/val split. Supports `--min-tier` / `--min-quality-tier` / `--min-agreement` for derived cuts |
| `report.build` | same join as `manifest.build` | `metadata/DATASET_REPORT.md` | Live dataset-statistics + Acceptance-Criteria report, computed fresh from the catalog on every run. `pipeline/nodes/report.py`'s `ACCEPT` dict is the executable source of truth for the criteria table (see `corpus-pipeline` skill §"Acceptance criteria") |

### 3.11 One-time / maintenance utilities

These sit outside the steady-state DAG flow — each was built to solve a specific
one-time migration or backfill problem and is safe to leave dormant once its job is done
(all idempotent, so re-running is harmless, just a no-op).

| Node | Reads | Writes | What it does |
|---|---|---|---|
| `raw.flac` | `raw_files` (`.wav` only) | `raw_flac` | **P5-B**: transcodes the raw WAV backlog to lossless FLAC. Only targets already-segmented or permanently-`lang_screen`-rejected raw files. Never touches native lossy containers (webm/m4a) — re-encoding those to FLAC only inflates size with zero fidelity gain. Two-phase: transcode-and-verify, then a separate `--delete-verified` pass reclaims disk space |
| `rebalance.segments` | `segments` | `segment_shard_migrations` | **P5-C**: spreads existing segment files across the 3-way `Drive{2,3,4}` shard defined in `config/storage_layout.yaml`, so one drive doesn't hold the whole corpus. New writes already land correctly sharded; this only migrates the pre-existing backlog. Same two-phase copy-then-`--delete-verified` shape as `raw.flac` |
| `recover.orphans` | legacy sidecar files on disk (`.pregate.json`, `.transcript.json`) | `segments`, `asr_results`, `asr_agreement`, `orphan_segments` | One-time (2026-07-06): the pre-P0 legacy pipeline VAD-cut ~730k candidate WAVs that never made it into the P0-imported catalog. Classifies each as RECOVER (backfill into the normal catalog tables, then let the real `filter.*`/`tier.assign` nodes make the actual accept/reject call) or `pending_delete` (queued, no file touched) |
| `recover.reingest_pending` | `orphan_segments` (`pending_delete` rows) | `segments` | One-time (2026-07-12): re-admits `pending_delete` orphans into `segments` for a fresh pass through the *current* 3-model ASR pipeline instead of deleting them outright |
| `embed.backfill` | existing `.embed.npy` sidecars on disk | `speaker_embeddings` | One-time (2026-07-12, I/O optimization Phase 3): migrates sidecar-cached embeddings into the `speaker_embeddings.embedding` column so future reads don't need a filesystem round-trip |

## 4. Concurrency & orchestration

Three ways to run more than one node at a time, in increasing order of sophistication —
see `docs/ORCHESTRATOR_PLAN.md` and the `corpus-pipeline` skill for full design detail:

1. **`pipe run-many <node> -- <node> ...`** — one process, one shared DuckDB connection
   (`conn.cursor()` per node), concurrent via `asyncio.gather`. The basic building block;
   every node's `run_*()` function accepts `conn=` injection for this. Don't pair a node
   with a very large single `executemany` (e.g. `speaker.cluster`'s full recompute) against
   anything else — the long synchronous call starves its sibling. Never interleave two
   *different* GPU models on the same device — the per-device semaphore isn't fair-shared.
2. **`pipe chain run`** — codifies the full `ingest.commit` → `quality_tier.assign` DAG as
   12 ordered rounds, pairing genuinely-independent nodes via `run-many` where safe
   (`pipeline/tools/chain_runner.py`).
3. **`pipe chain colive`** — for a producer/consumer pair where the consumer's backlog
   should keep draining *while* the producer is still writing (e.g. `segment.vad_cut`
   feeding `pregate.snr`+`label.suite`), without the DuckDB single-writer file lock forcing
   full serialization. One process, one connection, the consumer re-polls its own
   `discover()` on an interval while the producer runs as a background `asyncio.Task`
   (`pipeline/tools/colive_runner.py`). Both `segment.vad_cut` and `pregate.snr` were
   modified to `await` inside their batch loop (instead of blocking synchronously on
   `ThreadPoolExecutor.result()`) specifically so they cooperate with this — see
   `pending_task.md` T14 for the full history, including the DNSMOS onnxruntime
   thread-oversubscription finding and its `--dnsmos-threads` cap fix.

## 5. Where to go for more

| Need | Go to |
|---|---|
| Day-to-day operating detail: tier semantics, ASR strategy, quality thresholds, calibration workflow, acceptance criteria | `.claude/skills/corpus-pipeline/SKILL.md` |
| Writing or editing a node: schema edits, audio I/O conventions, path rules | `.claude/skills/pipeline-node/SKILL.md` |
| Adding/triaging an audio source | `.claude/skills/corpus-sources/SKILL.md` |
| Why something is the way it is (full project history) | `DECISIONS.md` |
| Known failure modes from prior attempts | `docs/KNOWN_ISSUES.md` |
| Filter threshold rationale | `docs/QUALITY_SPEC.md` |
| Manifest field definitions | `docs/MANIFEST_SCHEMA.md` |
| Label-table design (TTS-quality A/B axis) | `docs/LABEL_FRAMEWORK_SPEC.md` |
| Concurrency/orchestrator design | `docs/ORCHESTRATOR_PLAN.md` |
| Open work | `pending_task.md` (tiered 🔴→🟢) |
| Completed work, with dates/commits | `done_task.md` |

---
name: corpus-pipeline
description: "Map of the catalog-driven DAG: what every `pipe run <node>` reads and writes, run-many concurrency rules, the ASR backend strategy, the two tier axes, the human-calibration UI workflow, and the dataset acceptance criteria. Load when running, debugging, or reasoning about pipeline stages end-to-end — as opposed to writing a new node (see the pipeline-node skill)."
---

# Operating the canto-hk-speech-pipeline DAG

Every node is a `python -m pipeline.cli run <node.name>` call; every node's input and
output is a table in `metadata/corpus.duckdb`. No node reads another node's sidecar files
directly. Every node is idempotent — discovery is a SQL anti-join against already-processed
rows, so any node can be killed mid-run and re-run without redoing work or duplicating output.

`pipe run --help` lists the live registered names; `ls pipeline/nodes/` lists the files.
Per-node detail beyond the one-liners here is in each node file's module docstring.

## Node map

| Node | Reads | Writes | One-line detail |
|------|-------|--------|-----------------|
| `ingest.download` | `sources/*.yaml` | staging JSON | yt-dlp/RSS, native container, zero transcode; holds no DB writer |
| `ingest.commit` | staging JSON | `raw_files` | only `ingest.*` step that opens the DuckDB writer |
| `ingest.probe` | `raw_files` | `raw_probe` | ffprobe metadata + L/R stereo correlation |
| `lang_screen.auto` | `raw_files` | `lang_screen` | raw-level Mandarin-vs-Cantonese pre-filter, runs **before** diarize (not `labels_lang` — that's `label.suite`'s per-segment audio lang-id) |
| `segment.diarize` | `raw_files` | `diarization_turns`, `raw_segments` | pyannote 3.1, sidecar-reuse-first |
| `segment.vad_cut` | `diarization_turns` | `segments` | Silero VAD within each turn → single-speaker 3–20s 48kHz FLAC |
| `pregate.snr` | `segments` | `pregate` | fast SNR/DNSMOS pre-gate before spending ASR GPU time |
| `asr.transcribe` | `segments` | `asr_results` | 2 active models — see ASR strategy below |
| `asr.agreement` | `asr_results` | `asr_agreement` | cross-model char-overlap (punctuation/digit-normalized), active models only |
| `filter.text` | `asr_agreement` | `filters_text` | length/English-ratio/Mandarin-ratio gates — no audio decode |
| `filter.acoustic` | `filters_text` (pass only) | `filters_acoustic` | SNR + DNSMOS — CPU worker-subprocess pool |
| `dedup.scan` | `segments`+`asr_agreement` | `labels_dupe` | T43: same normalized ASR text in ≥2 **distinct recordings** *and* duration spread ≤ 0.10 (the "same audio, not a re-read" guard) → keep one copy, mark the rest. Whole-scope recompute, prunes rows whose group dissolved. Feeds `filter.decide`'s `duplicate_audio` gate |
| `filter.decide` | both `filters_*` (+`labels_lang`/`speakers`/`labels_dupe`) | `filters` | merges into final `pass`/`fail_reason` |
| `g2p` | `asr_agreement` (verified text) | `g2p` | canto-hk-g2p → Jyutping, regex-validated `^[a-z]+[1-6]$` |
| `align.chars` | `asr_agreement` + `segments` | `alignments` | Qwen3-ForcedAligner-0.6B-hf per-character timestamps, gold+auto_gold scope only |
| `pause.plan` | `alignments` | `pause_plan` | classifies mid-sentence punctuation gaps (no_pause/short/long) via frozen `metadata/labels/pause_calibration.json` cutoffs — feeds manifest's `text_pause`/`punct_audit`; see `docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md` |
| `speaker.embed` | `segments` | `speaker_embeddings` | ECAPA-TDNN d-vector, sidecar-`.npy`-reuse-first |
| `speaker.cluster` | `speaker_embeddings`+`segment_turns`+`pregate` | `speakers` | Two-stage clustering (within-recording group → global cross-source link), whole-scope recompute. **Two calibrated thresholds, not one** (T40): Stage 1b compares segments, Stage 2 compares pooled group centroids — different spaces, different curves, so `speaker_calibration.json` v2 carries `stage1_split_cosine` + `stage2_merge_cosine` separately. Cannot-link binds **only path-1a (real diarization tag) groups** — a 1b split is clustering output, not evidence of two people, and constraining it made the split permanent. Re-measure with `python -m pipeline.tools.speaker_calibration_probe`; see `docs/SPEAKER_RECLUSTER_PLAN.md` (§3 superseded) + `DECISIONS.md` 2026-07-26 |
| `speaker.turns` | `segments` + legacy `_segments.jsonl` sidecars | `segment_turns`, `recording_turns_scan` | T39 Phase 1: backfills `segments.recording_key`/`raw_id`, imports real `SPEAKER_NN` diarization tags; see `docs/SPEAKER_RECLUSTER_PLAN.md` |
| `speaker.gender` | `speakers` | `speaker_gender` | T44 (2026-07-29): per-**speaker** (not per-segment) gender classification, audeering wav2vec2 age-gender model (GPU). Own table, not a `speakers` column, since `speaker.cluster` rewrites `speakers` wholesale every recompute; `manifest.py` LEFT JOINs it in |
| `tier.assign` | `asr_agreement`+`filters` | `tiers` | verification-confidence tier — see "Two tier axes" |
| `quality_tier.assign` | `tiers`+`filters`+`labels_*` | `quality_tiers` | A/B acoustic-cleanliness tier, gold+auto_gold scope only |
| `calibrate.sample` | `asr_agreement`+`filters`+`tiers` | `calibration_review` | queues a random sample for human review |
| `manifest.build` | `filters`+`g2p`+`speakers`+`tiers`+`pause_plan` | **nothing** — in-memory only, prints a summary | ⚠️ does NOT write `metadata/*.jsonl` despite the name; use `manifest.export` for that (tripped up 2026-07-29, Speaker ID v2 Phase B) |
| `manifest.export` | same join as `.build` | `metadata/*.jsonl` | the actual file-writer: final JSONL + 95/5 split; `--min-tier` / `--min-quality-tier` / `--min-agreement` |
| `report.build` | same join as `manifest.build` | `metadata/DATASET_REPORT.md` | live acceptance-criteria report |
| `label.suite` / `.music` / `.prosody` | `segments`/`raw_files` | `labels_*` | decode-once fan-out for the TTS-quality label store |
| `label.calibrate` / `label.store` | label tables | `metadata/labels*.jsonl` | rate/pitch calibration + bucketed label export |
| `recover.orphans` / `rebalance.segments` / `raw.flac` | — | — | one-time utilities, all done — see `DECISIONS.md` |

Milestone status: P0–P5 done, P6 (scale readiness) not started —
`docs/REARCHITECTURE_IMPLEMENTATION_PLAN.md` §8 is authoritative.

## Concurrency — `pipe run-many`

DuckDB's write lock is per-*process*, so two separate `pipe run X` invocations can never
hold the writer at once. `pipe run-many <node> -- <node>` opens **one** shared connection and
gives each node its own `conn.cursor()`, running them concurrently via `asyncio.gather`
(e.g. a GPU node beside a CPU node). All node call sites accept `conn=` injection.

Two measured caveats:

1. **Don't pair a node with a very large discovery anti-join or a very large single
   `upsert_rows()`** (e.g. `speaker.cluster`'s 500k-row `executemany`) with anything else —
   the long synchronous call starves the sibling.
2. **Never interleave two *different* GPU models on the same device.** The per-device
   `target=1` semaphore is not fair-shared and one model starves completely. Run those
   sequentially-exclusive.

A background sampler polls `nvidia-smi` and yields GPU pool targets when a foreign process
is using a GPU. Design + status: `docs/ORCHESTRATOR_PLAN.md`.

## ASR strategy

Two active backends, run per segment:

- **`qwen3_asr`** (Qwen3-ASR-1.7B, transformers, `language="Cantonese"`; not Whisper-derived)
  — **always pass `--batch 64`**; the CLI default of 8 costs ~2.4× throughput.
- **`sense_voice`** (SenseVoice-Small, funasr, CTC non-autoregressive, `language="yue"`,
  ~105× RTF) — emits Simplified, converted to Traditional HK via OpenCC `s2hk`;
  emotion/audio-event tags kept in `asr_results.metadata`, stripped from `text`.

Run each model sequentially-exclusive across both GPUs (caveat 2 above). Two Whisper-family
models (`whisper_v3`, `canto_ft`) are retired for accuracy (17–36% CER vs qwen3's ~0.4% on
human-verified samples — `DECISIONS.md`); their historical `asr_results` rows are kept but
never dispatched or read. `asr.agreement` computes over active models only: an id becomes
eligible once ≥2 active models have landed, and a late straggler re-triggers recompute.

Never auto-trust a single ASR output. Never `language="yue"` on any Whisper-family model
(decoder collapse — `docs/KNOWN_ISSUES.md` §9; Qwen3-ASR and SenseVoice are unaffected).

**Known limitation**: `filter.text` / `filter.decide` / `tier.assign` discovery is bare
row-existence, so segments filtered or tiered *before* a later model improved their agreement
are not automatically re-evaluated.

## Two tier axes — same word, different things

- **`tiers` / `tier.assign` = verification confidence.** `gold` (human-verified via calibrate
  serve) · `auto_gold` (statistical only, **not** human-verified: agreement ≥ 0.92 AND
  `filters.dnsmos` ≥ 3.5, sample-QA'd) · `silver` (≥ 0.85) · `bronze` (≥ 0.70, lowest
  manifest-eligible, highest QA sample rate) · `excluded` (< 0.70, or human-rejected /
  gate-excluded).
- **`quality_tiers` / `quality_tier.assign` = A/B acoustic cleanliness**
  (`docs/LABEL_FRAMEWORK_SPEC.md` §10, scoped to gold+auto_gold only). Tier A (pretrain) =
  the entire scope; Tier B (clean fine-tune) = `dnsmos ≥ 3.7 AND music_prob < 0.10 AND
  overlap_ratio < 0.05`.

Threshold history and rationale: `DECISIONS.md` + `docs/FINDINGS_ASR_AGREEMENT_THRESHOLDS.md`.

## Human calibration

`calibrate.sample` queues segments; `pipe calibrate serve` is the local browser review UI.

- A `'verified'` decision flips `asr_agreement.text_verified` + `tiers.tier='gold'`.
- A `'rejected'` decision flips `tiers.tier='excluded'` (removes the segment from manifest
  eligibility). The **Mandarin** button (`M` key) is a one-click `rejected` +
  `flag_reason='mandarin'`.
- **Offline mode**: the UI never blocks on the catalog. Decisions buffer to
  `metadata/calibration_pending_decisions.jsonl`; reads fall back to a JSON snapshot
  (`pipe calibrate export-snapshot`) when the writer lock is held. Run
  `pipe calibrate flush-pending` once the writer is free (safe to re-run).
- **Never bulk-delete `pending` review rows without flushing the buffer first.**
  `pipe calibrate prune-excluded` (also the UI's 🧹 button) does this safely: flush, then
  delete pending rows whose segment a later gate already excluded.
- The **Pause QC** tab spot-checks the frozen `pause_calibration.json` no_pause/short/long
  cutoffs by ear against real audio. It is not part of the `text_verified`/tier gate — it
  feeds recalibration decisions only. See `DECISIONS.md` for the versioned-constants
  convention that gates ever changing those cutoffs.

## Quality thresholds

`docs/QUALITY_SPEC.md` holds the rationale for every gate. Current bars:
duration 3–20 s · DNSMOS P.835 OVRL ≥ 3.0 · SNR ≥ 25 dB · ASR agreement ≥ 0.80 char-overlap ·
Mandarin ratio ≤ 0.15 · English ratio ≤ 0.30 · ≥ 5 and ≤ 150 characters after punctuation
removal · exactly one speaker per segment.

Manifest field definitions, validation rules, and worked examples: `docs/MANIFEST_SCHEMA.md`.

## Acceptance criteria

`pipeline/nodes/report.py`'s `ACCEPT` dict is the executable source of truth; this table
mirrors it. `pipe run report.build` computes fresh from the catalog and writes
`metadata/DATASET_REPORT.md` with PASS/FAIL per criterion.

| Criterion | Target |
|-----------|--------|
| Total clean hours | ≥ 100 h |
| Unique speakers | ≥ 100 |
| Sample rate | 48000 Hz, 100% of segments |
| DNSMOS median (p50) | ≥ 3.2 |
| SNR median (p50) | ≥ 30 dB |
| Jyutping valid rate | ≥ 99% |
| Single-speaker segments | 100% |
| Distinct sources | ≥ 3 |
| Distinct domains | ≥ 3 |
| Duration in 3–20 s range | 100% |
| Windows paths in manifest | 0 |

Single-speaker is a pipeline-design guarantee (VAD cuts always fall inside one
diarization-detected turn), reported separately rather than as a computed PASS/FAIL row.

**`text_verified` is deliberately NOT an acceptance criterion** — removed 2026-07-24
(`DECISIONS.md` same date). It remains a real per-segment field, reported as an
informational percentage in `DATASET_REPORT.md`'s Summary, and is what the `gold` tier
requires. Corpus-wide 100% human verification was never the actual gate: the
verification-confidence tier system is the pipeline's designed substitute for exhaustive
human review, and full manual calibration is owner-paced and ongoing. Run `--min-tier gold`
to see the strictly human-verified subset's own numbers.

**CHECKPOINT**: when all criteria pass, stop and present `DATASET_REPORT.md` for human
review before the corpus is used for TTS model training.

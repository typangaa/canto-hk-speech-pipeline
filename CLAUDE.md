# canto-hk-speech-pipeline — HK Cantonese TTS dataset

Collect, clean, and annotate 100–500 hours of **Hong Kong Cantonese** speech from public
sources into a self-owned TTS training corpus with 100+ unique speakers. The system is the
`pipeline/` Python package: a catalog-driven DAG where `metadata/corpus.duckdb` is the single
source of truth for every stage's state. The old flat `scripts/01_*.py…` chain is retired.

This file covers what you can't find out by reading the repo. Everything else is discoverable
— `ls pipeline/nodes/`, `pipe run --help`, and each node's module docstring describe the DAG
better than a table here would.

## Where to look

| Need | Go to |
|---|---|
| Running/debugging a DAG stage, tier semantics, acceptance criteria | `corpus-pipeline` skill |
| Writing or editing a node, schema edits, audio I/O, paths | `pipeline-node` skill |
| Adding or triaging an audio source | `corpus-sources` skill |
| Why something is the way it is (all project history) | `DECISIONS.md` |
| Failure modes from prior attempts, in depth | `docs/KNOWN_ISSUES.md` |
| Open work, tiered 🔴→🟢 | `pending_task.md` |
| Completed work, with dates/refs | `done_task.md` |
| Last session's state | `PROGRESS.md` (gitignored) |
| Milestone status · concurrency design · labels · thresholds · manifest fields | `docs/` — `REARCHITECTURE_IMPLEMENTATION_PLAN.md` §8 · `ORCHESTRATOR_PLAN.md` · `LABEL_FRAMEWORK_SPEC.md` · `QUALITY_SPEC.md` · `MANIFEST_SCHEMA.md` |
| Data paths (SSOT) | `config/storage_layout.yaml` — not the repo-local `data/` |

`docs/archive/` is executed or superseded plans — historical, not maintained.

## Session habits

Start by reading `PROGRESS.md` and `pending_task.md` — they carry state nothing else does.
Beyond that, check what the task actually needs: `df -h /mnt/Drive{2,3}/` before anything
that writes segments, `nvidia-smi` before a GPU node, `pipe catalog verify` before and after
anything that touches the catalog broadly.

Update `PROGRESS.md` at the end of each session (stage · completed · stats · next · blockers).
When a `pending_task.md` item completes, **move it to `done_task.md`** with date and commit in
the same session — it is the record of fixed-vs-open, so don't just delete the entry. Once
`done_task.md` holds more than ~2 weeks of entries, relocate the older ones verbatim into a new
dated `DECISIONS.md` section.

For delegated subtasks, prefer `weir -c ~/.config/weir/weir.toml chat agy-gemini "<prompt>"`
(online search) or `agy-sonnet` (coding). Reports may land in
`~/.gemini/antigravity-cli/brain/<uuid>/<name>.md`.

## Hard constraints

Repo location: moved 2026-12-06 to `/home/typangaa/Documents/cantonese-tts-project/canto-hk-speech-pipeline` (sibling `canto-g2p` at `../canto-g2p`). Old `~/Documents/canto-hk-speech-pipeline` paths are stale.

Non-negotiable. Never override for a technical reason.

1. **HK Cantonese only.** Reject audio that is primarily Mandarin, Guangzhou Cantonese, or
   overseas Cantonese.

2. **No WenetSpeech-Yue or third-party datasets.** This corpus is self-owned and
   self-collected — only publicly accessible web sources downloaded directly.

3. **No code from prior project directories** — `../cantonese-tts/`, `../cantonese-tts-old/`,
   `../CantoNeu/`, `../gemini-hk-canto-tts/`, `../gemma-hermes--tts/`, `../qwen36-hermes-tts/`.
   Never `cp` or `import` from them. Their lessons are already encoded in
   `docs/KNOWN_ISSUES.md`.

4. **Absolute Linux paths only.** Raw under `/mnt/Drive2/canto-corpus/data/raw/`; segments
   2-way sharded across `/mnt/Drive{2,3}/canto/segments/` (Drive4 retired 2026-09-07) via
   `config/storage_layout.py:shard_index()` — never hand-pick a shard. No relative paths, no
   Windows-style paths (`/mnt/d/`, `/mnt/c/Users/`).

5. **Single-speaker, VAD-based segmentation only.** Never hard-cut at a fixed duration. Cut at
   Silero-VAD pause boundaries *within* diarization-detected single-speaker turns, so no clip
   spans a speaker change. Target 3–20 s.

6. **48 kHz mono lossless master, never lower, never lossy.** WAV or FLAC only — never Opus,
   MP3, or any lossy codec as a segment master. Downsampling is irreversible. Transient 16 kHz
   copies for VAD/ASR/DNSMOS only. New segments are FLAC; legacy WAV is not re-encoded.

7. **Never `language="yue"` in Whisper.** Decoder collapse on large-v3. Use a Cantonese
   fine-tuned model and/or `language="zh"` with a written-Cantonese prompt. Always run
   multiple ASR models; a human calibrates the canonical text.

8. **Validate Jyutping format explicitly.** Every space-separated token must match
   `^[a-z]+[1-6]$`; reject a segment when > 5% of its tokens fail. Run G2P on verified text,
   never raw single-ASR output.

9. **NEVER publish the dataset — zero-risk policy.** The corpus is private, for training the
   owner's own canto-tts model only. Do not publish, upload, or share anywhere: the
   dataset/manifests, raw or filtered audio, per-segment `source_url`s, or the reconstruction
   recipe (`reconstruct.py`, `metadata/manifest_release.jsonl`,
   `metadata/excluded_no_url.jsonl`). A trained **model** may be released later (weights only,
   never data); the pipeline *code* stays open source. Release and reconstruction scripts are
   dormant and must never be acted on without explicit owner approval. See `DECISIONS.md`
   2026-06-29.

## Gotchas

These silently corrupt data or waste hours. None is inferable from the code.

**Discovery anti-joins must key on `provenance`, not row existence.** `filters`, `g2p`,
`tiers`, and `raw_segments` were pre-populated by the one-time P0 import of the old manifest
(455,299 rows), so a bare "does a row exist" anti-join finds zero work forever.

**`uv pip install <pkg>`, never `uv sync`.** The `.venv` has GPU torch installed outside lock
tracking; `uv sync` prunes the CUDA libs and breaks torch. Run things with `.venv/bin/python3`
— the system python has neither duckdb nor torch.

**Two things are called "tier" and they are unrelated.** `tiers`/`tier.assign` is verification
confidence (`gold`/`auto_gold`/`silver`/`bronze`/`excluded`); `quality_tiers`/
`quality_tier.assign` is A/B acoustic cleanliness. Never conflate them — details in the
`corpus-pipeline` skill.

**`asr.transcribe`'s `--batch` default was fixed to 64 (2026-08-01)** — used to default to 8,
which for `qwen3_asr` cost ~2.4× throughput (the model's own internal batch cap was hardcoded
to 64 in `Qwen3ASRWorker`, completely disconnected from `--batch`, so a sub-64 `--batch` starved
it regardless). 96/128 measured no further gain over 64 on this GPU (within noise). If you ever
see `--batch 8` explicitly passed anywhere for this node, it's stale advice — remove it.

**Never interleave two different GPU models on one device** under `pipe run-many` — the
per-device semaphore isn't fair-shared and one model starves outright.

**Never bulk-delete `pending` calibration-review rows without flushing the offline buffer
first.** Use `pipe calibrate prune-excluded` (or the UI's 🧹 button), which flushes then deletes.

**G2P tooling is a minefield.** `pycantonese` ≥ 4.1.0 concatenates Jyutping syllables without
spaces in ~47% of cases; `ToJyutping` spells English letter-by-letter (`[S][E][N][D]`),
breaking alignment. Only **canto-hk-g2p** (`github.com/typangaa/canto-hk-g2p`) is acceptable,
and constraint 8's regex validation still applies on top of it.

**A `;` inside a trailing SQL comment in `schema.sql` silently corrupts the schema.**
`init_schema()` strips only full-line comments before splitting on semicolons; the failure
surfaces much later as an opaque `ParserException`.

**`filter.text` / `filter.decide` / `tier.assign` discovery is bare row-existence**, so
segments filtered or tiered before a later ASR model improved their agreement are not
automatically re-evaluated. Known limitation, not yet fixed.

**`ingest.download --source youtube --cookies-from-browser chrome` hits a YouTube bot-check
wall that looks like a cumulative penalty against the cookie identity itself**, not per-channel
or per-session — 4 separate attempts (2026-08-03 through 08-08) each triggered faster than the
last (35min → ~2min), regardless of channel order or whether another session ran concurrently.
Never retry without a genuine multi-day gap since the last wall; see `pending_task.md` T47 for
the full timeline and a manual staging-recovery recipe for files downloaded but killed
mid-channel (`append_staged_rows()` only fires once per channel, after its subprocess returns).

**`sources/*.yaml` files mix a top-level entries list with a trailing top-level
`download_config:` dict** — `_load_entries()` in `ingest_download.py` parses only the content
*before* that marker. Moving/reordering entries past it (e.g. to reprioritize which channels
get processed first) silently truncates parsing to a fraction of the real entry count with no
error. Verify `total entries` count before/after any reorder edit.

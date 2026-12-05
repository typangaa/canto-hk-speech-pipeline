# Decision Log — canto-hk-speech-pipeline

## 2026-06-09 — Project Scope and Data Sources
**Decision**: Build self-owned HK Cantonese dataset from RTHK + YouTube + Podcast + other HK TV. Target 100–500h, 100+ speakers.
**Alternatives considered**: WenetSpeech-Yue (rejected — user wants self-owned data); single-source RTHK only (rejected — too narrow domain and speaker diversity).
**Rationale**: Self-owned data gives full control over quality, licensing, and metadata. Multiple sources ensure domain and speaker diversity.

---

<!-- Subsequent agent sessions append decisions below this line -->

## 2026-06-09 — Audio storage at 48 kHz mono master
**Decision**: Store every segment as a 48 kHz mono WAV master. Generate transient 16 kHz copies only for VAD/diarization/ASR/DNSMOS, never overwriting the master.
**Alternatives considered**: 16 kHz (rejected — telephone-band, unusable for any modern TTS codec; the prior RTHK pipeline's 16 kHz choice was an ASR habit and is a dead-end); 24 kHz (viable for NeuCodec/F5 but caps out MOSS-Nano which is 48 kHz).
**Rationale**: Downsampling is irreversible; 48 kHz keeps every candidate TTS architecture open (NeuCodec 24k, F5-TTS 24k, MOSS-Nano 48k). Storage cost (~3× vs 16 kHz) accepted by user. See KNOWN_ISSUES.md §11.

## 2026-06-09 — Multi-ASR + human calibration
**Decision**: Run several ASR models per segment (Cantonese fine-tuned Whisper + base large-v3 with `language="zh"` + written-Cantonese prompt). Store all candidates + a cross-model agreement score. A human produces the canonical `text` in a dedicated calibration stage (05). G2P and the final manifest consume only verified text.
**Alternatives considered**: single `language="yue"` pass (rejected — causes decoder collapse on large-v3, confirmed Jan 2026); single fine-tuned model auto-trusted (rejected — user explicitly wants multiple references + manual calibration for quality).
**Rationale**: User requirement. Cross-model agreement is a far better quality signal than single-model confidence for Cantonese, and human calibration sets the ground-truth bar. See KNOWN_ISSUES.md §9.

## 2026-06-09 — Speaker diarization before segmentation
**Decision**: Run pyannote (or WhisperX) diarization first; cut VAD clips only within single-speaker turns. Reject overlapping-speech regions. Per-file diarization labels are clustered into global speaker_ids in stage 8.
**Alternatives considered**: VAD-only segmentation (rejected — multi-speaker programs like 城市論壇/鏗鏘集 would produce clips spanning speaker changes, corrupting training and speaker labels).
**Rationale**: TTS training clips must be single-speaker. See KNOWN_ISSUES.md §10.

## 2026-06-09 — DNSMOS via speechmos
**Decision**: Compute DNSMOS with `speechmos` (`dnsmos.run(audio16k, sr=16000)["ovrl_mos"]`), on a 16 kHz copy.
**Alternatives considered**: a fabricated `dnsmos` package (the earlier draft's `from dnsmos import DNSMOS` does not exist); torchmetrics `DeepNoiseSuppressionMeanOpinionScore` (acceptable alternative).
**Rationale**: `speechmos` is the real, verified package. DNSMOS models expect 16 kHz input. See KNOWN_ISSUES.md §4.

## 2026-06-09 — Licensing / usage scope
**Decision**: Treat the corpus as internal research / model-training only; do not redistribute raw source audio. Record source_url for provenance. Prefer public-broadcaster (RTHK) content.
**Rationale**: "Self-owned" means self-collected, not licensed for redistribution. See KNOWN_ISSUES.md §12.

## 2026-06-09 — ASR Model A: simonl0909/whisper-large-v2-cantonese (local ct2)
**Decision**: Use `simonl0909/whisper-large-v2-cantonese` (converted to ctranslate2 format at `data/ct2_models/whisper-large-v2-cantonese`) as the primary Cantonese ASR model. Use `Systran/faster-whisper-large-v3` (cached) as the secondary model with `language="zh"` + Cantonese written-form prompt.
**Alternatives considered**: `khleeloo/whisper-large-v3-cantonese` (not tested — simonl0909 already available); `openai/whisper-large-v3` via HuggingFace (rejected — HF cache has Transformers format, not ctranslate2; use Systran mirror instead).
**Rationale**: simonl0909 model reliably produces authentic HK Cantonese orthography (係、唔係、噉、㗎、喺、佢哋) with no prompting. The large-v3 tends toward formal Mandarin Chinese orthography even with the Cantonese prompt. Agreement scores are often lower (0.6-0.8) due to writing system differences, not transcription errors — human calibration in stage 5 will select the canonical Cantonese form. This is the expected design.

## 2026-06-09 — Sequential model loading (two-pass transcription)
**Decision**: Load ASR models one at a time rather than simultaneously. Pass 1: Cantonese model transcribes all segments and stores results in memory. Pass 2: large-v3 transcribes all segments. Then write all `.transcript.json` files at once.
**Alternatives considered**: Load both simultaneously (rejected — 2 × float16 models ~6-7GB exceeds GPU 1's available 5.4GB); per-segment model switching (rejected — model loading overhead per segment too slow ~15s × 1906).
**Rationale**: GPU 0 occupied by llama-server (root process, ~23GB). GPU 1 has 5.4GB free. int8_float16 quantization allows each model to fit (~2GB each). Two-pass gives full throughput (~3.5 segs/sec).

## 2026-06-09 — DNSMOS filter metric: sig_mos not ovrl_mos
**Decision**: Use `sig_mos` (speech clarity MOS, typical range 3.0–5.0) rather than `ovrl_mos` (overall MOS) as the DNSMOS quality gate. Threshold remains ≥3.0.
**Alternatives considered**: `ovrl_mos ≥ 3.0` (original plan — only 18% of RTHK segments pass because documentary/broadcast audio has background music and ambient sound); `p808_mos` (possible but less commonly used for filtering).
**Rationale**: RTHK 鏗鏘集 documentary has consistent background music and ambient audio, which DNSMOS penalizes heavily in `bak_mos` (background score ~2.3–2.5). But `sig_mos` (speech clarity) is 3.4–3.5, indicating the speech itself is clear. For TTS training, speech clarity is what matters; background can be separated if needed. Using `ovrl_mos ≥ 3.0` would reject ~82% of segments from high-quality broadcast audio, which is counter-productive. Note: `dnsmos_ovrl` is still stored in filter.json for reference.

## 2026-06-29 — Dataset will NOT be released (zero-risk); focus shifts to quality
**Decision**: The corpus will **not** be open-sourced or shared in any form. This supersedes/strengthens the 2026-06-09 "internal research only" decision into an explicit no-publish policy: never release the dataset, manifests, raw/filtered audio, per-segment `source_url`s, or the reconstruction recipe. A canto-tts **model** trained on the data *may* be published later (weights only, never the data). The pipeline **code** stays open source (Apache 2.0). Effort now focuses entirely on improving dataset quality for TTS training.
**Alternatives considered**:
  - Metadata-only "reconstruction recipe" HF release (built + validated as A1–A3): rejected. A3 proved real friction — YouTube needs user cookies + a JS runtime (anti-bot), and ~30% of podcast segments are unreconstructable due to dynamic ad insertion (same timestamp → different audio after re-download). Reconstruction also forces exposing every copyrighted `source_url`.
  - Ship audio directly like VieNeu-TTS (gated + CC-BY-NC, no provenance disclosed): rejected — still carries copyright exposure; owner wants zero risk.
**Rationale**: Owner prefers no risk at all. Private use for model training has the lowest exposure. The release infrastructure (`reconstruct.py`, `scripts/10_enrich_manifest.py`, `metadata/manifest_release.jsonl`, `metadata/excluded_no_url.jsonl`) is **kept dormant** rather than deleted — the no-release decision is not necessarily permanent — but must never be acted on without explicit owner approval. See CLAUDE.md Hard Constraint #9.
**Quality priorities (all selected, TTS-focused)**: (1) music/jingle + overlap detection → tag clean-speech segments; (2) speaker cluster purity audit + per-speaker count/hours stats; (3) loudness normalisation (−23 LUFS) + leading/trailing-silence boundary trim; (4) duration filtering (2–15 s TTS subset) + silver-tier transcript accuracy (WER) estimate.

## 2026-07-04 — Segments master format: FLAC (lossless), not WAV or Opus
**Decision**: New segments going forward are written as **FLAC** (lossless), not 16-bit PCM WAV. Hard Constraint #6 is reworded from "48 kHz mono master, never lower" to "48 kHz mono **lossless** master, never lower, never lossy" — WAV and FLAC are both acceptable containers, Opus/MP3/any lossy codec is never acceptable as a segment master. Existing 843G of legacy WAV segments are **not** re-encoded (no re-transcoding of an existing master, per the §3 non-destructive discipline already established for raw audio) — the decode layer already reads FLAC natively via `soundfile`, so mixed WAV+FLAC masters are transparent to every downstream consumer (filter, G2P, manifest export, canto-tts training).
**Alternatives considered**:
  - Stay on WAV (rejected): under the current "keep Stage-6-rejected candidate clips" retention policy (see [[canto-corpus-rearchitecture]] memory, 2026-07-04 capacity investigation), every new raw file segmented continues to produce ~2.46× more physical bytes than its catalog-tracked hours (Stage 3 writes every candidate clip; Stage 6 only promotes the QC-passing subset). Projected forward against the ~4.3 TiB of free space expected after the P5 raw→opus transcode, WAV realistically yields only ~5,300 new catalog-hours (~6,300h total with the existing 1,004.5h) — clears the 5× scale target but **not** the 10× target (10,000h).
  - Opus (lossy) as segment master (rejected): would trivially clear any realistic scale target (~31,800 new catalog-hours even after the 2.46× overhead), but a lossy-compressed **master** risks vocoder/codec training degradation (see `docs/archive/REARCHITECTURE_IMPLEMENTATION_PLAN_DESIGN_DETAIL.md` §13.1 — EURASIP MP3-vocoder findings, Valin SSW 2019 LPCNet+low-bitrate-opus, arXiv:2111.02380) and would permanently foreclose ever re-deriving a truly lossless master. Opus remains the right choice for **raw** (P5), which is a re-downloadable/re-segmentable intermediate, not a training master.
**Rationale**: FLAC yields ~9,650 new catalog-hours even after applying the 2.46× reject-clip overhead (~10,650h total) — the only format among the three that reliably clears the 10× (10,000h) scale target under the current retention policy, while remaining fully lossless. This closes `docs/archive/REARCHITECTURE_IMPLEMENTATION_PLAN_DESIGN_DETAIL.md` §10 Q1 ("10× segments format leans FLAC, confirm with P6 projection data before finalizing") — the 2026-07-04 capacity investigation numbers serve as that confirming projection. Owner sign-off given 2026-07-04. See CLAUDE.md Hard Constraint #6 (reworded) and `docs/archive/REARCHITECTURE_IMPLEMENTATION_PLAN_DESIGN_DETAIL.md` §10 Q1.

## 2026-07-04 — Raw backlog format: FLAC confirmed by owner; new-download policy clarified
**Decision (owner confirmed)**: the existing ~1.6T raw WAV backlog transcodes to **FLAC**, not Opus — reversing §7.1's original opus choice for this one item. Owner's rationale: consistency with the segments FLAC decision and zero additional generation loss outweighs the ~420GB extra space (FLAC ~570GiB vs opus's estimated ~150GiB, both measured/estimated 2026-07-04).
**New-download policy — clarified, NOT changed**: the owner then asked whether *future* downloads should also be converted to FLAC "to compress." Tested empirically (ffmpeg, real files): re-encoding the native source codec to FLAC makes files **2.1-3.5× BIGGER**, not smaller (a YouTube opus sample: 33.4MB native → 70.7MB FLAC; an RTHK AAC sample: 5.2MB native → 18.1MB FLAC) — lossy codecs discard perceptually-irrelevant information to achieve compression ratios no lossless format can match, so FLAC-encoding an already-lossy decode only bloats it with zero fidelity gain. **Conclusion: future downloads must NOT be converted to FLAC** — §7.1's original policy point 1 (keep the native bestaudio container — opus for YouTube, AAC/m4a for RTHK/podcast — skip the WAV round-trip entirely) remains correct and is reaffirmed, unchanged.
**Implementation gap found (2026-07-04)**: that native-container policy was approved 2026-07-02 but was **never actually implemented** — `sources/youtube_channels.yaml` line 2771 still hardcodes `audio_format: "wav"`, and no `ingest.download` DAG node exists yet (only `ingest_probe.py`, which reads metadata, not download-and-store). New downloads have continued converting to bloated 48kHz WAV every day since the policy was approved. This is an independent, low-risk fix (not gated on P5) — flip the yt-dlp postprocessor config and build `ingest.download` per the DAG node table (§6) to store the native container + record its codec, rather than force-converting to WAV.
**Scope note**: the FLAC-vs-opus question only ever applied to the existing WAV backlog, never to future downloads (§7.1 already routed future downloads around this choice via the native-container policy) — this was confirmed, not new information, but worth restating since it resolves the "is this pipeline only handling historical data" concern raised when this was reopened.

## 2026-07-04 — Raw master format: FLAC vs Opus reopened, then RESOLVED (see entry above)
**Status**: RESOLVED — owner confirmed FLAC for the existing backlog (see "Raw backlog format" entry above, which also covers the new-download-policy follow-up question). Kept below for the full tradeoff analysis that led to that confirmation. Originally this entry asserted FLAC as settled without checking prior context first — recorded here as-is as the analysis trail. This entry originally asserted FLAC as settled; on closer reading of `docs/archive/REARCHITECTURE_IMPLEMENTATION_PLAN_DESIGN_DETAIL.md` §7.1 ("Raw → opus — owner 已拍板壓縮路線"), the opus choice was **already an explicit, deliberated 2026-07-02 owner decision** (see that plan's header: "已拍板決定 ... 4. Raw 容量策略 = 壓縮保留(opus;唔行 transient-delete)") that already weighed the exact "second lossy generation" risk raised below (§7.1's own "誠實 caveat" paragraph) and accepted it explicitly, while separately solving the future-ingest problem (new downloads keep native bestaudio container, never round-trip through WAV at all — so this tradeoff never applies to anything downloaded from 2026-07-02 onward, regardless of which way this reopened question resolves). This correction should not have been declared unilaterally without weighing §7.1's existing reasoning; it is presented here as a reopened question with new measured data, for the owner to re-confirm or reaffirm the original opus call.

**The tradeoff, with both existing (§7.1) and new (this session) reasoning**: `raw_files` currently has 5,065.1 raw-hours; no deletion of raw after segmentation has ever been implemented (grepped `pipeline/` — no `unlink`/`rmtree` tied to raw exists), so despite `config/storage_layout.yaml`'s "raw policy: TRANSIENT" comment, raw is in practice retained indefinitely — for the same reason rejected segment candidate clips are kept (§ above): to allow future re-derivation (better diarization/VAD models, revised clipping policy) without re-downloading. Any audio kept for future re-derivation is functionally a master and must follow Hard Constraint #6 (lossless, never lossy) — the same logic that put segments on FLAC applies to raw.
**New evidence** (measured via `ffprobe` on real files, not assumed): YouTube-sourced raw's original codec is already **Opus** (48kHz stereo — YouTube's own delivery format), RTHK-sourced raw's original codec is **AAC 32kHz/64kbps** (even lower quality). Our "raw" WAV is therefore *never* a first-generation lossless master — it is already a decode of lossy source audio. Re-compressing it to Opus again would stack a **second lossy generation** on top (lossy→PCM→lossy is not bit-identical; artifacts compound) — a form of generation loss the project already flagged as a risk for the 246 never-segmented raw files, which turns out to generalize to *all* retained raw, not just those 246. FLAC avoids this entirely: it freezes the current (already source-lossy, but stable) bit content with zero additional loss.
**Alternatives considered**: Opus 128k for raw (original 2026-07-02 plan, rejected 2026-07-04): assumed raw was truly transient and safe to degrade further once segmented; both assumptions were wrong (no deletion code exists; source is already lossy so a second lossy pass compounds loss, it doesn't merely "match" existing quality).
**Capacity re-check** (measured, not estimated — 5 real raw files and 15 real segment clips FLAC-encoded and compared byte-for-byte): actual FLAC ratio ≈ **35% of WAV for raw**, **34% of WAV for segments** (both far better than the generic "~55% for speech" textbook estimate used in the earlier capacity table). Raw→FLAC frees ~1.03 TiB on Drive2 (vs ~1.3-1.5TiB assumed for opus — comparable). Total free for new segments ≈ 3.93 TiB → FLAC segments at the real measured density (117.2 MB/h) yield ~14,300 new catalog-hours even after the 2.46× reject-clip overhead, ~15,300h total — clears the 10× (10,000h) scale target with ~53% margin, a *better* margin than the original opus-raw-assumption estimate (~10,650h), because real segment FLAC compression outperforms the generic estimate.
**Rationale**: Consistency with the just-adopted lossless-master principle (Hard Constraint #6 applies uniformly to any retained audio, not just segments); avoids compounding a second lossy generation onto already-lossy YouTube/RTHK source audio; and the measured (not estimated) capacity numbers show no real cost to this choice — FLAC-for-raw still comfortably clears the 10× target. Supersedes the raw→opus half of the 2026-07-04 capacity investigation entry above.

## 2026-07-04 — Storage format policy FINALIZED after external research (owner re-confirmed all three tiers)
**Decision (owner confirmed all three, same day, after an online research pass via agy-gemini)**:
  1. **Segments tier = FLAC 48kHz mono** (re-confirmed). Research validation: every TTS-oriented public corpus uses lossless (Emilia → 24kHz WAV via Emilia-Pipe; LibriTTS/LibriTTS-R → 24kHz WAV); the corpora that ship lossy Opus 32kbps (GigaSpeech, WenetSpeech) are ASR corpora accepting the tradeoff for distribution size. TTS training is the single most codec-artifact-sensitive downstream — models learn compression artifacts as speaker/channel traits and reproduce them (Emilia paper's explicit motivation for lossless standardization + DNSMOS filtering, arXiv:2407.05361).
  2. **Existing raw WAV backlog (~1.6T) = FLAC** (re-confirmed). The WAVs are our only remaining copy (99.7%+ of original native containers already deleted after the old WAV-conversion step), so WAV→FLAC is a pure lossless archival move (bit-exact, PCM-compare verifiable, measured ratio ~35.2% → ~570GiB). Opus 48k would save a further ~420GB but adds a lossy generation to the only copy — now explicitly contradicted by archival best practice (see 3).
  3. **Future downloads = keep the native container untouched, ZERO transcode** (NEW — supersedes and closes the per-source "harmonize to mono opus 48kbps" direction explored earlier the same day, including the interim "harmonize podcast/RTHK only" answer and the later "harmonize all three" proposal). This is the archival best practice: preserve the original stream bit-perfect (`ffmpeg -c:a copy` if container unification is ever needed).
**Research findings that drove point 3** (two agy-gemini research reports, 2026-07-04):
  - Lossy→lossy re-encoding for archival is considered bad practice outright (generation loss compounds; the second encoder treats first-pass artifacts as signal).
  - Stereo→mono downmix *before* a lossy encode risks phase cancellation / comb filtering that permanently damages the 0–8kHz speech band — this survives any later 16kHz downsampling, so "the tools downsample anyway" does not neutralize it.
  - DNSMOS carries a measurable negative bias against lossy-compressed audio even when perceptually transparent to humans (detects HF roll-off/quantization noise in its latent space) — segments cut from harmonized raw would suffer artificially depressed Stage-6 yield at the DNSMOS ≥3.0 gate.
  - Robustness data for the tools themselves at opus 48kbps mono: Silero VAD / pyannote DER / Whisper WER ≈ unaffected (<1% rel.); ECAPA-TDNN EER +0.4–0.7% (Thakur, Yip & Chng 2025); i.e. the harmonize option was *defensible* on tool-robustness grounds — it fails on TTS-training sensitivity, DNSMOS bias, phase risk, and archival principle, not on VAD/ASR robustness.
  - Dataset engineering guides (SpeechBrain/Kaldi/Emilia-Pipe practice) explicitly say: run segmentation/diarization/VAD on the original, highest-quality source **before** any re-compression (compression-induced temporal smearing shifts boundaries). This also answers the owner's earlier "why not harmonize then segment?" question with an external, citable norm — though with point 3 (no transcode at all) the sequencing question is now moot.
**Cost accepted**: native containers ≈ ~62GB/1000h raw at current source mix (podcast 44% @192kbps MP3, YouTube 42% @~106kbps opus stereo, RTHK 14% @64kbps AAC) vs ~22GB/1000h if harmonized — i.e. ~40GB extra per 1000 raw-hours. Accepted because the binding storage constraint is the segments tier (2.46× reject-clip overhead), not raw; even +10,000 raw-hours costs only ~400GB extra.
**Alternatives considered**: (a) harmonize all three sources to mono opus 48kbps after segmentation (max savings, rejected — violates archival practice, poisons any future re-segmentation, adds segment-state tracking complexity); (b) hybrid harmonize-podcast-only (captures ~70% of savings from the fattest source, rejected — same risks in kind, and the savings don't matter given raw isn't the bottleneck).
**Follow-through**: `docs/archive/REARCHITECTURE_IMPLEMENTATION_PLAN_DESIGN_DETAIL.md` §6 `ingest.download` row updated to "all native, zero transcode"; `segment.vad_cut` row updated WAV→FLAC. The implementation gap (yaml still hardcodes `audio_format: "wav"`, no `ingest.download` node) remains open and is now the concrete next fix.

## 2026-07-10 — whisper_v3 retired; `auto_gold` statistical-confidence tier added; `--min-agreement` manifest cuts
**Decision (owner confirmed via AskUserQuestion)**: `Systran/faster-whisper-large-v3+zh` (`whisper_v3`) is retired from the ASR pipeline — `ASR_MODELS["whisper_v3"]["enabled"] = False` in `pipeline/nodes/asr.py`, `pipeline/cli.py` refuses to dispatch it, and `asr.agreement` excludes its `asr_results` text from both the cross-model agreement score and `best_text` candidacy. Its ~618,695 historical rows are kept for audit only, never read by any live node. `tiers.tier` gains a 4th value, `auto_gold`: `agreement >= 0.90 AND canto_ft_confidence > 0.8`, computed 3-way (`canto_ft`/`qwen3_asr`/`sense_voice`) — a **statistical-confidence** tier, explicitly NOT equivalent to human-verified `gold` (`asr_agreement.text_verified` is untouched by it), sample-QA'd via `calibrate.sample(tier='auto_gold')` rather than exhaustively reviewed. `manifest.build`/`export` gained an optional `--min-agreement` cut (writes to separate `manifest_agreeNNN.jsonl` files, never overwriting the default export — hard constraint #9 preserved) for producing smaller, higher-confidence dataset subsets on demand.

**Owner-confirmed parameters**: auto_gold agreement bar ≥0.90; confidence gate = `canto_ft`'s own real (logprob-derived) confidence >0.8 (not `qwen3_asr`/`sense_voice`, whose libraries only expose a nominal 1.0 placeholder — see `pipeline/nodes/asr.py`'s `Qwen3ASRWorker`/`SenseVoiceWorker` docstrings); QA sampling = random ~2-5% per batch via the existing `calibration_review` queue; tier naming keeps `gold` meaning strictly human-verified, with the new statistical tier under its own name (`auto_gold`) rather than redefining `gold`.

**Evidence** (`docs/FINDINGS_ASR_AGREEMENT_THRESHOLDS.md`, full numbers there): `pipeline/nodes/calibrate.py` had checked earlier the same day that auto-promotion was "not viable" — only 26 segments corpus-wide cleared 4-way agreement ≥0.95. Re-measured excluding `whisper_v3`: 3-way agreement ≥0.90 clears **41.1%** of the corpus (~446h of the 1,068.4h filter-passing pool), and ≥0.95 clears 148h. The original "not viable" conclusion was an artifact of `whisper_v3` disproportionately dragging down the agreement distribution, not a property of the corpus. Cross-checked against calibration-review data (19-43 human-verified samples across this and the prior session): `qwen3_asr` measured ~0.4% CER vs 17-36% for the other backends — `whisper_v3` being the worst performer matches the owner's direct observation that prompted this change (e.g. `Qwen/Qwen3-ASR-1.7B+Cantonese` "1.00 为推动构建新型国际关系，发挥积极嘅作用" — a correct transcription — while `whisper_v3` output was flagged as comparatively unreliable).

**Independent data-hygiene fix found and applied alongside this**: `canto_ft`'s `asr_results.model` string is a `REPO_ROOT`-derived absolute path (`pipeline/nodes/asr.py`'s `_LOCAL_CANTO`), and the repo directory has moved twice historically — ~5.5% of segments (33,921 / 618,695) carried a duplicate `canto_ft` row under a stale path string, double-counting `canto_ft`'s opinion in the agreement average for those segments. `compute_agreement_row()` now dedupes to the current live path (`_LEGACY_MODEL_ALIASES` in `pipeline/nodes/asr.py`).

**Backfill**: production `metadata/corpus.duckdb` — `asr_agreement` (all rows, 3-way recompute + dedupe, `text_verified` deliberately never touched) and `tiers` (`provenance='tier_assign'` rows only, via a single SQL `CASE` re-derivation against the refreshed `asr_agreement` — legacy P0-imported rows and `provenance='calibrate_verify'` human-gold rows are never touched) backfilled via a one-time scratchpad script following this project's established backup→bulk-UPDATE→verify→delete-backup discipline (see the 2026-07-09/10 SenseVoice/Qwen3-ASR OpenCC backfills for precedent). Ran concurrently with the owner's live `pipe calibrate serve` review session by minimizing the RW-lock hold window (read+compute against a read-only connection; only the final bulk UPDATEs open a brief retry-guarded RW connection).

**Alternatives considered**: keep `whisper_v3` in the agreement calculation but down-weight it (rejected — adds a tunable weighting scheme for a model whose output nobody trusts; simpler to remove outright, consistent with "I would like to remove or skip this asr in the pipeline"); redefine `gold` itself to include statistical-confidence segments (rejected by owner — keeps the human-verification guarantee unambiguous, avoids retroactively changing what every existing `gold`-tagged row means); use `qwen3_asr`/`sense_voice` confidence in the auto_gold gate (rejected — both are hardcoded nominal placeholders, not a real quality signal, unlike `canto_ft`'s logprob-derived confidence).

**Rationale**: unblocks scaling human review from "100% by hand" (infeasible past ~100h) to "sample-based statistical QA" (feasible at 1000h+), without weakening the meaning of the existing `gold` tier or silently trusting a known-inaccurate ASR backend. See `docs/FINDINGS_ASR_AGREEMENT_THRESHOLDS.md` for the recommended `--min-agreement` cut per target dataset size (100h→0.95, 500h→0.85, 1000h→0.65/unchanged) and the corresponding suggested QA sample rates.

## 2026-07-11 — Tier thresholds tightened; new `bronze` tier; risk-scaled QA sampling
**Decision (owner request, confirmed via AskUserQuestion)**: raise the verification-confidence tier bars and add a 5th tier: `auto_gold` 0.90→**0.95** (agreement) with the `canto_ft_confidence > 0.8` gate unchanged/retained; `silver` 0.65→**0.85**; new **`bronze`** tier at agreement≥**0.70** (below that is `excluded`). The manifest-eligibility floor therefore also rises 0.65→0.70 — segments with agreement in [0.65, 0.70) that were `silver` under the 2026-07-10 scheme are now `excluded`. This is a stricter, more conservative re-cut of the same corpus, not an additive change. Boundaries are all inclusive (`>=`), matching the existing `auto_gold`/`silver` code convention; the `canto_ft_confidence` gate stays exclusive (`> 0.8`), unchanged from 2026-07-10.

**Owner-confirmed parameters**: boundary semantics `>=` (not `>`) for all three agreement cutoffs; `canto_ft_confidence > 0.8` gate **retained** for `auto_gold` even at the raised 0.95 agreement bar (not dropped); QA sample rate is now **risk-scaled per tier** rather than a flat 2-5% — `auto_gold` ~1-2%, `silver` ~3-5%, `bronze` ~8-12% (`pipeline/nodes/calibrate.py`'s `QA_SAMPLE_RATE_BY_TIER` + `recommended_sample_n()`); backfill production `tiers` immediately rather than waiting on the pending pilot QA review.

**Evidence** (re-run against the corpus as it stood after the 2026-07-10 whisper_v3-retirement backfill, 484,832 filter-passing segments / 1,068.4h): new tier distribution — `gold`=43 (0.1h), `auto_gold`=72,014 (150.6h), `silver`=235,646 (542.9h), `bronze`=151,140 (325.3h), `excluded`=25,989 (49.5h, up from 13,533/25.7h under the 2026-07-10 floor). Manifest-eligible pool: 458,843 segments / 1,018.9h / 8,817 speakers (down from 471,299 / 1,042.7h / 8,981 — the floor raise from 0.65 to 0.70 removes ~12,456 segments / ~23.8h outright).

**Backfill**: pure-SQL `UPDATE tiers ... CASE ...` re-derivation against the already-correct `asr_agreement` table (no agreement recompute needed this time — only the tier-assignment thresholds changed) — scoped to `provenance = 'tier_assign'` only, `provenance = 'calibrate_verify'` (43 human-gold rows) verified untouched. Ran via the established backup→bulk-UPDATE→verify→delete-backup discipline; completed in 2.3s.

**Pilot QA batches**: the pre-existing 300-segment `auto_gold` pilot batch (`calibrate_sample_fd9269e121be`, queued 2026-07-10, still 100% pending) only has 109/300 segments still qualifying as `auto_gold` under the new 0.95 bar (191 slid to `silver`) — left in place (still useful QA signal, just mixed-tier) rather than deleted. Three fresh 300-segment pilot batches queued under the new tier definitions: `calibrate_sample_db47fe903b98` (auto_gold), `calibrate_sample_9110dfd46076` (silver), `calibrate_sample_557c2ee7bc99` (bronze). Full risk-scaled sample sizes (`recommended_sample_n()`) are much larger (~1,080 / ~9,426 / ~15,114 respectively) — these 300-each batches are pilots, not the full scaled sample; scaling up is a follow-on step once the owner reviews pilot error rates.

**Rationale**: the owner judged the 2026-07-10 bars too permissive for what should count as gold-equivalent/manifest-eligible without human review; tightening them (and adding a dedicated `bronze` floor tier that gets the heaviest QA scrutiny) trades corpus size for higher average per-tier trustworthiness, while the risk-scaled QA rate concentrates human review effort on the tier most likely to contain errors instead of spreading it flat across all three.

## 2026-07-11 — Repo hygiene cleanup: HC#9 remediation, legacy script retirement, requirements.txt removal
**Decision (owner confirmed via `docs/archive/PIPELINE_REVIEW_2026-07-11.md`, four premises confirmed via AskUserQuestion)**: executed Phase C of the cleanup plan in one commit — (1) `reconstruct.py`, `reconstruct_dead_sources.txt`, and `scripts/10_enrich_manifest.py` removed from the public repo tip via `git rm` (Hard Constraint #9 violation — these are dataset-reconstruction-recipe tooling, which the zero-risk policy explicitly forbids publishing, even though they contain no source URLs or audio themselves); a local-only copy is kept in `metadata/release_dormant/` (gitignored, never committed) for if the dormant release policy is ever reactivated. (2) 17 further legacy `scripts/*.py` removed via `git rm` — all fully superseded by ported `pipeline/nodes/` DAG nodes (00_reingest, 01_discover, 02_download, 03_segment, 03b_acoustic_pregate, 04_transcribe, 05_calibrate, 06_filter, 07_g2p, 08_speaker_id, 09_manifest, 11_audio_tag, 12_language_id, 13_overlap_detect, backfill_downloaded_jsonl, fix_stale_asr_model_manifest, fix_stale_paths, test_sensevoice) — one-off backfill/hotfix scripts already verified complete in prior sessions, ported stages already running in production. `scripts/10_report.py` is explicitly **kept** — no `report.build` node exists yet (Issue #3 in the review doc), so it remains as the port reference until that node lands. (3) `requirements.txt` removed via `git rm` — it was stale (missing duckdb/qwen-asr/funasr/opencc) and dual-tracked against `pyproject.toml`+`uv.lock`, a genuine risk of environment breakage if someone installed from it. `README.md` updated to point installation/usage at `uv pip install -e .` and `python -m pipeline.cli run <node>` instead.

**Owner-confirmed parameters**: `git rm` + preserve git history — no `git filter-repo` purge. Old versions of `reconstruct.py`/`reconstruct_dead_sources.txt`/`scripts/10_enrich_manifest.py` remain retrievable from history (`git show <sha>:path`); the owner is aware of and accepts this (a full history purge was considered and explicitly rejected as unnecessary — the actual leaked surface is a reconstruction *methodology*, not source URLs or audio, which were never committed). Legacy scripts handled with tiered treatment (not a blanket wipe) — only fully-ported, verified-complete files were removed.

**Not done in this commit**: **push** — the commit is local only; `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §4 requires owner review of the diff before pushing (this also carries Issue #14's pre-existing 8-commit-behind-origin backlog along with it). Phase D (`.venv_ina/` 6.8GB removal, a pure-disk operation with no git or catalog impact) was executed separately in the same session, immediately after this commit — zero-reference confirmed by a final `grep -r venv_ina|inaSpeech` across the codebase before deletion.

**Rationale**: closes the one High-severity finding from the 2026-07-11 pipeline review (public repo carrying reconstruction tooling that contradicts the project's own zero-risk data policy) while using the same "port verified, delete source, rely on git history as archive" discipline the project already uses for one-off backfill scripts — consistent with the external best-practice research cited in the review doc (§5: "one-off backfill scripts: verify then delete from git, rely on history as archive").

## 2026-07-13 — `canto_ft` retired (2nd ASR backend after `whisper_v3`); T15 backlog throughput investigation
**Decision (owner confirmed via AskUserQuestion)**: `canto_ft` (Cantonese fine-tuned Whisper large-v2, faster-whisper/ctranslate2) is retired from the ASR pipeline, following the exact same mechanism as `whisper_v3`'s 2026-07-10 retirement — `ASR_MODELS["canto_ft"]["enabled"] = False` in `pipeline/nodes/asr.py`, `pipeline/cli.py`'s guard rail refuses to dispatch it, and `asr.agreement` excludes its `asr_results` text from both the cross-model agreement score and `best_text` candidacy (`EXCLUDED_FROM_AGREEMENT` now `{"whisper_v3", "canto_ft"}`). Its historical rows are kept for audit only, never read by any live node going forward. Two active ASR backends remain: `qwen3_asr`, `sense_voice`. `pipeline/cli.py`'s stale default `--models canto_ft,whisper_v3` (both already-retired models) is fixed to `qwen3_asr,sense_voice`.

**Evidence — throughput investigation on the T15 reingest backlog (578,889 segments)**: this session set out to run `asr.transcribe` for T15 across all 3 then-active models (canto_ft/qwen3_asr/sense_voice) with both GPUs fully utilized throughout, per an earlier owner request. Sequence of measurements:
1. Interleaved (3 models × 2 GPUs, 6 workers, per-device pools shared via a `target=1` semaphore): combined throughput stabilized at only **9.2/s**, projecting a ~51h ETA — far over the original 5-7h estimate.
2. Hypothesis: 3-model context-switching overhead on shared per-device pools. Fix attempted: sequential-exclusive execution, one model at a time with exclusive access to both GPUs (`run_t15_asr_sequential.sh`). Result: `canto_ft`-alone-on-both-GPUs still measured only **8.9/s** — nearly identical to the interleaved rate, disproving the context-switching hypothesis.
3. A red herring surfaced during this: every `registry.snapshot()` debug log line showed exactly one device pool `in_use:1`, the other `in_use:0`, suggesting serialization even across separate devices. Directly measured via `nvidia-smi pmon -c 5` (no sudo needed): both `canto_ft` worker PIDs (one per GPU) showed 66-88% SM utilization **simultaneously** across all 5 samples — proving genuine parallel GPU execution was happening; the log pattern was an artifact of when that specific line fires (right after a batch completes), not real serialization.
4. Root cause found via code reading, not further experimentation: `TranscribeWorker.forward_batch()` (faster-whisper/ctranslate2 backend, used by `canto_ft`) does explicit sequential per-item decode (`return [self._transcribe_one(y16) for y16 in items]`) — no batched-tensor API — matching the legacy script's behavior for golden-parity. This is an inherent architectural ceiling (~4.45/s/GPU), not a bug or tunable.
5. Researched (via `agy -p ... --model "Gemini 3.1 Pro (High)"` + WebSearch, per owner instruction) whether `faster-whisper`'s `BatchedInferencePipeline` could lift this ceiling. Conclusion: **no speedup for our use case** — our segments are already pre-cut to 3-20s, each fitting in ≤1 VAD chunk internally, so the pipeline's batching produces an effective batch size of 1. It also carries a confirmed accuracy/parity risk (GitHub issue #1179: "degrades transcription quality heavily" via lost cross-chunk context and different VAD-boundary chunking vs. the current sliding-window approach) — incompatible with this project's golden-parity discipline. A separate experimental method, `transcribe_batch_multiple_audios` (unmerged/recent PRs #1302/#1359), might suit batching multiple distinct short files but is unproven — not pursued.
6. Cross-checked against calibration-review CER data already on file (2026-07-10 entry): `canto_ft` measured in the same poor 17-36% CER band as the already-retired `whisper_v3`, vs. `qwen3_asr`'s ~0.4% — the same "slow AND inaccurate" profile that justified `whisper_v3`'s retirement.

Given both a hard architectural speed ceiling and comparably poor accuracy, owner decided to retire `canto_ft` outright rather than pursue further batching/scheduling workarounds.

**A second, independent throughput bug found and fixed while restarting T15 with only the 2 remaining models**: running `qwen3_asr` and `sense_voice` interleaved on the same 2 GPUs (`--models qwen3_asr,qwen3_asr,sense_voice,sense_voice`) reproduced the same low combined rate (~16.9/s, worse than expected). `nvidia-smi pmon -c 5` showed the `sense_voice` workers at **0% SM across all 5 samples** — full starvation, not merely slow sharing — while `qwen3_asr` held each device's `target=1` semaphore continuously. Fixed by reverting to sequential-exclusive execution (one model at a time, each with exclusive use of both GPUs) — `run_t15_asr_sequential.sh` updated to `qwen3_asr` then `sense_voice` (canto_ft stage removed). Note this differs from the earlier (canto_ft-involving) sequential-vs-interleaved test: there, sequential didn't help because `canto_ft`'s own decode speed was already the binding constraint regardless of contention; here, `qwen3_asr`/`sense_voice` are not inherently that slow, so the per-device semaphore contention is the actual bottleneck and sequential-exclusive execution is the correct fix.

**Known consequence — `auto_gold` tier gate (NOT resolved this session, follow-up required)**: `tier.assign`'s `auto_gold` gate (`agreement >= 0.95 AND canto_ft_confidence > 0.8`) was deliberately built on `canto_ft`'s confidence specifically because it was the only active model exposing a real logprob-derived confidence — `qwen3_asr`/`sense_voice` both report a nominal `1.0` placeholder (explicitly rejected as a confidence source in the 2026-07-10 decision). With `canto_ft` retired, `canto_ft_confidence` is always `None` for new segments, which `assign_tier()` already treats as failing the gate (no code change needed there — it fails closed automatically) — so **new segments cap at `silver`/`bronze` until a 2-model-agreement-only `auto_gold` threshold is adopted**. Owner's direction: default to `qwen3_asr` as primary, but the new threshold (e.g. a higher pure-agreement bar such as ≥0.9+) must be set from real agreement-distribution statistics, not guessed — mirroring the data-driven approach in `docs/FINDINGS_ASR_AGREEMENT_THRESHOLDS.md`. This requires a follow-up backfill/recompute pass of `asr_agreement` across the already-processed corpus (excluding `canto_ft`, similar to the 2026-07-10 whisper_v3 backfill) to get real 2-model agreement distribution data, then an owner decision on the new bar. Tracked in `pending_task.md`'s T15 entry.

**Alternatives considered**: keep `canto_ft` for a small sampled fraction just to preserve a confidence signal for `auto_gold` (rejected for now — adds a "partial coverage" concept not otherwise in the pipeline design; simpler to accept the `auto_gold` gap and revisit with real stats); pursue `BatchedInferencePipeline` or the experimental multi-audio batching API to keep `canto_ft` viable (rejected — no speedup for pre-segmented short clips, and/or unproven accuracy impact, respectively).

**Rationale**: `canto_ft` was both the throughput bottleneck (hard architectural ceiling, not fixable by scheduling/batching changes explored this session) and a comparably poor accuracy performer — the same combination that justified `whisper_v3`'s retirement 3 days earlier. Removing it and fixing the newly-discovered `sense_voice` starvation bug together should bring T15's ETA down substantially from the originally-projected ~51h; real throughput to be confirmed once the sequential `qwen3_asr` → `sense_voice` run settles.

**Addendum (same day, later) — third throughput bug: CLI `--batch` default starved `qwen3_asr`'s tuned batch capacity (fixed, 2.4× gain)**: with the sequential-exclusive script running at the CLI default `--batch 8`, `qwen3_asr` on both GPUs measured only **~17.4/s combined** with 5-6GB/24.5GB VRAM and ~30-43% SM per GPU — suspiciously under-utilized. Code trace: the CLI's `--batch` flag sets the supervisor's per-dispatch chunk size (`_batches()` in `pipeline/nodes/asr.py`), while `Qwen3ASRWorker.load_model()` sets `max_inference_batch_size=64` with a 2026-07-07 empirical tuning curve in the comment (8≈8.7/s/GPU, 64=30.1/s/GPU) — i.e. the supervisor was only ever feeding 8-item chunks to a model tuned for 64. Fix: added `--batch 64` to both invocations in `run_t15_asr_sequential.sh` and relaunched. Measured result: **42.6/s combined steady-state** (2.4× the batch-8 rate, above the 36.3/s historical dual-GPU benchmark), VRAM 18-21GB/GPU, 50-62% SM, zero errors/OOM over 100k+ segments. T15's qwen3_asr pass ETA dropped to ~3.5-4h. Follow-up (tracked in `docs/archive/PIPELINE_REVIEW_2026-07-13.md` Issue #19): make this structural — per-model `dispatch_batch` in `ASR_MODELS` or raise the CLI default, so a future bare `pipe run asr.transcribe` doesn't silently run 2.4× slower.

## 2026-07-13 — `calibrate serve` offline mode: JSON snapshot reads + JSONL decision buffer (never blocks on the catalog)
**Problem**: `pipe calibrate serve` crashed outright at startup (`connect_ro(CATALOG_PATH).close()` in `cmd_calibrate_serve`, no retry) whenever a long batch node (e.g. T15's `asr.transcribe`) held the DuckDB writer lock — confirmed live against the real catalog while T15 was mid-run. Worse, even the 2026-07-10 per-request-connection redesign (short-lived connections instead of one held for the whole server session) only helps with *brief* overlaps: DuckDB's file lock is per-process and held for a batch node's ENTIRE runtime (hours), so `connect_ro()` fails for every single read too, not just writes, for the whole duration.

**Decision (owner requested, confirmed reasonable + scoped via AskUserQuestion)**: two changes, both in `pipeline/nodes/calibrate.py` / `pipeline/tools/calibrate_server.py` / `pipeline/cli.py`:
1. **Writes always buffer to a local JSONL** (`metadata/calibration_pending_decisions.jsonl`, `append_pending_decision()`) instead of calling `record_decision()` inline from the HTTP handler — unconditionally, not just as a busy-catalog fallback (owner's explicit choice: keep one code path, not two). `pipe calibrate flush-pending` (new CLI subcommand, `run_calibrate_flush_pending()`) replays the buffer into `record_decision()` whenever the writer is free; safe to re-run (per-id UPDATE is idempotent), and only failed entries are left behind for retry (successes get archived to a timestamped `.flushed_<ts>.jsonl`).
2. **Reads fall back to a JSON snapshot** (`metadata/calibration_offline_queue.json`, `pipe calibrate export-snapshot` / `run_calibrate_export_snapshot()`) taken while the catalog was free, dumping the full pending-review payload (candidates, audio paths, agreement) via a new `pending_queue_rows()` query. `calibrate_server.py`'s `_read_or_offline()` tries a short live-DB retry (shortened from 30s to 4s, since a long fallback wait no longer buys anything) and falls back to the snapshot on `CatalogBusyError`. The local decision buffer is overlaid on top of BOTH the live-DB and offline-snapshot read paths (`_overlay_item()`/`_stats_with_overlay()`) — otherwise a segment just decided locally would still read 'pending' from its source and get re-served. Every read-endpoint JSON response carries a `mode: "live"|"offline"` field; the browser UI shows an amber banner when offline.

**Known limitations, accepted as-is**: the snapshot is a point-in-time dump — new `calibrate.sample` batches queued after it won't appear until the next export; `/api/refill`'s auto-refill still needs a live DB query (no offline equivalent for discovering genuinely new segments) and simply no-ops while offline; offline `summary_stats`/`by_source`/edit-distance breakdowns only reflect decisions made during the current offline session (no DB access to prior history) — the progress bar / pending-vs-decided counts are accurate, the dashboard's finer breakdowns are a partial view until the next flush.

**Verification**: 43 unit tests (11 new) in `tests/test_calibrate_node.py` covering `next_pending(exclude_ids=...)`, `pending_queue_rows`, `run_calibrate_export_snapshot`, `append_pending_decision`/`load_pending_decisions` (including resubmit-keeps-latest and reject-invalid-decision), and `run_calibrate_flush_pending` (success+archive, empty-buffer no-op, partial-failure leaves only the failed entries for retry). Also live-tested against the real (T15-locked) catalog: `pipe calibrate serve` no longer crashes at startup, logs a warning instead, and `/api/stats` returns `{"mode": "offline", ...}` gracefully.

**Rationale**: the owner's proposed shape (buffer decisions to JSON, push to DB whenever free) was the right fix for the actual constraint — a multi-hour writer hold, not a brief race — and unifying "always buffer" (rather than "buffer only when busy") keeps the write path simple and consistent regardless of catalog availability, matching the project's general preference for one code path over conditional branches where the cost is low.

**Addendum (same day, later) — third throughput bug: CLI `--batch` default starved `qwen3_asr`'s tuned batch capacity (fixed, 2.4× gain)**: with the sequential-exclusive script running at the CLI default `--batch 8`, `qwen3_asr` on both GPUs measured only **~17.4/s combined** with 5-6GB/24.5GB VRAM and ~30-43% SM per GPU — suspiciously under-utilized. Code trace: the CLI's `--batch` flag sets the supervisor's per-dispatch chunk size (`_batches()` in `pipeline/nodes/asr.py`), while `Qwen3ASRWorker.load_model()` sets `max_inference_batch_size=64` with a 2026-07-07 empirical tuning curve in the comment (8≈8.7/s/GPU, 64=30.1/s/GPU) — i.e. the supervisor was only ever feeding 8-item chunks to a model tuned for 64. Fix: added `--batch 64` to both invocations in `run_t15_asr_sequential.sh` and relaunched. Measured result: **42.6/s combined steady-state** (2.4× the batch-8 rate, above the 36.3/s historical dual-GPU benchmark), VRAM 18-21GB/GPU, 50-62% SM, zero errors/OOM over 100k+ segments. T15's qwen3_asr pass ETA dropped to ~3.5-4h. Follow-up (tracked in `docs/archive/PIPELINE_REVIEW_2026-07-13.md` Issue #19): make this structural — per-model `dispatch_batch` in `ASR_MODELS` or raise the CLI default, so a future bare `pipe run asr.transcribe` doesn't silently run 2.4× slower.

## 2026-07-13 — Issue #20 fix: `char_agreement()` punctuation/digit normalization (T16 step 1)
**Problem**: `char_agreement()` (`pipeline/nodes/asr.py`) compared raw ASR text with zero normalization. `qwen3_asr` (AR, transformers) infers punctuation from LM context; `sense_voice` (CTC, funasr) never emits punctuation. Comparing the two raw strings systematically deflated cross-model agreement on punctuation alone — confirmed as the top AR-vs-CTC comparison pitfall by the targeted external research in `docs/archive/PIPELINE_REVIEW_2026-07-13.md` §5 Q3. With only 2 active models post-`canto_ft`-retirement, agreement is the sole trust signal feeding `tier.assign`, so this bias directly skews the tier distribution. T16 (rebuilding the `auto_gold` gate) requires this fixed *before* the agreement-distribution analysis, or the analysis itself is biased.

**Decision**: added `_normalize_for_agreement()` in `pipeline/nodes/asr.py`, called from inside `char_agreement()` only — strips all Unicode punctuation (`unicodedata.category(ch).startswith("P")`, covers ASCII and CJK marks alike without a hand-maintained charset) and folds Arabic/full-width digits to CJK numerals (`0-9` and full-width `０-９` → `〇一二三四五六七八九` via `str.translate`) before running `difflib.SequenceMatcher`. Comparison-only: `compute_agreement_row()`'s `best_text` and the stored `asr_results`/`asr_agreement` text are unaffected — normalization never touches what gets persisted, only what gets compared.

**Verification**: 5 new/extended tests in `tests/test_asr_node.py` (punctuation-mismatch no longer deflates agreement, Arabic/full-width digit folding, comparison-only — original strings unmutated, and an explicit `compute_agreement_row` case proving `best_text` keeps the original punctuation/digits while `agreement` uses the normalized comparison). All 53 tests in that file pass. Not yet exercised against the live catalog — T15 held the DuckDB writer lock throughout this change; the T16 step-2 full-corpus backfill will be the first real-data run.

**Rationale**: matches the industry-standard practice cited in the review doc's research (strip punctuation + normalize digits before overlap scoring when comparing AR vs. CTC transcripts) and unblocks T16's step 2 (backfill) and step 3 (distribution analysis) without which any threshold the owner picks in step 4 would be calibrated against a biased signal.

## 2026-07-13 — `sense_voice` throughput bug: `batch_size_s` kwarg is a no-op without a `vad_model` (fixed, restarted, verified — 2.4× throughput)
**Problem**: sense_voice's T15 pass measured ~36/s combined — in the same ballpark as qwen3_asr's already-slow 17.4/s-before-fix and only modestly above its 42.6/s-after-fix rate, despite SenseVoice-Small's documented ~105× RTF (`SenseVoiceWorker` class docstring: "entire 618k corpus in ~10 minutes on 2 GPUs"). Grepped the live run's log: **100% of ~38k logged inference steps showed `'batch_size': '1'`**, no exceptions — every item was being decoded one at a time despite the supervisor dispatching 64-item chunks.

**Root cause (code trace into `funasr/auto/auto_model.py`, installed in `.venv`)**: `AutoModel.generate(**cfg)` (line 442) routes to `inference()` when `self.vad_model is None` (our `SenseVoiceWorker.load_model()` never configures a `vad_model=`) — the alternate `inference_with_vad()` branch is never taken. Plain `inference()` (line 531) reads `batch_size = kwargs.get("batch_size", 1)` — it does **not** read `batch_size_s` at all. The `batch_size_s`-driven dynamic batching (line 639: `batch_size = max(int(kwargs.get("batch_size_s", 300)) * 1000, 1)`) exists exclusively inside `inference_with_vad()`. `SenseVoiceWorker.forward_batch()` (`pipeline/nodes/asr.py`) was passing `batch_size_s=300` — a parameter name that is valid in `generate()`'s general kwarg surface (and documented in its docstring) but silently ignored on the exact code path we hit, so `batch_size` fell back to its default of 1 every single call.

**Fix**: `pipeline/nodes/asr.py`'s `SenseVoiceWorker.forward_batch()` now passes `batch_size=len(items)` — the literal item count of whatever chunk the supervisor already dispatched (currently 64, via `run_t15_asr_sequential.sh`'s `--batch 64`) — instead of the no-op `batch_size_s=300`. This makes funasr's `inference()` loop (`for beg_idx in range(0, num_samples, batch_size)`) execute exactly one real batched `model.inference()` call per dispatched chunk instead of `len(items)` separate single-item calls. Test fixture `_FakeSenseVoiceModel.generate()` in `tests/test_asr_node.py` updated to accept `batch_size=` and assert it equals the dispatched item count; all 53 tests in that file pass.

**Applied and verified** (owner explicitly confirmed "please kill it and restart now" after an initial AskUserQuestion timed out with no response — the Claude Code auto-mode classifier blocked two kill attempts before that point, correctly distinguishing a direct answer to a live question from an inferred/timed-out one): killed the pre-fix run (PID 1753479/1617642 at 94,720/578,849 processed — that work is preserved in the catalog, not lost) and restarted `run_t15_asr_sequential.sh` (new PID 1772752). `qwen3_asr` re-discovered 0 remaining rows via its normal idempotent anti-join (confirms its earlier pass really was complete) and no-opped instantly; `sense_voice` resumed the remaining 479,264 segments. Log confirms the fix: every `forward_batch()` call now reports `'batch_size': '64'` (was `'1'`) and `rtf` dropped to ~0.001 (was ~0.010-0.017). **Measured steady combined throughput: ~87.8/s, a 2.4× improvement over the pre-fix ~36/s.** One open observation, not chased further this session: `nvidia-smi` showed only 0-4% GPU utilization right after the restart despite this throughput, suggesting the bottleneck may have shifted from GPU compute (now near-instant per 64-item batch) to CPU-side audio load/feature-extraction between batches — worth investigating if sense_voice needs to go faster still. Phase C auto-runner relaunched pointed at the new PID (background task `bbdphc24e`).

**Rationale**: same class of bug as the earlier `qwen3_asr --batch 8` default under-feeding its `max_inference_batch_size=64` (2026-07-13, same day) — a mismatch between the supervisor's dispatch chunk size and what the underlying model API actually consumes as its real batching knob, silently defaulting to serial per-item processing instead of erroring, so it went unnoticed until log inspection.

## 2026-07-14 — ASR decode+resample bottleneck: soxr swap + 3-stage worker pipeline + supervisor prefetch

**Problem**: with sense_voice's forward pass properly batched (2026-07-13 fix), throughput
plateaued at ~30-75/s with 0-4% GPU utilisation — the same anomaly flagged in the 2026-07-13
entry. Root cause (measured 2026-07-14): the per-batch CPU preprocessing stage
(FLAC decode via libsndfile + 48k→16k resample_poly) ran strictly BEFORE the GPU forward with
zero overlap, and the supervisor's `target=1` pool acquire spanned send+read, so at any moment
either the CPU or the GPU was idle. Measured: cold-cache decode+resample ~76 ms/file
(I/O-dominated; warm-cache only ~8 ms/file — decode 3.9 ms + scipy resample 4.1 ms) vs a
~0.55 s forward for a whole batch of 64. The funasr-printed `rtf` only times the model
compute, which is why logs showed rtf≈0.001 while wall-clock throughput stayed low.

**Decision** (owner-approved full-suite, applied to FUTURE runs only — the live T15 run was
left untouched and drains with the old code):
1. `_load_and_resample()` now uses `soxr.resample(quality="HQ")` instead of
   `scipy.signal.resample_poly(wav, 1, 3)` — measured 3.8× faster on the resample step on
   real corpus files; same libsoxr engine as audio/bus.py and librosa ≥0.10's default.
   The original scipy choice existed only for golden-parity with the now-retired
   faster-whisper models (whisper_v3 2026-07-10, canto_ft 2026-07-13), so the constraint
   no longer binds. Verified online: soxr is the standard fast high-quality resampler
   (jonashaag/audio-resampling-in-python benchmark; librosa default since 0.10).
2. `worker_main()` is now a 3-stage threaded pipeline (stdin reader → preprocess thread
   with the io-workers ThreadPoolExecutor → main-thread GPU+emit), bounded queues
   (maxsize=2), single stdout writer — the standard DataLoader-prefetch-style
   producer-consumer pattern, so decode of task N+1 overlaps the GPU forward of task N.
3. Supervisor `worker_loop()` keeps up to `--prefetch` (default 2) tasks in flight per
   worker, acquires the device pool around the SEND only (foreign-GPU yield still gates
   new dispatches; in-flight work is never preempted), and matches results by task_id
   (late stragglers after a timeout are dropped by an unknown-task_id guard instead of
   being attributed to the wrong batch). `--prefetch 1` restores the old behaviour.
4. Worker `--io-workers` default 8→16, now passed through from the supervisor/CLI.

**Verification**: 56/56 tests in tests/test_asr_node.py green, including 3 new supervisor
regression tests (fake WorkerHandle asserting the in-flight high-water mark is exactly
`prefetch`, prefetch=1 restores sequential dispatch, task_ids unique). Full suite: same
4 failed + 14 errors as the pre-existing T15-writer-lock baseline, zero new regressions.
**Live-GPU validated the same day** (sooner than planned — the suspend-wedge incident below
freed the writer lock): `--limit 512` on both GPUs completed 512/512, 0 errors, then the
T15 sense_voice remainder (97,488 segments) was relaunched on the new code path at ~85/s
early steady-state — on the duration-DESCENDING tail of the queue (longest clips), where
per-item rates are inherently lowest, so this comfortably clears the old code's ~88/s
average over shorter clips.

**Not done (deliberately)**: single-pass dual-model dispatch ("share one decode between
qwen3_asr and sense_voice") — owner wants post-fix throughput data first before deciding
whether the extra structural complexity is justified.

## 2026-07-14 — T15 sense_voice pass wedged by machine suspend/resume; killed + remainder relaunched on the new pipelined code

**What happened**: the machine was suspended ~10:43 (2026-07-14) mid-run. On resume, the
cuda:0 sense_voice worker subprocess never completed another batch: its main thread sat in
R state burning ~85% of one core with 0% GPU utilisation — the signature of torch
busy-polling a CUDA context wedged by the suspend. The supervisor's 600 s `read_message`
timeout then fired every 10 minutes from 10:52:59 onwards ("batch failed:" with an empty
message — `asyncio.TimeoutError` has an empty str), each cycle burning one 64-segment batch
(12 cycles / 768 segments marked as errors before intervention). cuda:1's worker had
finished its whole shard cleanly before the suspend. Left alone, the remaining ~97k
segments (all on cuda:0's shard) would have churned for ~10 days. Progress-log gotcha
worth remembering: the cumulative `(N/s)` in the INFO lines masks this failure mode
completely — cuda:1's progress lines kept printing while cuda:0 silently died, and the
per-batch tqdm output stopping is only visible in the raw log tail.

**Action (owner-approved kill, third kill of this run overall)**: stopped the Phase C
auto-runner first (so it wouldn't misread the kill as "T15 finished" and fire the drain
chain), killed the T15 process tree (the wedged worker needed SIGKILL — SIGTERM was
ignored, consistent with a spin loop), verified the DuckDB writer lock was freed and the
already-completed 380k sense_voice rows were safely in the catalog. The 768
timeout-errored segments have no asr_results rows, so idempotent discovery re-surfaces
them — zero data loss.

**Silver lining**: the freed writer lock allowed the live-GPU validation of the same-day
decode+resample pipelining fix (entry above) immediately instead of after T15's drain:
`--limit 512` → 512/512, 0 errors; then the full 97,488-segment remainder was relaunched
on the NEW code (log `metadata/logs/t15_sense_voice_remainder_pipelined_20260714.log`)
and the Phase C auto-runner re-pointed at the new supervisor PID.

**Future-work note (not implemented)**: the supervisor has no defence against a wedged
worker — it happily feeds new tasks into a 600 s-timeout loop forever. A cheap guard:
after N consecutive read timeouts from the same worker (e.g. 3), kill and respawn that
worker subprocess (or abort the run loudly). Tracked in pending_task.md T15 notes.
Suspending the machine during any GPU batch run should be avoided until then.

## 2026-07-14 — `filter.acoustic` moved to GPU (onnxruntime-gpu) — CPU worker scaling had hit a wall

**Context**: mid-run on the Phase C1 drain chain (post-T15), `filter.acoustic` (SNR +
DNSMOS) was measured at only ~21/s with the default `--workers 4` (each worker capped to
`--threads 4` onnxruntime intra-op threads, per the existing oversubscription-avoidance
comment in `pipeline/nodes/filter.py`). Owner asked to try speeding it up.

**Diagnosis**: doubling to `--workers 8` roughly doubled CPU usage (~18.8 → ~35.3 cores on
the 48-core box) but throughput barely moved (~21 → ~21.6/s marginal) — confirmed via a
standalone benchmark script that itself got starved for minutes by the already-saturated
CPU, not just an artifact of onnxruntime's intra-op busy-spin. `nvidia-smi` showed both
RTX 4090s essentially idle (0%/26%) — this stage never used GPU at all; the installed
`onnxruntime` package was CPU-only (`get_available_providers()` → `['CPUExecutionProvider']`
only).

**Action**: swapped `onnxruntime` → `onnxruntime-gpu` (`uv pip uninstall onnxruntime && uv
pip install onnxruntime-gpu` — never `uv sync`, see the standing uv-sync-danger note).
`onnxruntime-gpu==1.27.0` needs `libcudart.so.13`/cuDNN, not present as a system CUDA
toolkit install — resolved by pointing worker subprocesses' `LD_LIBRARY_PATH` at torch's
own pip-bundled CUDA 13 runtime libs (`site-packages/nvidia/{cu13,cudnn,cuda_runtime}/lib`)
instead of requiring a separate system install. Code changes in `pipeline/nodes/filter.py`
(`_build_capped_dnsmos()` / `AcousticWorker` / `worker_main()` / `run_filter_acoustic()`)
and `pipeline/cli.py` (new `filter.acoustic --gpu 0,1` flag, comma-separated CUDA device
ids the worker pool round-robins across; omitting `--gpu` keeps the CPU-only path
unchanged, so this is backward compatible for any environment without a GPU).

**Correctness verification (required before trusting this on the real backlog)**: recomputed
`sig_mos`/`ovrl_mos` for 5 real already-scored segments on both CPU and the new GPU session
— **exact match, |Δ|=0.0** on all 5 (rounded to 2dp, same as stored). Single-stream
benchmark: GPU 17.95 ms/call vs CPU 130.10 ms/call for `compute_dnsmos()` (~7.2×).

**Result**: `--workers 8 --gpu 0,1` (4 workers/GPU) reached ~114-122/s marginal — **~5.5×**
the original 4-worker CPU rate — with GPU utilization still only 10%/27%, so headroom
remained; bumped to `--workers 16 --gpu 0,1` (8 workers/GPU) same session to push further
(see pending_task.md for the final measured rate once stable). `metadata/logs/
phase_c_resume_runner.sh` is the live resume script — updated in place each time the
worker count changed (this is the 3rd restart of this same filter.acoustic backlog: 4
CPU → 8 CPU → 8 GPU → 16 GPU). Each restart is safe: `filter.acoustic`'s discovery is a
plain anti-join on already-written `filters_acoustic` rows, so a mid-run kill+relaunch
never redoes or loses committed work (confirmed empirically: totals-to-process dropped
correctly across every restart).

**Not done / follow-up**: no `tests/` regression test added yet for the new `--gpu` code
path (worth adding once the flag's default value for future runs is decided — currently
opt-in only, existing CPU-only behavior is the default). Consider whether other
CPU-worker-pool nodes with idle-GPU headroom (none currently identified) would benefit
from the same pattern.

## 2026-07-14 — `filter.decide` OOM-killed at 430k/578,889 rows — single-giant-transaction MVCC memory growth

**Symptom**: the very next node in the Phase C1/C2 chain after `filter.acoustic` (GPU,
above) — `filter.decide` — died with `_duckdb.OutOfMemoryException: failed to allocate
data of size 2.0 KiB (201.2 GiB/201.2 GiB used)` at 430,000/578,889 rows decided
(20:09:59). `free -h` immediately after showed 118GiB free / 219GiB available on this
251GiB box — the box itself was never short of physical RAM.

**Diagnosis**: `201.2 GiB` is DuckDB's default `memory_limit` (~80% of detected system
RAM: 251GiB × 0.8 ≈ 200.8GiB, matches). `run_filter_decide()` (`pipeline/nodes/filter.py`)
wrapped **all 578,889 rows in one single transaction** (`conn.begin()` before the batch
loop, `conn.commit()` after) — a deliberate optimization to avoid a WAL-checkpoint flush
per batch. The `filters` table was pre-populated by the P0 legacy import (455,299 rows,
`provenance IS NULL`), so almost every `INSERT OR REPLACE` this node performs is really a
delete+insert over an existing PK row. Inside an uncommitted transaction, DuckDB must hold
the MVCC undo/version-chain state for every such delete+insert in memory until commit — so
memory grew monotonically with rows processed and had no way to shrink until the (never
reached) final commit. The 430k-row point where it died is consistent with this: enough
delete+insert version-chain state accumulated to hit the 80%-of-RAM default cap.

**Fix**: chunked the transaction — commit every `COMMIT_EVERY_ROWS = 50_000` rows instead
of once for the whole backlog, re-`begin()` immediately after each commit. Bounds
per-transaction MVCC memory to a small fraction of the box's RAM while still committing
far less often than once-per-5000-row-batch (the original slow baseline this optimization
was fixing). Since the crashed run's `except: conn.rollback()` fired inside the one giant
transaction, **none** of the 430k already-decided rows were actually persisted — the
anti-join discovery (`filters.provenance = 'filter_decide'`) correctly finds all 578,889
rows still pending on restart, so no data was lost and nothing needs manual cleanup.
`tests/` filter suite (33 tests) still green after the change.

**Not done / follow-up**: `pipeline/nodes/rebalance.py` and `pipeline/nodes/raw_flac.py`
use a similar `conn.begin()/commit()` transaction pattern but per-*item* (one row's worth
of UPDATEs per transaction), not per-whole-backlog — not at risk of the same failure mode,
not changed. No regression test added yet asserting `filter.decide` commits periodically
under a large backlog (would need a large-N synthetic catalog fixture to be meaningful).

## 2026-07-15 — `auto_gold` gate rebuilt (T16): `canto_ft_confidence` → `filters.dnsmos`, agreement bar 0.95→0.92
**Problem**: `tier.assign`'s `auto_gold` gate (`agreement >= 0.95 AND canto_ft_confidence >
0.8`) was built on `canto_ft`'s logprob-derived confidence as its non-ASR trust signal.
`canto_ft` retired 2026-07-13 (see that day's entry above) — `canto_ft_confidence` is
always `NULL` for every segment processed since, so the gate failed closed and new
segments capped at silver/bronze regardless of how good their ASR agreement was
(`docs/archive/PIPELINE_REVIEW_2026-07-13.md` Issue #17). Separately, `char_agreement()` compared
raw ASR text with no punctuation/digit normalization, systematically deflating agreement
between `qwen3_asr` (AR, infers punctuation) and `sense_voice` (CTC, emits none) — fixed
2026-07-13 in code (`_normalize_for_agreement()`, Issue #20) but not yet applied to
existing `asr_agreement` rows, which still reflected pre-fix, pre-canto_ft-exclusion
3-way scores.

**Backfill** (owner-approved, mirrors the 2026-07-10/11 precedent's backup→bulk-UPDATE→
verify discipline, both scripts in this session's scratchpad):
1. `backfill_agreement_t16.py` — RO fetch of all 1,241,610 ids with ≥2 `asr_results` rows,
   Python recompute via the already-normalized/canto_ft-excluding `compute_agreement_row()`
   (73.9s), checkpoint + file-copy backup, single `UPDATE asr_agreement ... FROM
   <registered df>` (deliberately excludes `text_verified` from the SET list — never
   touched). Total 84.8s. Verified: `text_verified=True` count unchanged at 58 pre/post.
   Effect: normalization alone moved a large share of the corpus to higher agreement
   (≥0.95 bucket 153,504→362,979 rows, +137%) — punctuation mismatch had been the dominant
   agreement suppressor, confirming the Issue #20 hypothesis.
2. `backfill_tier_thresholds_t16.py` — pure SQL `CASE` re-derivation of `tiers.tier`,
   scoped to `provenance = 'tier_assign'` only (5.6s). Verified: 0 human-gold rows lost
   `gold` status.

**Decision (owner confirmed via AskUserQuestion + follow-up research)**: replace the
confidence gate with `filters.dnsmos >= 3.5` (already in the catalog, zero new compute) as
the non-ASR third trust signal, per targeted research showing 2-model text agreement alone
is an insufficient auto-trust signal (GigaSpeech 2 / Emilia-Pipe-style pipelines layer
LID/DNSMOS on top of ASR agreement). Agreement bar lowered 0.95→**0.92** (owner picked the
"Balanced" bundle from 3 data-driven options presented, after seeing the full
agreement×dnsmos crosstab and an agreement×code-switch-status breakdown). `silver`
(≥0.85) / `bronze` (≥0.70) left unchanged — normalization alone already grew those pools
substantially without a threshold change.

**Result** (manifest-eligible pool, `filters.pass = TRUE`):

| Tier | Before (old gate, stale pre-normalization agreement) | After |
|---|---|---|
| gold | 58 (0.1h) | 58 (0.1h) — untouched |
| auto_gold | 73,252 (151.9h) | **279,195 (640.9h)**, +281% segments |
| silver | 255,941 | 158,087 (333.9h) |
| bronze | 261,159 | 169,435 (374.4h) |
| **Total manifest-eligible** | 590,410 (1,317.0h, 8,817 spk) | **606,775 (1,349.3h, 9,023 spk)** |

`manifest.export`/`report.build` re-run (default + `--min-tier auto_gold/silver/bronze`
cuts, each with its own `metadata/DATASET_REPORT_<tier>.md`).
`tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals`'s baseline
constants updated per its own docstring's "update only after an intentional, verified
manifest.export re-run" rule (458,843→606,775 etc.). `tests/test_tier_node.py` fully
rewritten for the new `assign_tier(text_verified, agreement, dnsmos=None)` signature
(13/13 passing).

**Provisional, not final**: T1 pilot QA (human ground-truth review) is still 0/~900
reviewed — this gate has NOT been precision-validated against human judgment. Owner
explicitly chose to unblock the larger auto_gold pool now rather than wait indefinitely
for T1; revisit 0.92/3.5 once real ground truth exists. See `pending_task.md` T16 (moved
to Done) and T1 (still open, highest priority).

**Follow-up spun out (not done, tracked as `pending_task.md` T18)**: the agreement×
code-switch breakdown run during this analysis found segments with `english_ratio > 0`
clear agreement thresholds far less often than pure-Cantonese ones (e.g. 18.8% vs 48.5%
at agreement≥0.90) — a systematic AR-vs-CTC English-transliteration divergence, not
necessarily a quality signal. Owner decided (AskUserQuestion) to keep one unified corpus
(code-switching is desired, not noise) but add an on-demand `--code-switch` export cut and
QA oversampling for code-switch segments — neither implemented yet; QA multiplier still
needs an owner decision (asked, no answer received this session).

## 2026-07-15 — T18: code-switch export cut + 10x QA oversampling (T16 follow-up)
**Decision (owner confirmed)**: multiplier = **10x**. `filters.english_ratio > 0` segments
get a QA sample rate of `QA_SAMPLE_RATE_BY_TIER[tier] * 10`, capped at 100%, on top of the
existing risk-scaled per-tier rates (auto_gold 1.5%→15%, silver 4%→40%, bronze 10%→100%).

**Implementation**:
- `pipeline/nodes/manifest.py`: `--code-switch {only|exclude}` cut (mirrors `--min-tier`)
  filtering on `filters.english_ratio > 0` / `= 0`, combinable with existing cuts, writes
  to separate `manifest_codeswitch_<mode>.jsonl` files, never touches the default export
  (hard constraint #9). `CODE_SWITCH_CONDITIONS` dict; `discover()`/`build_manifest()`/
  `run_manifest_build()`/`run_manifest_export()`/`_export_tag()` all threaded through.
- `pipeline/nodes/calibrate.py`: `CODE_SWITCH_QA_MULTIPLIER = 10.0`;
  `recommended_sample_n(conn, tier, code_switch=True)` scopes the population count to
  `english_ratio > 0` and multiplies the rate; `discover()`/`run_calibrate_sample()` gained
  a matching `code_switch` param for actually queuing a scoped batch.
- Both wired into the CLI (`--code-switch` on `manifest.build`/`manifest.export`/
  `calibrate.sample`) and the `run-many` adapter for `calibrate.sample`.

**Real exports produced** (full pool, no tier filter): `manifest_codeswitch_only.jsonl`
84,770 entries / 226.6h / 3,692 speakers; `manifest_codeswitch_exclude.jsonl` 522,005 /
1,122.7h / 8,728 speakers (sums to the 606,775-entry full pool from the T16 backfill).

**Recommended code-switch QA sample sizes** (not yet queued — left for the owner, since
it commits real human review time): auto_gold 1,250 (15% of 8,332 population), silver
10,366 (40% of 25,907), bronze **50,524 (100% — the 10x multiplier exactly saturates
bronze's 10% base rate)**. Bronze's "recommended" size is effectively "review the entire
bronze code-switch population," not realistically a near-term target — a smaller pilot
batch (e.g. 300, mirroring the 2026-07-11 tier-pilot precedent) is the practical next
step if/when the owner wants to start.

**Tests**: 16 new (8 `tests/test_manifest_node.py`, 8 `tests/test_calibrate_node.py`);
354/354 total passing.

## 2026-07-15 — calibrate.serve: 'rejected' now actually excludes (propagation
## fix) + one-click Mandarin flag button

**Bug found**: `record_decision()`'s `'rejected'` decision was recorded in
`calibration_review` but never read by anything downstream — `manifest.py`'s
eligibility join reads `segments`/`asr_agreement`/`g2p`/`filters`/`tiers`
only, never `calibration_review`. A human reviewer clicking "Reject" had zero
effect on what shipped in the manifest; only `'verified'` (→ `tiers.tier=
'gold'`) had a real side effect.

**Fix**: `record_decision()` now also directly upserts `tiers.tier=
'excluded'` (provenance `'calibrate_reject'`) when `decision == 'rejected'`
— same mechanism as the existing `'verified'` → `'gold'` write (sidesteps
`tier.assign`'s `provenance='tier_assign'`-scoped anti-join, which would
otherwise silently re-tier the row on a later `tier.assign` run). Applies to
every `'rejected'` decision, not just Mandarin-flagged ones.

**New: one-click "Mandarin" button** in `pipe calibrate serve` (`M` key),
alongside Verify/Skip/Reject/Flag. Submits `decision='rejected'` with a fixed
`flag_reason='mandarin'` (`MANDARIN_FLAG_REASON`, `pipeline/nodes/
calibrate.py`) — for segments that surface for text QA but turn out to be
non-HK-Cantonese content (CLAUDE.md hard constraint #1). One click both
excludes the segment (via the fix above) and records the reason for
`summary_stats()`'s `top_flag_reasons` triage leaderboard (query broadened
to include `'rejected'` rows with a reason, not just `'flagged'`).
`'flagged'` (generic pipeline-bug report) is unchanged — still does not
exclude, still free-text `flag_reason`, still distinct from `'rejected'`.

**Tests**: 3 new in `tests/test_calibrate_node.py` (rejected excludes tier,
rejected+mandarin-reason stores + excludes, summary_stats surfaces mandarin
rejections in the flag leaderboard). 357/357 total passing.

**Also this session**: deleted the two T16 backfill safety-net DB backups
(`corpus.duckdb.pre_agreement_t16_backup`, `.pre_tier_t16_backup`, 8.6GB
combined) — not git-tracked, T16 backfill already verified (0 gold rows
lost) and documented above; no further use.

## 2026-07-16 — calibrate.serve: tier/min-agreement/code-switch sample-options
## controls in the browser UI (T19 follow-up)

**Owner request**: the tier/min-agreement/code-switch scoping that
`pipe run calibrate.sample` already supports via CLI flags (`--tier`,
`--min-agreement`, `--code-switch`) had no equivalent in the browser UI —
`pipe calibrate serve`'s Refill button always queued an unscoped random
sample.

**Done**: a new "Sample:" control group in the topbar (tier dropdown,
min-agreement number input, code-switch dropdown), visually and functionally
distinct from the existing batch/source/order controls (those only filter
*browsing* of already-queued items; the new group scopes what a Refill
*queues* — the web equivalent of the CLI flags on `calibrate.sample`).
Applies to both the manual "↻ Refill" click and the auto-refill-on-empty-queue
path inside `/api/next` (so a focused review session, e.g. tier=auto_gold +
code-switch=only, doesn't get diluted by an unscoped top-up once the reviewer
runs the scoped queue dry). New `_parse_sample_options()` helper (shared by
`/api/refill`'s JSON body and `/api/next`'s query string) validates tier
against `_VALID_QA_TIERS` and min_agreement as a float, returning a JSON 400
on bad input rather than silently falling back to unscoped sampling.

**Verified**: live smoke test against a scratch catalog (separate DB, not the
production `corpus.duckdb`) — page renders the new controls, a scoped refill
(`tier=auto_gold&code_switch=only`) queues exactly the matching population,
and both an invalid tier and an invalid min_agreement correctly return a 400
with a JSON error body. No dedicated pytest suite exists for
`calibrate_server.py`'s HTTP layer (interactive tool, tested live per
CLAUDE.md's UI-testing guidance) — `tests/` stayed at 357/357 passing
throughout, unaffected by this change.

## 2026-07-16 — `upsert_rows()` performance fix: closed out, verified live at real scale (45×+)

Completed the last blocked steps of `docs/archive/UPSERT_PERFORMANCE_FIX_PLAN.md` (started
2026-07-15, code+tests done that day but validation blocked on a live `speaker.cluster`
run holding the writer lock — see that file's prior status line). The lock freed
overnight; re-ran `pytest tests/ -q` clean at **357/357** (all 3 previously-blocked
catalog-touching files included, no lock conflict this time).

**Real-world validation**: ran `pipe run speaker.cluster` solo against the live catalog,
no `--limit` — full 3-source, 1,241,586-segment recompute. **104 seconds total**
wall-clock for all 3 sources' `upsert_rows()` writes combined (podcast 538,310 rows,
rthk 106,341, youtube 596,935), versus the historical **~78 minutes measured for the
podcast source's write alone** under the old per-row `conn.executemany()` path (see
`pending_task.md` T15 point 3 and the 2026-07-13 entry above). That's a **45×+ speedup**
on the write side of the node that originally motivated this fix (`speaker.cluster` was
the one node in the codebase that didn't chunk its `upsert_rows()` call — see T15's
"Future work worth doing" note). Correctness cross-checked: `speakers` table landed at
the identical row count (1,241,586) and distinct-speaker count (14,330) as the pre-fix
run — same clustering result, only the write mechanism changed.

**Consequence for T14**: this removes the single biggest reason `run-many` pairing of
`asr.transcribe` + `speaker.cluster` previously stalled (T15 points 3-5) — the
multi-minute-plus synchronous `executemany()` call blocking the shared asyncio event
loop for its whole duration is now a ~100ms-scale `INSERT ... SELECT` instead. Worth a
follow-up `run-many` pairing retry next time both nodes have real work queued, though
not re-tested this session (no `asr.transcribe` backlog currently pending).

No other node needed a change — `upsert_rows()` is a single shared helper in
`pipeline/catalog/catalog.py`, so every caller benefited transparently; the
`UPSERT_BULK_THRESHOLD = 2_000`-row gate means small/`--limit` runs are unaffected
(unchanged `executemany()` path below the threshold).

## 2026-07-16 — T11/T12: dormant-data relocation + automated log retention (owner-approved cleanup pass)

Two small hygiene items owner explicitly approved during a "go through pending tasks"
requirements review, done back-to-back:

**T11**: moved `metadata/manifest_release.jsonl` (672MB) + `excluded_no_url.jsonl`
(8.4MB) into `metadata/release_dormant/`, alongside the 3 dormant release scripts
already there. Pure relocation (`mv`, not `cp`) inside the gitignored `metadata/` tree —
zero git diff, zero risk difference from Hard Constraint #9's dormant-not-deleted
policy; grepped first to confirm nothing reads the old root-level path.

**T12**: `metadata/logs/` had no regrowth prevention after the one-time Phase B2
cleanup. New `pipeline/tools/prune_logs.py` (`pipe logs prune`, `--dry-run` supported):
gzips `*.log` files older than 7 days, deletes `*.log.gz` archives older than 60 days,
idempotent and mtime-based (so it catches both `logging.FileHandler` output and the
ad-hoc shell-redirected batch logs like `t15_*.log`, which a Python-side truncation
hook alone would have missed). 7 new tests (`tests/test_prune_logs.py`). Automated via
a **real weekly crontab entry** (`0 3 * * 0`, not Claude Code's session-scoped
`CronCreate` which would have expired in 7 days) — `crontab -l` confirmed clean before
adding, absolute paths used throughout since cron jobs don't inherit a shell `cwd`.
First live run: 46 files gzipped, 14.8MB reclaimed (`metadata/logs/` 70M → 56M).

## 2026-07-16 — T13: A/B TTS-quality tier built (`quality_tier.assign`), scoped to gold+auto_gold

Built `docs/LABEL_FRAMEWORK_SPEC.md` §10's A/B axis, which had sat undesigned since the
spec was written. Owner context: canto-tts training is about to start and pulled this
forward (was previously "timing pulled by training needs, not pipeline hygiene").

**Requirements gathering** (AskUserQuestion, since these were genuine judgment calls, not
inferrable from existing docs):
1. Scope: owner wants only the gold+auto_gold verification-confidence band (640.9h) fed to
   training, not the full manifest-eligible pool (1349.3h incl. silver/bronze) — so
   `quality_tier.assign` only tiers that scope; segments outside it never get a
   `quality_tiers` row.
2. Tier B (clean) threshold: presented 3 candidate bundles measured against the real
   gold+auto_gold distribution (dnsmos p50=3.64, music_prob p50=0.0525/p90=0.0959,
   overlap_ratio p50=p90=0.0 — most of this pool is already fairly clean since it's
   post-DNSMOS/agreement filtered): loose (dnsmos≥3.5, music<0.20, overlap<0.10 →
   251,434/575.9h), medium (dnsmos≥3.6, music<0.15, overlap<0.10 → 182,291/446.8h), strict
   (dnsmos≥3.7, music<0.10, overlap<0.05 → 55,596/152.1h). Owner picked **strict** — the
   tightest core subset, intended for the clean fine-tune stage specifically.

**Design**: new node `pipeline/nodes/quality_tier.py` (`quality_tier.assign`), new table
`quality_tiers (id, quality_tier, provenance)`. Tier A = every row in scope (the base
grade); Tier B = strict subset, gated on all three signals together, fails closed to A on
any missing signal (mirrors `tier.assign`'s auto_gold dnsmos gate). Explicitly documented
as a SEPARATE axis from `tiers`/`tier.assign` (verification-confidence) in both nodes'
module docstrings and CLAUDE.md's "Tier is overloaded" section, to prevent future
conflation — this ambiguity was flagged as a real risk in the original spec doc.

`manifest.build`/`manifest.export` gained `--min-quality-tier {A,B}` (LEFT JOIN against
`quality_tiers`, so silver/bronze/unscored segments stay included when the filter is
unused — this is NOT an INNER JOIN that would silently shrink the default export).
`QUALITY_TIER_PRECEDENCE = ("B", "A")` mirrors `TIER_PRECEDENCE`'s
best-to-worst/at-or-above pattern: `--min-quality-tier B` = strict subset only,
`--min-quality-tier A` = everything the node scored (A ∪ B, since B implies A rather than
being a disjoint bucket).

**Result**: full backfill against the live catalog — 279,185 segments quality-tiered in
**4 seconds** (thanks to the same-day upsert_rows() bulk-write fix above; this node would
have taken minutes under the old per-row `executemany()` path). A=223,605, B=55,580.
Exported `metadata/manifest_tier_auto_gold_qualityB.jsonl` (55,594 entries incl. 6 gold
rows / 152.1h / 1,860 speakers, train=55,498/val=96) for canto-tts's clean fine-tune stage;
the existing `manifest_tier_auto_gold.jsonl` (469.6MB, already exported 2026-07-15) already
serves as the Tier A / pretrain export, so no separate Tier A file was written.

**Tests**: 19 new in `tests/test_quality_tier_node.py` (pure-function boundary cases +
discover() scope/idempotency/anti-join + `conn=` injection regression), 11 new in
`tests/test_manifest_node.py` (`_quality_tiers_at_or_above`/`_export_tag`/`discover()`
integration incl. the LEFT-JOIN-not-INNER-JOIN behavior). Full suite green throughout.

## 2026-07-18 — T20: audio-based Mandarin gate wired into `filter.decide`; T21: low-agreement-first QA sampling order
**Trigger**: owner asked, while reviewing the T1 QA queue, why so many high-agreement
segments were being sampled and why Mandarin segments were showing up at all "given we
have a language filter." Investigation (not a pre-planned task) found a real gap.

**T20 finding**: two segment-level Mandarin gates existed, neither audio-based.
`lang_screen.auto` screens whole RAW FILES before diarization and deliberately lets
`mixed` files through (code-switched content shouldn't be thrown away wholesale).
`filter.text`'s `mandarin_ratio()` is a TEXT heuristic over the ASR transcript
(simplified-char / mainland-word-list scoring) — since HK ASR models emit standard
written Traditional Chinese, genuine spoken Mandarin transcribed fluently often scores
near 0 and clears the ≤0.15 threshold. Meanwhile `labels_lang` (mms-lid-126, computed by
`label.suite` directly from AUDIO — the same model `lang_screen.auto` uses) is a strong
per-segment signal but was never read by `filter.decide` or `tier.assign` at all — grepped
confirmed zero references outside `label_store`/`golden.py`/quality-tier's unrelated axis.
Live proof before the fix: 48 segments already sitting in the `calibrate.sample` QA queue
were labeled `lang='cmn'` at 92-99% confidence by `labels_lang` yet had already cleared
`filter.decide`.

**Decision (owner confirmed via AskUserQuestion — "加做硬性 filter (推薦)")**: wire
`labels_lang` into `filter.decide` as a hard gate — `lang='cmn' AND cmn_prob >= 0.8`
(`MANDARIN_AUDIO_PROB_MIN`, `pipeline/nodes/filter.py`) now fails a segment with
`fail_reason='mandarin_audio'`, checked last (after text/acoustic gates already passed),
never overriding an existing failure. 0.8 chosen as a conservative floor so a segment that
only briefly quotes a Mandarin speaker (the kind `lang_screen.auto`'s `mixed` band
intentionally preserves) isn't false-positive-rejected. New `filters` columns:
`lang_label_checked` (snapshots whether `labels_lang` had a row at decide time, so
discovery can re-trigger once the asynchronous `label.suite` node catches up on a segment
already decided without one — same versioned-re-evaluation shape as T5's `model_count`,
applied to a second independent staleness source) and `mandarin_audio_prob` (stored for
audit). `manifest.build`/`manifest.export` require no change — they already join on
`filters.pass = TRUE`, so a `mandarin_audio` fail is automatically manifest-excluded.

**T20 result — backfill run against the live catalog (`filter_decide_6af4cc9f708f`)**:
455,894 rows re-decided in 18s (the full `labels_lang`-covered population, since every
existing decided row had `lang_label_checked` unset). **10,940 currently-passing segments
flipped to `pass=FALSE, fail_reason='mandarin_audio'`** (~1.4% of the 780,219 then-passing
pool). `filters.pass=TRUE` count: 780,219 → 769,279. `catalog verify`: 17/17 PASS
afterward. 44 of those 10,940 were already sitting in the pending QA queue (2,792 total,
now effectively redundant to review since they're already manifest-excluded regardless of
the human decision — left in the queue rather than pruned, since a human confirming the
audio classifier's judgment is still useful QA signal for T1). This gate only fires going
forward for segments `labels_lang` hasn't reached yet (label.suite coverage lags total
segment count: 455,894 / 1,241,610 at the time of this run) — `manifest.export` should be
re-run before the next training data pull to pick up the 10,940 exclusions (not done
automatically as part of this fix).

**T21 (companion finding, same investigation)**: `calibrate.sample`'s
`SAMPLE_DISCOVER_SQL` always sampled uniformly at random (`ORDER BY random()`) within
whatever tier/min-agreement/code-switch population was scoped — so an `auto_gold`-scoped
batch skewed to agreement~0.95-1.0 simply because that's where most of the tier's mass
sits, with no way to deliberately pull the segments closest to a tier's own agreement
floor (the ones the gate trusted least). Note: `next_pending()`'s existing browsing
`order` param (`agreement_asc`/`agreement_desc`) already let a reviewer re-sort items
*already queued* — this is a distinct, earlier-stage control over which segments get
*sampled into* the queue in the first place.

**Decision (owner asked to check-then-implement, given the existing UI precedent)**: added
`order_by` (`'random'` default / `'agreement_asc'`) to `calibrate.sample`'s
`discover()`/`run_calibrate_sample()`, `pipe run calibrate.sample --order`, and a new
"Sample:" panel dropdown (`sampleOrderSelect`) in `pipe calibrate serve`, wired through
both the manual Refill button and the auto-refill-on-empty path — mirrors the existing
tier/min-agreement/code-switch scoping controls exactly. Composable with all of them (e.g.
`--tier bronze --code-switch only --order agreement_asc` concentrates a batch on the
riskiest code-switch segments within bronze specifically).

**Tests**: 9 new in `tests/test_filter_node.py` (T20: `decide_row`'s audio-gate boundary
cases + `lang_label_checked` storage + `discover_decide`'s three-state re-trigger:
never-decided / no-label-yet / label-landed-after-decision), 5 new in
`tests/test_calibrate_node.py` (T21: `order_by` ordering, invalid-value rejection,
composition with tier/code_switch, default-random regression guard). 453/453 full suite
green before the production run; `catalog verify` 17/17 PASS after it.

**Re-export (owner requested same day, "全部一齊 re-export" when asked which derived cuts
needed refreshing)**: default manifest + all 6 derived cuts re-exported so every on-disk
file actually drops the 10,940 `mandarin_audio` rows, not just the live catalog:
- default (`manifest.jsonl`/`train.jsonl`/`val.jsonl`): 606,775→596,577 entries,
  1349.3h→1332.1h
- `--min-tier auto_gold` (`manifest_tier_auto_gold.jsonl`, the canto-tts pretrain input):
  275,064 entries / 634.3h
- `--min-tier silver`: 428,714 / 960.9h
- `--min-tier bronze`: 596,577 / 1332.1h (same population as default — bronze is the
  manifest-eligibility floor)
- `--code-switch only`: 84,167 / 225.4h
- `--code-switch exclude`: 512,410 / 1106.8h
- `--min-tier auto_gold --min-quality-tier B` (`manifest_tier_auto_gold_qualityB.jsonl`,
  the canto-tts clean fine-tune input): 55,365 / 151.6h

`report.build` re-run: 596,577 entries, 10/11 acceptance criteria pass (`text_verified`
still the only failure, expected pending T1). All exports' `grep -c "/mnt/Drive1/"` = 0.

## 2026-07-18 — Near-incident: bulk `calibration_review` pending-queue cleanup deleted
## 113 unflushed human review decisions; caught before flush, fully recovered

**Trigger**: owner noticed the T1 QA queue had grown to 3,392 `pending` rows across 16
accumulated `calibrate.sample` batches (manual Refill clicks + `/api/next` auto-refill)
and asked to empty it, willing to have those segments get re-sampled later. Owner
explicitly said "we should not do hard delete" while asking whether marking rows
`decision='skipped'` would let them be re-sampled.

**Why soft-mark doesn't work**: `calibrate.sample`'s `discover()` anti-joins on ROW
EXISTENCE in `calibration_review` (`LEFT JOIN ... WHERE c.id IS NULL`), not on
`decision`'s value — a `skipped` row blocks re-sampling exactly as permanently as
`pending`/`verified`/`rejected` do. Only deleting the row frees the id for
re-sampling. Since the 3,392 rows were all `decision='pending'` (never reviewed, zero
recorded judgement), deleting them loses no review data by construction — this was
explained to the owner, who then approved `DELETE FROM calibration_review WHERE
decision='pending'`.

**What went wrong**: `calibrate_server.py`'s offline-buffer design (2026-07-13, see
above) means every browser-submitted decision is appended to
`metadata/calibration_pending_decisions.jsonl` and NOT written to `calibration_review`
until `pipe calibrate flush-pending` runs. At delete time, 113 unique ids (94 verified +
21 rejected + 1 flagged, from the day's active review session) had a real human decision
sitting in that unflushed buffer while their `calibration_review` row still read
`decision='pending'` — the bulk delete removed those 113 rows along with the genuinely
untouched ones. `record_decision()` (what `flush-pending` calls) is a plain `UPDATE ...
WHERE id = ?` with no upsert fallback — replaying the buffer against a missing row
silently affects 0 rows, so running `flush-pending` at that point would have discarded
all 113 decisions with no error surfaced anywhere.

**Caught before any data was lost**: the discrepancy was noticed because a fresh
`connect()` query of `calibration_review` (58 verified) didn't match the live server's
`/api/stats` (149 verified) — the difference is exactly the overlay `_stats_with_overlay()`
applies from the in-memory `_local_decisions` buffer. Cross-checked against
`calibration_pending_decisions.jsonl` (116 lines / 113 unique ids after last-write-wins
dedup) before calling `flush-pending`, so recovery happened pre-replay, not post-loss.

**Recovery**: re-inserted 113 placeholder `pending` rows (id, `sample_batch` from the
buffer entry, `original_best_text` reconstructed from `asr_agreement.best_text` — still
accurate since the real `verified` decision had never actually overwritten it), then ran
`pipe calibrate flush-pending` (113/113 flushed, 0 errors). Verified against the schema's
actual side effects, not just row counts: all 149 `verified` rows have
`asr_agreement.text_verified=TRUE` and `tiers.tier='gold'`; all 21 `rejected` rows have
`tiers.tier='excluded'` — full pre-incident state reproduced exactly (149/21/1/171,
matching the server's own pre-delete `/api/stats` reading).

**Residual bug found and fixed in passing**: `calibrate_server.py`'s `_local_decisions`
module global (line ~208) is loaded once at process start and only ever updated by that
same process's own `/api/submit` handler — it has no way to notice an external
`flush-pending` run and kept double-counting the same 113 decisions in
`_stats_with_overlay()` (displaying 240/42/2/284) even after the DB itself was correct.
Not a data issue, purely a stale in-memory cache in the long-running `calibrate serve`
process (PID had been up since 14:21). Fixed by restarting the server (`kill` +
relaunch) so `_local_decisions = load_pending_decisions()` reloads from the
now-archived-empty buffer file; `/api/stats` confirmed correct after restart
(149/21/1/171, pending=0).

**Final state**: `calibration_review` — 171 total rows, 0 `pending`, 149 `verified` / 21
`rejected` / 1 `flagged`, all with correct downstream `asr_agreement`/`tiers` side
effects. Buffer archived to
`metadata/calibration_pending_decisions.flushed_20260718T145757.jsonl`. Queue is now
genuinely empty and ready for fresh `calibrate.sample` batches.

**Lesson for future bulk `calibration_review` writes**: never delete/bulk-mutate rows in
this table without first checking `metadata/calibration_pending_decisions.jsonl` for
unflushed decisions against the same id set (or just running `flush-pending` first,
before any bulk cleanup, so there is nothing left unflushed to collide with).

## 2026-07-18 — "English only" / "Other language" one-click reject buttons
(same pattern as the Mandarin button)

**Trigger**: owner reported some queued segments are English-only or another
non-Cantonese language (neither Mandarin nor English) — asked for one-click buttons
matching the existing "Mandarin" button (2026-07-15).

**Fix**: mirrors `MANDARIN_FLAG_REASON` exactly. Two new constants in
`pipeline/nodes/calibrate.py`: `ENGLISH_ONLY_FLAG_REASON = "english_only"`,
`OTHER_LANGUAGE_FLAG_REASON = "other_language"`. Both submitted as `decision='rejected'`
(excludes from the manifest via `tiers.tier='excluded'`, same mechanism as Mandarin/
not_single_speaker) — these are CLAUDE.md Hard Constraint #1 language-purity violations,
not text-quality issues, so `'flagged'` (no exclusion) would be the wrong mechanism.
`pipeline/tools/calibrate_server.py`: two new buttons ("English only (E)" / "Other
language (O)") next to Mandarin, same red/`--bad` styling, same one-click
`submit('rejected', <reason>)` JS handler, same keyboard shortcuts (`E`/`O`, both
previously unused — full shortcut list is now Enter/S/D/M/E/O/N/W/F/Space/B/1-4). No
schema change needed — `flag_reason` is already a free TEXT column and
`summary_stats()`'s `top_flag_reasons` leaderboard already scopes to
`decision IN ('flagged','rejected') AND flag_reason IS NOT NULL`, so both reasons show up
there automatically.

**Result**: live `pipe calibrate serve` process restarted to serve the updated HTML/JS
(confirmed via `curl` that both `id="englishOnly"`/`id="otherLanguage"` buttons are
present in the served page). 2 new tests in `tests/test_calibrate_node.py`
(`test_record_decision_english_only_excludes_and_stores_reason`,
`test_record_decision_other_language_excludes_and_stores_reason`), mirroring the existing
Mandarin/T9 test pattern — 66/66 passing in that file, full suite re-run to confirm no
regressions.

## 2026-07-18 — T22: audio-based English/other-language gate wired into `filter.decide`

**Trigger**: same-day follow-up to the English-only/Other-language calibrate_server
buttons — owner asked whether an automated filter equivalent to T20's Mandarin gate
already existed for these two cases.

**Finding**: no. `filter.text`'s `english_ratio()` is a TEXT heuristic (English-word
proportion in the ASR transcript) and has no "other language" concept at all.
`lang_screen.auto` (raw-file level, pre-diarization) incidentally rejects a whole file
if its audio-based Cantonese ratio is too low, but that's a side effect of a
Cantonese-ratio floor, not an intentional English/other detector, and it's file-level,
not segment-level. `filter.decide`'s only audio-based language gate was T20's
`lang == 'cmn'` check — nothing else.

**Impact check before building**: `labels_lang` (mms-lid-126, same source T20 used)
already has real per-segment top-1 labels across all 126 languages. Queried live:
634 segments have `lang NOT IN ('yue','cmn')` at `lang_prob >= 0.8`, of which 616 were
currently passing `filter.decide` (169 vie, 147 tha, 125 kor, 70 eng, 32 jpn, 28 mya,
plus a long tail of near-certainly-noise exotic-language misclassifications on short
3-20s clips — Welsh/Manx/Hawaiian etc. at n<=10 each). Critically, for the 70
high-confidence audio-English segments, `english_ratio()` missed **all 70**
(avg 0.039, far below `MAX_ENG_RATIO=0.30`) — ASR hallucinated fluent Chinese text over
English audio, the identical blind spot T20 found for Mandarin. Total impact: only
0.75h out of 1332.1h — small, low risk. None were already sitting in the QA queue
(unlike T20's 44).

**Decision (owner confirmed via AskUserQuestion)**: build the gate.
- **fail_reason split**: two reasons, `english_audio` and `other_language_audio`
  (not one shared reason), to match the two calibrate_server.py buttons added the same
  day — keeps the automated-gate and human-review taxonomies aligned for future triage.
- **Threshold**: `NON_CANTONESE_AUDIO_PROB_MIN = 0.8`, same value as
  `MANDARIN_AUDIO_PROB_MIN`, for consistency.

**Fix**: `pipeline/nodes/filter.py` — `decide_row()` gains two new `elif` branches after
the existing `mandarin_audio` check: `audio_lang == "eng"` → `english_audio`;
`audio_lang not in (None, "yue", "cmn", "eng")` → `other_language_audio`, both gated on
`labels_lang.lang_prob >= NON_CANTONESE_AUDIO_PROB_MIN` (the general top-1 confidence,
since English/other don't get a dedicated probability column the way yue/cmn do — only
`cmn_prob`/`yue_prob` exist). `DECIDE_DISCOVER_SQL` gained `ll.lang_prob` in its SELECT
list (positionally threaded through to `decide_row(*r)`'s new `audio_lang_prob` param).
New `filters.audio_lang_prob` column (audit trail, stored regardless of pass/fail, same
rationale as `mandarin_audio_prob`). No new discovery-SQL logic needed — the existing
`lang_label_checked` versioning (built for T20) already re-triggers a re-decide whenever
a fresh `labels_lang` row lands for an already-decided id, and covers this gate too.

**Production backfill — a real operational subtlety**: since T20's original run already
set `lang_label_checked=TRUE` for all 455,894 rows with a label at the time, simply
deploying the new `decide_row()` logic and running `filter.decide` normally would NOT
retroactively apply the new gate to those rows — discovery would skip them as
"already checked". Fix: one-time `UPDATE filters SET lang_label_checked = FALSE WHERE
lang_label_checked = TRUE` (455,894 rows) to force re-discovery, then ran `filter.decide`
fresh. Reuses the exact same mechanism T20 already built — no new code needed for the
backfill itself, just leveraging the existing versioning column a second time.

**Result**: 455,930 rows re-decided in 15s (67k rows/s). New fail_reason counts matched
the pre-check prediction exactly: **70 `english_audio`, 546 `other_language_audio`**
(616 total, matching the 616-currently-passing figure from the impact check).
`mandarin_audio` unchanged at 10,940 (re-decide is idempotent for inputs that didn't
change). Overall: 768,663 pass / 472,947 fail. `catalog verify` 17/17 PASS.
`manifest.build`/`manifest.export` need no code change — already gated on
`filters.pass = TRUE`. Given the tiny hour impact (0.75h), a full re-export of the
default manifest + 6 derived cuts (as was done for T20) was not run immediately — left
for the next scheduled re-export rather than a dedicated pass for this alone; the
live catalog itself is fully correct now, only the already-exported `.jsonl` files lag
behind by these 616 segments until the next `manifest.export` run.

**Tests**: 6 new in `tests/test_filter_node.py` (`decide_row` accept/reject boundary
cases for english_audio/other_language_audio at threshold, `yue` explicitly excluded
even at high confidence, `cmn` still resolves to `mandarin_audio` not
`other_language_audio` despite also being excluded from that branch's NOT IN list).
461/461 full suite green before the production run; `catalog verify` 17/17 PASS after.

**Re-export (owner requested same session)**: default manifest + all 6 derived cuts
re-exported so every on-disk file reflects the 616 newly-excluded english_audio/
other_language_audio segments:
- default (`manifest.jsonl`/`train.jsonl`/`val.jsonl`): 596,577→**596,089** entries,
  1332.1h→**1331.6h**
- `--min-tier auto_gold`: **275,030** / 634.3h (unchanged hours at 1dp — the excluded
  segments were a tiny fraction of this tier)
- `--min-tier silver`: **428,434** / 960.6h
- `--min-tier bronze`: **596,089** / 1331.6h (same population as default)
- `--code-switch only`: **84,044** / 225.2h
- `--code-switch exclude`: **512,045** / 1106.4h
- `--min-tier auto_gold --min-quality-tier B`: **55,360** / 151.6h
`report.build` re-run: 596,089 entries, 10/11 acceptance criteria pass (unchanged
pattern, `text_verified` still the only failure). `grep -c "/mnt/Drive1/"` = 0 across
manifest.jsonl/train.jsonl/val.jsonl. `catalog verify` 17/17 PASS.

## 2026-07-19 — T24: `canto-hk-g2p` 1.5.0 → 1.9.0 upgrade + phonological validation

**Decision**: reinstall the pipeline's `.venv` copy of `canto_hk_g2p` (stuck at 1.5.0)
up to 1.9.0 — four releases behind (v1.6.0 LSHK phonology `inventory()`/`segment()`
API, v1.7.0/v1.7.1 polyphone tie-break data fixes, v1.8.0 `user_dict` runtime override,
v1.9.0 `convert_candidates()`), all already on PyPI. Reinstalled editable from
`~/Documents/canto-g2p` (already at `df8c552`/v1.9.0):
`uv pip install -e ~/Documents/canto-g2p --force-reinstall --no-deps`.

Used v1.6.0's `segment()` to close a real validation gap: `pipeline/nodes/g2p.py`'s
Jyutping validity check was regex-shape-only (`^[a-z]+[1-6]$`), which accepts
syllable-shaped strings that aren't real Cantonese syllables (e.g. `"zzz1"`). New
`_is_valid_token()` requires both the regex AND `canto_hk_g2p.segment(token) is not
None` — a genuine tightening of Hard Constraint #8's intent, not just its letter.

**Reprocess decision**: rather than let the library-upgrade benefits (esp. v1.7.0/
v1.7.1's tie-break corrections) only apply to newly-discovered segments going forward,
reset `provenance = NULL` for all 780,215 `g2p_node`-tagged rows (same idempotent
pattern as T20/T22's `lang_label_checked` reset) and re-ran `pipe run g2p` over the
full backlog. Justified by two pre-flight measurements: (1) a 3,000-row sample compared
old regex-only vs. new segment()-gated validation — **0 accept/reject flips**, so the
stricter check carries no manifest-eligibility risk; (2) a 500-row before/after diff
showed **287/500 (57%) rows got a corrected `jyutping` string** from the tie-break data
alone (e.g. `一本正經` `zing1`→`zing3`, `沉重` `zung6`→`cung5`), 0 valid_fraction
regressions. Full backlog result: **768,663 converted, 768,634 accepted (99.996%), 29
rejected, 0 errors, 225s (3,412/s), `run_id=g2p_e1d6091188a0`** — g2p remains "the
fastest hot path in the pipeline".

**Deliberately not adopted this round**: v1.8.0's `user_dict` override (no curated
correction data exists yet — needs sourcing from real QA-reject evidence first, which
needs its own flag-taxonomy work in `calibrate.sample`) and v1.9.0's
`convert_candidates()` (a `pipe calibrate serve` UI feature, not a `g2p`-node concern).
Both tracked as explicit follow-ups rather than speculatively built without real data
backing them (see `pending_task.md` T24).

**Upstream**: filed 3 feature requests against `typangaa/canto-hk-g2p` — issues #11
(`convert_candidates_batch()`), #12 (per-candidate confidence/frequency weight), #13
(expose which dictionary layer resolved a token) — surfaced while evaluating what the
calibrate-UI candidates integration and a future `user_dict` build would actually need.

**Still outstanding**: `manifest.jsonl` was NOT re-exported this session — it still
holds pre-reprocess (un-tie-broken) `jyutping` strings for every already-shipped row.
Folded into T23's existing pending `filter.decide` re-run + manifest re-export
follow-up (see `pending_task.md`) rather than re-exporting twice for two separate
catalog changes landing the same week. Full detail: `pending_task.md` T24.

---

## 2026-07-19 — Documentation/folder cleanup pass: `pending_task.md` Done-section rotation

`pending_task.md`'s Done section had grown to 1017 lines (78% of the file) with no
retention — same problem `PROGRESS.md` hit. Owner approved (via a folder-structure review
session) periodically moving old Done entries here instead, mirroring how `PROGRESS.md`
now rotates to `PROGRESS_archive_*.md`. Cutoff for this rotation: Done entries dated
2026-07-16 and earlier moved below verbatim (content unchanged, only relocated); entries
dated 2026-07-17 onward stay in `pending_task.md` as the active recent-work window. Same
files also had a related cleanup this session: `docs/PIPELINE_REVIEW_2026-07-11.md`,
`docs/PIPELINE_REVIEW_2026-07-13.md`, `docs/UPSERT_PERFORMANCE_FIX_PLAN.md`, and
`docs/JOURNAL_FIRST_PLAN.md` (all fully executed/superseded) moved to `docs/archive/`;
`run_t15_asr_sequential.sh` (one-time T15 script, T15 done 2026-07-17) deleted.

### T13. A/B TTS-quality tier axis (`docs/LABEL_FRAMEWORK_SPEC.md` §10) — done 2026-07-16
- Pulled forward from Tier 4 by owner decision — canto-tts training is about to start,
  scope narrowed to gold+auto_gold only (not the full manifest-eligible pool).
- **Done**: new node `pipeline/nodes/quality_tier.py` (`quality_tier.assign`) + table
  `quality_tiers (id, quality_tier, provenance)`. Tier A = full gold+auto_gold scope
  (223,605 segs); Tier B (clean, strict bundle owner-picked after a 3-way loose/medium/
  strict comparison against the real distribution) = `dnsmos>=3.7 AND music_prob<0.10
  AND overlap_ratio<0.05` (55,580 segs / 152.1h). Explicitly a SEPARATE axis from
  `tiers`/`tier.assign` — documented in both nodes' docstrings + CLAUDE.md's "Tier is
  overloaded" section to prevent conflation.
- `manifest.build`/`manifest.export` gained `--min-quality-tier {A,B}` (LEFT JOIN, so
  silver/bronze/unscored rows stay included when unused). Exported
  `metadata/manifest_tier_auto_gold_qualityB.jsonl` (55,594 entries/152.1h/1,860 speakers)
  for the clean fine-tune stage; Tier A already covered by the existing
  `manifest_tier_auto_gold.jsonl`.
- Full backfill: 279,185 segments in 4s (validates the same-day upsert_rows() fix again).
- **Tests**: 19 new in `tests/test_quality_tier_node.py`, 11 new in `tests/test_manifest_node.py`.
  Full writeup: DECISIONS.md 2026-07-16.
- **Not done**: no Tier A-only export file written (redundant with the existing
  `manifest_tier_auto_gold.jsonl`); label coverage gap (~3-5% of the gold+auto_gold scope
  has no `labels_music`/`labels_overlap` row yet) means a handful of segments fail closed
  to Tier A that a full label.suite backfill might upgrade to Tier B later — not
  re-triggered automatically (same structural gap as T5).

### T12. Automate log retention (Issue #11 residual) — done 2026-07-16
- Phase B2 cleaned `metadata/logs/` (1.7GB → 17M) but there's no mechanism preventing
  regrowth. Most growth is ad-hoc shell-redirected batch logs (`t15_*.log` etc.), not
  just the handful of nodes using `logging.FileHandler` directly — a Python-side
  truncation hook wouldn't catch those, so went with a standalone prune script instead.
- **Done**: `pipeline/tools/prune_logs.py` (`prune_logs()`) — gzips `*.log` older than
  `--gzip-after-days` (default 7), deletes `*.log.gz` archives older than
  `--delete-after-days` (default 60). Idempotent (already-gzipped files skipped,
  operates on mtime). Wired as `pipe logs prune` (`--dry-run` supported) in
  `pipeline/cli.py`. 7 new tests in `tests/test_prune_logs.py`.
- **Automated**: added a real (not Claude-session-scoped) weekly crontab entry —
  `0 3 * * 0` (Sun 3am) — running `pipe logs prune >> metadata/logs/prune_cron.log`.
  Its own log is subject to the same pruning, self-limiting.
- **Result**: first real run (not dry-run) gzipped 46 files, reclaimed 14.8MB
  (`metadata/logs/` 70M → 56M — most of the remaining size is a handful of files
  younger than the 7-day gzip threshold, e.g. the T15 batch64 run log, which will
  compress on their next scheduled pass).

### T11. Relocate dormant release data (Issue #16) — done 2026-07-16
Moved `metadata/manifest_release.jsonl` (672MB) + `excluded_no_url.jsonl` (8.4MB) into
`metadata/release_dormant/`, alongside the 3 dormant scripts already there. Zero risk
difference (both `mv`d, not copied — no duplicate left behind); grepped first to confirm
no code references the old root-level path, only prose in CLAUDE.md/DECISIONS.md/this
file/the review doc — none of which are path-sensitive.

### upsert_rows() performance fix — done 2026-07-16
Not a numbered T-task (tracked only in `docs/archive/UPSERT_PERFORMANCE_FIX_PLAN.md`, found
mid-sweep while auditing the uncommitted backlog before commit) — closing the loop here
so it doesn't fall through the cracks again. `upsert_rows()` (`pipeline/catalog/catalog.py`)
switched from per-row `conn.executemany()` to a vectorised `pd.DataFrame` +
`INSERT ... SELECT` bulk path above `UPSERT_BULK_THRESHOLD = 2_000` rows. Real-world
validation: full 3-source `speaker.cluster` rerun (1,241,586 segments) — **104s total**
vs. the historical ~78min for the podcast source's write alone (45×+ speedup), zero
data drift (identical row/speaker counts). 357/357 tests passing (14 new in
`tests/test_upsert_rows.py`). Full writeup: DECISIONS.md 2026-07-16. Side effect worth
tracking under T14: removes the root cause of the `run-many`
`asr.transcribe`+`speaker.cluster` pairing stall (T15 points 3-5) — worth a retry next
time both have real backlogs queued.

### T6. Re-export default manifest (Issue #2 + N3) — done 2026-07-15
`pipe run manifest.export` re-run after T15's full chain landed (see T15 addendum below)
and T16's auto_gold gate rebuild. `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl`
regenerated 2026-07-15 21:35 (606,775 entries). `report.build` re-run 2026-07-16 00:03:
1349.3h / 9,023 speakers / 3 sources / 6 domains, 11/12 acceptance criteria PASS (only
`text_verified` fails, expected — see T1).

### T15 — addendum: full downstream chain confirmed drained, 2026-07-16
Verified live (not just claimed) via `pipe catalog verify` (17/17 PASS) and direct catalog
query: `asr_agreement`/`filters`/`tiers` all now sit at the `segments` ceiling
(1,241,610 rows each) — the `asr.agreement → filter.text → filter.acoustic → filter.decide
→ tier.assign` chain (interrupted mid-session 2026-07-14 by the `filter.decide` OOM, see
DECISIONS.md 2026-07-14) fully drained after that fix. `speaker.cluster` also re-ran:
speakers 11,679 → 14,330. `g2p` sits at 780,219/1,241,610 — this LOOKS like a lag against
`segments`, but is not one: g2p's real population is `filters.pass = TRUE` (also exactly
780,219), not all segments (most segments legitimately fail some filter gate and never need
g2p at all — see `pipeline/nodes/g2p.py`'s discovery SQL). **Correction 2026-07-17**: verified
live via `discover()` — g2p backlog is genuinely **0**, fully caught up. The "lag" framing in
the original addendum was a miscalculation (comparing against the wrong denominator), not a
real gap; no g2p work is outstanding. T15 moved to Done in full this session (2026-07-17) —
the DAG-drain work described above was already complete, this was purely a bookkeeping fix
(the Tier 3 list still had prima facie the entire investigation/postmortem sitting there as
if still open).

### T19. `calibrate.serve` — 'rejected' propagation fix + one-click Mandarin
flag button — done 2026-07-15
- **What**: found while implementing the Mandarin flag request — `record_decision('rejected',
  ...)` was recorded in `calibration_review` but never read by `manifest.py`'s eligibility
  join (`segments`/`asr_agreement`/`g2p`/`filters`/`tiers` only). A human "Reject" click had
  zero effect on what shipped in the manifest.
- **Done**:
  1. `record_decision()`: `decision == 'rejected'` now also directly upserts
     `tiers.tier='excluded'` (provenance `calibrate_reject`), mirroring the existing
     `'verified'`→`'gold'` direct write and its rationale (sidesteps `tier.assign`'s
     `provenance='tier_assign'`-scoped anti-join). Applies to every rejection, not just
     Mandarin-flagged ones.
  2. `pipe calibrate serve`: new one-click **Mandarin** button (`M` key) submits
     `decision='rejected', flag_reason='mandarin'` (`MANDARIN_FLAG_REASON` constant) — for
     segments that surface for QA but are actually non-HK-Cantonese. Both excludes (via the
     fix above) and records the reason in one click.
  3. `summary_stats()`'s `top_flag_reasons` leaderboard broadened to include `'rejected'`
     rows with a reason, not just `'flagged'`, so Mandarin rejections surface in triage.
  4. `'flagged'` (generic pipeline-bug report) unchanged — still non-exclusionary, free text.
  5. (2026-07-16 follow-up, same task) **Sample-options controls added to the browser UI**
     itself — a new "Sample:" control group in the topbar (tier / min-agreement / code-switch),
     the web equivalent of `pipe run calibrate.sample --tier/--min-agreement/--code-switch`.
     Scopes both the manual "↻ Refill" button and the auto-refill-on-empty-queue path (so a
     reviewer's focused session, e.g. tier=auto_gold + code-switch=only, doesn't get diluted
     by an unscoped auto top-up once they run dry). New `_parse_sample_options()` helper
     (shared by `/api/refill` POST body and `/api/next`'s query params) validates tier against
     `_VALID_QA_TIERS` and min_agreement as a float, returning a JSON 400 on bad input instead
     of silently sampling something unintended. Distinct from the existing batch/source/order
     controls, which only filter browsing of already-queued items, not what gets queued.
- **Also done same session**: deleted the two T16 backfill safety-net DB backups
  (`corpus.duckdb.pre_agreement_t16_backup` / `.pre_tier_t16_backup`, 8.6GB) — not
  git-tracked, T16 already verified and documented, no further use.
- **Tests**: 3 new in `tests/test_calibrate_node.py` (357/357 total). Sample-options controls
  verified via a live smoke test against a scratch catalog (page renders the new controls,
  scoped refill queues the correct tier/code-switch population, invalid tier/min-agreement
  return a 400 with a JSON error body) — no dedicated pytest suite exists for
  `calibrate_server.py`'s HTTP layer (it's an interactive tool, tested live per CLAUDE.md).
- **Not done**: no retroactive re-tiering of any segment already 'rejected' before this fix
  landed (none exist yet — T1 pilot QA, the main consumer of this UI, hasn't started).

### T18. Code-switching-aware export cut + QA oversampling — done 2026-07-15
- **What**: T16's distribution analysis found code-switched segments (`filters.english_ratio
  > 0`, 220,364 segments / 17.7% of the corpus) clear ASR-agreement thresholds far less
  often than pure-Cantonese segments (e.g. 18.8% vs 48.5% at agreement≥0.90) — a systematic
  AR-vs-CTC English-token transliteration divergence, not necessarily a quality signal.
  Owner decision (AskUserQuestion): keep ONE unified corpus (no physical fork), add
  on-demand tooling for training-side filtering + QA focus, with a **10x** QA oversampling
  multiplier (owner-specified) for code-switch segments.
- **Done**:
  1. `pipeline/nodes/manifest.py`: `--code-switch {only|exclude}` cut flag added to
     `manifest.build`/`manifest.export` (`discover()`/`build_manifest()`/
     `run_manifest_build()`/`run_manifest_export()`/`_export_tag()` all threaded through;
     `CODE_SWITCH_CONDITIONS` dict maps `only`→`english_ratio > 0`, `exclude`→`= 0`).
     Combinable with `--min-tier`/`--min-agreement`. 8 new tests in
     `tests/test_manifest_node.py`. Real exports produced: `manifest_codeswitch_only.jsonl`
     (84,770 entries / 226.6h / 3,692 speakers) and `manifest_codeswitch_exclude.jsonl`
     (522,005 / 1,122.7h / 8,728 speakers) — sums to the full 606,775-entry pool.
  2. `pipeline/nodes/calibrate.py`: `CODE_SWITCH_QA_MULTIPLIER = 10.0`;
     `recommended_sample_n(..., code_switch=True)` scopes population to
     `english_ratio > 0` AND multiplies the tier's base QA rate by 10x (capped at 100%);
     `discover()`/`run_calibrate_sample()` gained a matching `code_switch` param
     (`'only'`/`'exclude'`), wired into `pipe run calibrate.sample --code-switch
     {only|exclude}` and the `run-many` adapter. 8 new tests in `tests/test_calibrate_node.py`.
  3. CLI: both `manifest.build`/`manifest.export`/`calibrate.sample` subcommands expose
     `--code-switch`.
- **Result** (not yet acted on — no QA batch queued this session, left for the owner since
  it consumes real review time): recommended code-switch-scoped QA sample sizes —
  auto_gold 1,250 (15% of 8,332), silver 10,366 (40% of 25,907), **bronze 50,524 (100% —
  the 10x multiplier hits the rate cap exactly at bronze's 10% base rate, i.e.
  "review all of them," not realistically a near-term QA target as a full pass; a smaller
  pilot batch like the 2026-07-11 precedent's 300-per-tier is the practical next step).
- **Tests**: 354/354 passing (16 new: 8 manifest + 8 calibrate).
- **Not done**: no QA batch actually queued (deliberately left to the owner to trigger via
  `pipe run calibrate.sample --tier <t> --code-switch only --n <N>`).

### T16. Rebuild the `auto_gold` gate for the 2-model era — done 2026-07-15
- **What**: `tier.assign`'s `auto_gold` gate required `canto_ft_confidence > 0.8` — always
  `NULL` for new segments since canto_ft's 2026-07-13 retirement, failing closed. All 5
  steps completed same session: (1) normalization fix (done 2026-07-13, see Issue #20),
  (2) full-corpus `asr_agreement` backfill (1,241,610 ids, canto_ft excluded + normalized
  text, `scratchpad/backfill_agreement_t16.py`, 84.8s, `text_verified` preserved for all
  58 pre-existing gold rows), (3) distribution analysis (agreement × dnsmos crosstab +
  code-switch-split breakdown, presented to owner), (4) owner picked the "Balanced"
  bundle via AskUserQuestion: `AUTO_GOLD_AGREE_MIN` 0.95→**0.92**, confidence gate
  replaced with `AUTO_GOLD_DNSMOS_MIN=3.5` (new, `filters.dnsmos`), silver/bronze
  unchanged (0.85/0.70) — `pipeline/nodes/tier.py`'s `assign_tier()` signature changed
  `canto_ft_confidence` param → `dnsmos`, 13/13 tests updated+passing in
  `tests/test_tier_node.py`, (5) `tiers` re-derived corpus-wide
  (`scratchpad/backfill_tier_thresholds_t16.py`, 5.6s, 0 human-gold rows touched).
- **Result** (manifest-eligible pool, filters.pass=TRUE): `auto_gold` 73,252→**279,195**
  segments (151.9h→**640.9h**, +322%), `silver` 158,087 (333.9h), `bronze` 169,435
  (374.4h), `gold` unchanged at 58. Full pool 606,775 entries/1,349.3h/9,023 speakers
  (up from 590,410/1,317.0h — normalization alone recovered ~32h even before the gate
  change). `manifest.export`/`report.build` re-run (default + `--min-tier
  auto_gold/silver/bronze` cuts, each also copied to `metadata/DATASET_REPORT_<tier>.md`).
  `tests/test_catalog.py`'s `test_manifest_build_matches_expected_corpus_totals` baseline
  updated per its own docstring's "update only after an intentional, verified re-run" rule.
- **Provisional**: T1 pilot QA (still 0/~900 reviewed) has NOT yet validated this gate's
  real precision — owner explicitly chose to unblock now rather than wait, revisit the
  0.92/3.5 numbers once T1 ground truth exists.
- **Follow-up spun out as T18** (done same day, see T18 below): code-switching handling —
  segments with `english_ratio > 0` clear agreement thresholds far less often (e.g. 18.8%
  vs 48.5% pure-Cantonese at agreement≥0.90) since the two ASR backends diverge on
  English-token transliteration, not necessarily quality.

### T17. `filter.acoustic` GPU offload via onnxruntime-gpu — done 2026-07-14
- **What**: `filter.acoustic` (SNR+DNSMOS) was CPU-only and had hit a scaling wall —
  `--workers 4→8` doubled CPU usage (~18.8→~35.3 cores) for almost no throughput gain
  (~21→~21.6/s), while both RTX 4090s sat idle. Swapped in `onnxruntime-gpu` (system had
  only CPU `onnxruntime` installed) so DNSMOS ONNX inference runs on GPU.
- **How**: `uv pip uninstall onnxruntime && uv pip install onnxruntime-gpu`; new
  `--gpu 0,1` flag on `pipe run filter.acoustic` (comma-separated CUDA device ids,
  round-robinned across the worker pool; omitted = unchanged CPU-only path, so this is
  backward compatible). `LD_LIBRARY_PATH` for worker subprocesses points at torch's
  pip-bundled CUDA 13 runtime (no separate system CUDA toolkit needed). Code:
  `pipeline/nodes/filter.py` (`_build_capped_dnsmos`, `AcousticWorker`, `worker_main`,
  `run_filter_acoustic`) + `pipeline/cli.py`. Full detail + correctness verification
  (GPU vs CPU sig_mos/ovrl_mos exact match on 5 real segments, |Δ|=0.0) in
  `DECISIONS.md` 2026-07-14.
- **Result**: `--workers 8 --gpu 0,1` → ~115-122/s (~5.5× the CPU baseline). Tried
  `--workers 16 --gpu 0,1` — no further gain (~115/s, same ballpark), GPU util stayed
  low (10-25%) at both worker counts — the bottleneck past 8 workers is the supervisor's
  asyncio dispatch loop / IPC round-trip, not GPU or CPU compute. **8 workers is the
  practical ceiling for the current dispatch pattern.**
- **Follow-up not done**: no regression test yet for the `--gpu` code path (add once a
  default-on-GPU decision is made for future runs — currently opt-in only). If the
  asyncio dispatch loop is ever revisited for other worker-pool nodes, this is a second
  data point (after label_prosody-style nodes) that per-batch IPC overhead caps
  throughput around ~8 concurrent workers regardless of backend speed.

### T7. Drain the 2026-07-11 ingest round's downstream backlog (N3) — done 2026-07-12
`run_t7_chain.sh` (resumed #4) ran the full waterfall — `filter.decide` (44,026 decided,
32,834 passed) → `g2p` (32,834 converted, 100% accepted) → `speaker.embed` (44,026
GPU-computed, 0 legacy-reused, 417s) → `speaker.cluster` (whole-source recompute, 3
sources, 662,697 segments → 11,679 speakers, 6,117s) → `tier.assign` (44,084 tiered:
gold=58, auto_gold=4, silver=640, bronze=16,921, excluded=26,461). Completed
2026-07-12T14:22:39. See `metadata/logs/t7_chain_20260711.log`. **Note**: this run's
`speaker.cluster` pass predates T15's reingest admission (which finished 15:57, after
this chain completed) — it does NOT include any of the 578,889 re-admitted segments;
those still need their own `speaker.embed` pass before the next `speaker.cluster` run.
T6 (manifest re-export) is now unblocked.

### T8. Finish `conn=` injection on remaining nodes (Issue #5) — done 2026-07-07
Found already fully complete while investigating T14 (2026-07-12) — this entry was stale.
Per `docs/ORCHESTRATOR_PLAN.md` line 3: **23/23 call sites done**, `pipe run-many`
validated live at full backlog scale same day (`label.music`+`filter.acoustic`, then
`asr.transcribe`+`filter.acoustic`). All 23 registered in `RUN_MANY_ADAPTERS`
(`pipeline/cli.py`), regression-tested in `tests/test_run_many.py` (29 tests). No
remaining nodes need `conn=` injection.

### T2. Re-baseline `catalog verify` row_count checks (Issue N1) — done 2026-07-11
`pipeline/catalog/verify.py`'s `check_row_counts()` now does floor-only (or floor+ceiling
for the three tables that are 1:1-with-segments: `asr_agreement`/`filters`/`tiers`) checks
against live-queried 2026-07-11 baselines, replacing the old exact-match `EXPECTED` dict —
same pattern already established in `tests/test_catalog.py`'s `*_monotonic_growth` tests.
Verified: `pipe catalog verify` now shows 17/17 PASS (was 10/17 FAIL). See
`docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6 Issue N1 disposition.

### T3. Fix flaky snapshot test (Issue N2) — done 2026-07-11
`tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals` converted
from hardcoded `==` to tolerant floor/ceiling/tolerance-window assertions (count/n_speakers:
floor + generous ceiling; gold: floor only, expected to trend up; auto_gold/silver/bronze:
±1,000-row tolerance window, since they deplete as rows promote to gold). Landed in the
same batch as T2. Verified: full suite green (304 passed), including this test, while a
live `calibrate serve` review session was actively drifting `gold` in the background.

### T4. Port `report.build` node (Issue #3) — done 2026-07-11
New `pipeline/nodes/report.py`: `run_report_build(*, min_tier=None)` reuses
`manifest.py`'s `run_manifest_build()` to read the manifest-eligible pool LIVE from the
catalog on every call (never a stale file), computes all 12 CLAUDE.md Acceptance Criteria
(fixing a legacy bug where the old script silently never checked 2 of its 11 declared
thresholds), and writes `metadata/DATASET_REPORT.md`. `text_verified` and single-speaker
are reported honestly (not faked to pass) — see the node's module docstring. Registered as
`pipe run report.build` (`--min-tier` scoping, matching `manifest.build`/`manifest.export`'s
convention). `scripts/10_report.py` retired via `git rm` per its own documented condition —
`scripts/` is now empty. Live run against the real catalog: 458,844 entries / 1018.9h /
8,817 speakers, 10/11 criteria PASS (only `text_verified` fails, correctly — see T1).
CLAUDE.md/README.md updated to match. See `docs/archive/PIPELINE_REVIEW_2026-07-11.md` §6 Issue #3
disposition.

## 2026-07-19 — `docs/` folder second pass: retire fully-executed plans, fix stale content

Follow-up to the same day's earlier folder-hygiene pass. Went through every file in
`docs/` individually (owner sign-off per item via AskUserQuestion, same protocol as the
earlier pass).

- **Archived (moved to `docs/archive/`, status header added noting execution/supersession)**:
  `IO_OPTIMIZATION_PLAN.md` (Phase 0/1/3 executed via T15, Phase 2 re-scoped by owner,
  Phase 5 stays deferred), `G2P_MIGRATION_NOTE.md` (ToJyutping→canto-g2p migration long
  complete, referenced the retired `scripts/07_g2p.py`), `PIPELINE_REARCHITECTURE_PLAN.md`
  (upstream vision doc whose status header still claimed "§4 not started" — actually fully
  implemented, see `REARCHITECTURE_IMPLEMENTATION_PLAN.md`), and **`PIPELINE_SPEC.md`**
  (513 lines entirely structured around the retired 10-stage flat-script chain
  `01_discover.py`…`10_report.py`; per-node detail now lives in each
  `pipeline/nodes/*.py` module docstring per CLAUDE.md's own convention).
- **`docs/research/*.md` (10 files) + `FINDINGS_DRAMA_SCRIPTED_SOURCES.md`** moved to new
  `docs/archive/research/` — one-time 2026-06-13 source-research reports, zero references
  anywhere, content long absorbed into `sources/*.yaml`.
- **`ORCHESTRATOR_PLAN.md` slimmed** (same split pattern as `REARCHITECTURE_IMPLEMENTATION_PLAN.md`):
  kept status + "What's left"; the day-by-day 2026-07-06/07 implementation log and 22-call-site
  design detail moved to new `docs/archive/ORCHESTRATOR_PLAN_DESIGN_DETAIL.md`.
- **Stale content fixed in place** (docs kept live, factual drift corrected):
  `MANIFEST_SCHEMA.md` (example used retired ASR model names `simonl0909/whisper-large-v2-
  cantonese`/`openai/whisper-large-v3+zh` instead of `qwen3_asr`/`sense_voice`; `audio_path`
  constrained to a single `/mnt/Drive3/` prefix instead of the actual 3-way shard; claimed
  a "16 kHz mono 16-bit PCM WAV" master instead of the actual 48 kHz FLAC; jyutping
  `[WORD]` English-placeholder convention contradicted canto-hk-g2p's actual pass-through
  behavior; validation-script jyutping threshold was 0.80 instead of the Hard-Constraint-8
  0.95; retired `05_calibrate.py`/`09_manifest.py` stage-script references). `QUALITY_SPEC.md`
  (same `[WORD]`-placeholder and `10_report.py`/`06_filter.py` staleness). `KNOWN_ISSUES.md`
  (one dangling `PIPELINE_SPEC.md` pointer redirected to the live `pipeline/nodes/segment.py`).
  `LABEL_FRAMEWORK_SPEC.md` (§5/§6/§9/§10 described a `scripts/labels/` sub-package + flat
  `metadata/labels/<name>.jsonl` sidecar design that was never built that way — actual
  implementation is `pipeline/nodes/label_*.py` DAG nodes writing DuckDB `labels_*` tables;
  added an implementation-mapping note rather than rewriting the still-valid conceptual
  design, since the raw+bucket contract and SSOT-schema concept remain accurate).
- Fixed every cross-reference to a moved file across `CLAUDE.md`, `README.md`,
  `config/storage_layout.yaml`, `pipeline/catalog/schema.sql`, `pipeline/nodes/speaker.py`,
  `pipeline/cli.py`, `pending_task.md`, and other `docs/archive/*.md` files.
- `docs/` now holds 8 live files (down from 20 across `docs/` + `docs/research/`);
  `docs/archive/` holds 11 files + a `research/` subfolder.
- Full suite: 468 passed / 4 failed — the 4 failures are all `g2p`-related
  (`canto-hk-g2p` local editable install has an unreleased API change, "too many values to
  unpack"), traced to the sibling `canto-g2p` project's in-progress dev work, not caused by
  this doc-only pass (no pipeline logic files were touched beyond comments).

## 2026-07-20 — T31: 6 new source categories added; `evaluate` status confirmed as
non-gating (no source-level pre-approval gate built)

**Added 6 new source categories** to close domain-diversity gaps (87% of the generic
`youtube` raw rows had no `domain` tag; corpus diversity leaned almost entirely on
RTHK+podcast): `hktv` (HOY/ViuTV/TVB/NowTV), `radio` (D100/Commercial/Metro),
`audiobook` (有聲書/講故仔), `gov` (LegCo/ISD), `drama` (廣播劇), `edu` (HKMU/CUHK/HKU
lectures). Candidates researched via `weir chat agy-gemini` online search, written into
new `sources/{hktv,radio,audiobook,gov,drama,edu}_sources.yaml` (25 entries total, all
`status: "evaluate"`) by 6 parallel subagents. `pipeline/nodes/ingest_download.py`'s
`SOURCE_FILES` dict, `pipeline/cli.py`'s `--source` choices (now dynamic from
`SOURCE_FILES.keys()`, closing a pre-existing drift where `hktv` — already in
`docs/MANIFEST_SCHEMA.md`'s `SOURCE_ENUM` — was missing from the CLI), and
`config/storage_layout.py`'s `raw_path()` (simplified to `raw_root/source`, dropping the
requirement for a hand-added `raw_{source}` yaml key — that function had zero call sites,
free to simplify) were updated accordingly. `gov` (LegCo, 100+ unique speakers) and `edu`
are the highest-confidence candidates for the ≥100-unique-speakers acceptance criterion;
`drama` carries extra filter-yield risk (BGM/SFX under dialogue can suppress DNSMOS).

**Investigated and rejected: a source-level pre-approval gate.** While building this,
found that `discover_active_entries()` only excludes `skip`/`done`/`paused` — `evaluate`
entries are downloaded exactly like `active` ones (confirmed empirically: 3 `youtube` +
5 `podcast` currently-`evaluate` entries already have `raw_files` rows). Initially framed
this as a bug (deny-list should be an allow-list requiring `status == "active"`) and
proposed fixing it, then proposed an automated small-sample pipeline test-run as a
replacement for `docs/SOURCE_GUIDE.md`'s manual-listening evaluate step (owner does not
do manual per-source review, so a human-gated `evaluate → active` promotion was never
going to happen).

**Owner rejected both fixes, correctly** — neither is needed. `lang_screen.auto` already
runs on every raw file immediately after download, before `segment.diarize`, and skips
the (expensive, GPU) diarization step entirely for raw files it decisively classifies as
Mandarin-dominant. `pregate.snr` already runs before `asr.transcribe` and skips segments
with poor DNSMOS/SNR before spending (expensive, GPU) ASR time on them. Both are
automatic, per-file, source-blind — they already provide exactly the "cheap check before
expensive GPU work" protection a source-level gate would add, just one layer lower and
without needing any new node. The only marginal cost of `evaluate` not gating downloads
is bandwidth/disk on content later auto-rejected by these gates — cheap, and this rig has
hundreds of GB free across all 3 drives.

**Conclusion — `status: evaluate` vs `active` is provenance metadata, not a download
gate.** Left `discover_active_entries()` unchanged (deny-list, not allow-list). Corrected
`CLAUDE.md`'s Data Sources section and `docs/SOURCE_GUIDE.md`'s Step 1 + new-categories
note (both previously implied `evaluate` blocks/requires manual listening before
download — now state plainly that it doesn't and none is needed). Do not re-propose a
source-level pre-approval mechanism without first checking whether `lang_screen.auto` /
`pregate.snr` already cover the concern — they almost certainly do.

## 2026-07-21 — Pause-token P0/P1: `align.chars` node built + GPU-optimized, bucket
thresholds frozen (handoff from `canto-tts/docs/PAUSE_TOKEN_CALIBRATION_HANDOFF.md`)

**Context**: `canto-tts` has `<pause-short>`/`<pause-long>` tokens already in its vocab
(engine side ready, see the handoff doc), waiting on this pipeline to produce the actual
data. Full plan: `docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md` (P0–P5). This entry covers P0
(forced alignment) and P1 (calibration) — both now done; P2 (`pause.plan` reconciliation
node) is next.

**P0 — new node `align.chars`** (`pipeline/nodes/align.py`, new `alignments` table):
char-level forced alignment via `Qwen/Qwen3-ForcedAligner-0.6B-hf`, scoped to gold+auto_gold
(279,348 segments, 100% coverage, 0 errors). Required first because the plan's own §0
measurement found VAD-gap-count only lines up with punctuation-count 12.2% of the time —
sequence-matching gaps to punctuation is not viable, forced alignment is the only way to
get a trustworthy per-character timestamp.

**Isolated venv required**: Qwen3-ForcedAligner needs an unreleased transformers dev build
(pinned commit `29985e67cccdddef7e336d7e53840500359d30a3`), which is binary-incompatible
with `qwen_asr` (asr.transcribe's active backend, pinned to `transformers==4.57.6` with a
decorator-signature dependency the dev build breaks). Cannot coexist in one interpreter —
`align.chars`'s worker subprocess runs from a second dedicated venv, `.venv_align/`, spawned
from (not merged into) the shared `.venv`. Full install recipe in `align.py`'s module
docstring. The shared `.venv` was verified untouched (`transformers==4.57.6` intact,
`asr.transcribe` unaffected) after this work.

**GPU utilization fix (same day, post-P0)**: the first full run hit only 28-32% GPU
utilization at ~41 rows/s combined (2× RTX 4090). Root cause, found by direct
investigation, was two stacked bugs: (1) `forward_batch()` looped a single-item forward
call per row instead of using the aligner's genuinely-batched API (confirmed via direct
test: `prepare_forced_aligner_inputs()` accepts list inputs and produces one padded batch
tensor for a single `model()` call); (2) `worker_main()` decoded a whole batch, then ran
GPU inference, fully serially, with the supervisor also holding its device-pool slot for
the full send+receive round-trip (no prefetch). Fixed by porting `asr.py`'s exact 3-stage
producer-consumer pattern (decode-thread/GPU-thread overlap) plus double-buffered dispatch,
and raising default `batch_size` 16→96 to use the previously-idle VRAM headroom (2.6-4.5GB
of 24GB was in use; now runs 19-22GB). Result: ~87-94 rows/s sustained in production (the
full backlog run: 242,720 segments in 2,782s = 87.3/s), a ~2.1-2.3× improvement. `torch.compile`
was tested and rejected — 33% faster per-forward once warmed, but the corpus's continuously
varying segment duration (3-20s) triggers a ~35-40s recompile on nearly every batch shape, so
it would be a net loss in production, not a win. Correctness of the batching change was
independently verified twice (byte-exact character reconstruction vs. `best_text` on real
rows, monotonic in-range timestamps, no padding/batch-index leakage) before trusting it for
the full 279k-row run.

**P1 — punctuation-acoustic calibration** (`docs/PAUSE_CALIBRATION_REPORT.md`,
`metadata/labels/pause_calibration.json`): walked all 646,001 fully-flanked mid-sentence
punctuation instances (，。？！、；：) against `alignments.chars`, full scope, no sampling
needed (completed in ~10s). Key findings: 29.3% of mid-sentence punctuation has no
measurable acoustic pause (Δt<80ms, i.e. qwen3_asr's LM hallucinating punctuation with zero
acoustic basis — worst for `！` 56%/`？` 46%, least for `；` 12%/`。` 17%); marks differ in a
prosodically sensible order (。>；>，>？/、>：>！ by mean Δt); the earlier §0 all-gaps VAD
prior (p90=0.26s) undercounted vs. this punctuation-anchored measurement (p90=0.48s
pooled) because it diluted punctuation pauses with shorter non-punctuation gaps; segment-final
("trailing") punctuation measures systematically shorter (。: p50 0.40s mid-segment vs 0.16s
trailing) because `segment.vad_cut` already trimmed the true post-utterance silence before
the segment master was written; the independent VAD-gap cross-check came back weak (5.8%
overall match) — treated as a non-validating, independent signal, not used to adjust the
aligner-based numbers.

**Owner decision (P1 human gate, frozen — see `pause_calibration.json`'s `owner_decisions`
block for full rationale)**:
1. **Uniform (pooled) thresholds across all 7 marks**, not per-mark — rejected per-mark
   because the punctuation mark itself is preserved in `text_pause` (token inserted after
   the mark, mark identity already visible to the model), so the token's job is to convey
   an absolute acoustic-duration category, not a mark-relative one; per-mark would also
   require 14 frozen constants instead of 2, and `；`'s thin sample (n=1,025) would get its
   own low-confidence threshold instead of borrowing the pooled distribution's power.
2. **no_pause cutoff = 0.08s**, **long cutoff = 0.35s** (the plan's original industry-prior
   numbers, confirmed by the real distribution: no_pause 29.3% / short 43.8% / long
   26.9% — a workable three-way split, not the degenerate short-only case the earlier
   cruder VAD prior worried about).
3. **Trailing-tail punctuation gets no verdict and no `<pause-*>` token at all** — no
   reliable acoustic pause survives `vad_cut`'s trim for it to anchor to.
4. **No separate canto-tts sign-off round required** — owner decision stands alone as the
   P1 gate. `pause_calibration.json` is the authoritative file canto-tts should
   pin/copy into `core/control_schema.py`'s comment.

**Threshold values are now frozen per the plan's own rule ("凍結咗就永不再郁") — do not
change `pause_calibration.json`'s `bucket_rule` without a new explicit owner decision.**

**P2 — `pause.plan` node built and run over the full scope** (same day, 2026-07-21):
`pipeline/nodes/pause_plan.py` (new `pause_plan` table) re-walks `best_text` vs
`alignments.chars` per segment (same algorithm as the P1 report) and applies the frozen
`bucket_rule` to every mid-sentence punctuation mark, writing `{offset, mark, kind,
delta_t, verdict}` per event plus per-row `n_no_pause`/`n_short`/`n_long` counts.
100% coverage (279,348/279,348), 646,001 `normal`-kind events (matches the P1 report's
n exactly), 8,869 segments (3.2%, matches the report exactly) marked `unalignable: true`
(char-walk didn't fully consume `alignments.chars` — written with `plan: []`, never
silently retried, same precedent as `g2p.py`).

**Reconciled a ~2-point discrepancy vs the P1 report's published percentages** (report:
no_pause 29.3%/short 43.8%; live `pause_plan` table: no_pause 27.24%/short 45.88%; long
bucket matches almost exactly, 26.89% vs 26.9%). Root cause confirmed by direct repro, not
a threshold or node bug: aligner timestamps are exact multiples of the 0.04s frame stride,
so many genuine "exactly 2 frames" (0.08s) gaps hit IEEE-754 float subtraction noise —
e.g. `0.32 - 0.24 == 0.07999999999999999` in Python, which tests `< 0.08` as **True**
(wrongly `no_pause`) if compared before rounding, vs. `False` (correctly `short`) once
rounded to 4dp first. `pause_plan.py` rounds `delta_t` to 4 decimals BEFORE calling
`_verdict()` (the numerically correct order, verified: `repr()` of raw
`chars[i].start - chars[i-1].end` for several real cases shows exactly this
`0.0799999999999999x` pattern); the P1 report's earlier ad-hoc analysis script most likely
compared the raw unrounded float, inconsistently misclassifying a subset of true-0.08s
gaps. Independently re-verified via two paths (fresh in-process recompute bypassing the
persisted table entirely, and a from-scratch reimplementation written only from the module
docstring) — both reproduce the *live table's* 27.24%/45.88%/26.89% split, confirming the
table's numbers (not the report's) are the correct, reproducible ones going forward.
**Does not affect the frozen threshold values** (0.08s/0.35s unchanged) and does not
change the P1 conclusion — the three-way split (no_pause ~27% / short ~46% / long ~27%)
is still healthy, not a short-only degenerate case. `docs/PAUSE_CALIBRATION_REPORT.md` and
`pause_calibration.json`'s reference stats are left as originally published (historical
record of the P1 gate's own numbers); this note is the reconciliation for anyone who
diffs the report against the live `pause_plan` table and wonders why they don't match
exactly.

Next: P3 — extend `label.store`/`manifest.export` with a `text_pause` field (original
punctuation preserved + `<pause-*>` token inserted after `short`/`long` verdicts, `no_pause`
mid-sentence marks stripped, `trailing_tail` marks untouched/no token) and a `punct_audit`
summary field, per the plan's P3 section.

**P3 — `label.store` + `manifest.export` extended with additive pause-token fields**
(same day, 2026-07-21): both nodes LEFT JOIN `pause_plan` (`provenance='pause_plan'`), so
the new fields are populated only for the gold/auto_gold scope P0–P2 covered and OMITTED
(not null) for silver/bronze — no schema change to those tiers' output.
- `manifest.py`: new `build_text_pause(text, plan)` walks `text` once, inserting
  `<pause-short>`/`<pause-long>` right after marks verdicted `short`/`long`, stripping
  marks verdicted `no_pause`, leaving `trailing_tail`/`leading_tail` marks (no verdict)
  untouched. Canonical `text` is never mutated — `text_pause` is a fresh derived string.
  Defensive against text/plan drift (e.g. a gold segment's `best_text` edited by
  `calibrate serve` *after* the P0 alignment that produced `plan` ran): any plan event
  whose recorded `mark` no longer matches the character at its `offset` is skipped, so a
  stale plan can only under-annotate, never corrupt output. `manifest.jsonl` entries also
  gain `punct_audit: {n_punct, n_no_pause, n_short, n_long}`, copied straight from
  `pause_plan`'s own precomputed columns — an `unalignable` row still gets all-zero counts
  (informative, not omitted, same "empty is informative" precedent as `labels_prosody`
  gaps).
- `label_store.py`: `control.pause` gains `plan`/`calibration_version`/`unalignable` keys
  (the last only when true) alongside the pre-existing VAD-gap `gaps`/`total_sec` keys —
  independent sub-fields, a segment can have either, both, or neither. `calibration_version`
  here is `pause_plan.calibration_version` (the frozen `pause_calibration.json`'s version),
  a DIFFERENT value from `labels.jsonl`'s top-level `calibration_version`
  (`label_calibrate.py`'s rate/pitch constants) — documented explicitly in the module
  docstring to avoid conflating the two.
- Verified against the real catalog (not just synthetic unit tests): sampled 2,000
  auto_gold manifest entries via `run_manifest_build(min_tier='auto_gold', limit=2000)` —
  all 2,000 carried `text_pause`/`punct_audit`; spot-checked 5 by hand (no_pause commas
  correctly stripped, short/long tokens correctly placed, trailing `。` correctly left
  alone, `unalignable` segments correctly left as an exact `text` copy with all-zero
  counts) and cross-checked the same 5 ids' `label_store.py` output independently —
  `plan`/verdicts matched exactly between both code paths, as expected since both read the
  same `pause_plan` rows.
- 12 new unit tests added (`tests/test_manifest_node.py`: `build_text_pause` + `build_entry`
  pause-field cases; `tests/test_label_store_node.py`: `build_label_rows` pause-plan cases,
  new `scratch_conn` DuckDB fixture matching `test_manifest_node.py`'s pattern). Full suite:
  494 passed, 2 pre-existing failures confirmed unrelated (verified via `git stash` —
  both fail identically on the pre-P3 tree): `test_manifest_build_matches_expected_corpus_totals`
  (baseline-count drift, 594010 vs live 594006, natural catalog drift) and
  `test_candidate_preview_unambiguous_text_returns_empty_list` (canto-hk-g2p
  `candidate_preview` behaviour, unrelated to this work).

Next: P4 — extend `pipe calibrate serve` with a pause-preview mode (gap/punctuation
timeline + rendered `text_pause` + playback) and human-listen QC on ≥30 segments, per the
plan's P4 section. QC gate: if it fails, the only permitted way back is reopening P1's
bucket thresholds (a new owner decision) — not a P2/P3 code fix.

**P4 (tooling) — `pipe calibrate serve` gets a "Pause QC" mode; the ≥30-segment human
listen itself is still outstanding** (2026-07-22)

Owner design decisions before building (asked via AskUserQuestion): ① QC verdicts recorded
in a new DuckDB table, not folded into `flag_reason` free text or kept off-catalog; ② QC
sample scoped to `gold`-tier segments only (not `auto_gold`) — text itself is already
human-verified there, so a perceived-vs-plan mismatch can only mean the pause token is
wrong, never confounded by unverified ASR text; ③ the pause-preview toggle hangs off the
existing text-verify review card (shared meta/player/waveform) rather than a fully separate
tool.

- New table `pause_qc_review` (`schema.sql`): one row per punctuation event judged,
  PK `(id, punct_offset)`. Column is `punct_offset`, not `offset` — verified by hand that
  `CREATE TABLE t (offset INTEGER)` fails to parse in DuckDB (`offset` is a grammar
  keyword, collides with `LIMIT n OFFSET m`). `punct_offset = -1` is a reserved sentinel for
  "reviewer skipped this whole segment" (unclear audio, etc.) — excluded from
  `pause_qc_report()`'s match-rate aggregation but still counts as "already seen" so the
  segment isn't resurfaced.
- `pause_plan.py`: `compute_pause_plan()` gained an opt-in `include_timestamps=False`
  kwarg — when `True`, each entry also carries `t_start`/`t_end` (the same flanking
  `alignments.chars` boundaries `delta_t` is derived from). Purely additive; the corpus-wide
  `pause.plan` node (`pause_plan_one`/`run_pause_plan`) never passes it, so the stored
  `pause_plan.plan` shape (and P3's `text_pause`/`punct_audit` consumers) is untouched — no
  reprocess needed. `calibrate.py`'s new `pause_preview()` is the only caller, and it
  computes fresh per request from `alignments.chars`/`asr_agreement.best_text` rather than
  reading the stored `pause_plan` table (which deliberately never carries timestamps).
- `calibrate.py` gains a second, independent review flow (own section, below
  `run_calibrate_progress`): `pause_preview()` (live per-segment plan+timestamps+
  `text_pause`, any tier — powers the plain "Pause preview" toggle), `get_pause_qc_item()`
  (merges segment/audio fields + preview + prior review, for the QC queue),
  `pause_qc_next()` (gold-tier, has an alignable `pause_plan` row with ≥1 punctuation event,
  not yet in `pause_qc_review`), `record_pause_qc()`/`record_pause_qc_skip()` (write
  straight to the catalog — **no offline buffer**, unlike the text-verify flow, since a
  ~30-segment QC session is short and interactive, not a backlog review that needs to
  coexist with multi-hour batch jobs holding the writer lock), `pause_qc_report()` (the QC
  gate's pass/fail signal: per plan-verdict bucket, `perceived_verdict == plan_verdict`
  match rate + `position_ok` rate — one 3-way perceived-verdict comparison covers checks
  ②short/long-distinguishable and ③no_pause-correctness from the plan's P4 spec at once,
  ①position is a separate boolean axis).
- `calibrate_server.py`: `GET /api/pause_preview?id=` (any tier, read-only, powers the
  toggle in the normal review card); `GET /api/pause_qc/{next,item,report}` +
  `POST /api/pause_qc/submit` (`{id, events: [...]}` or `{id, skip: true}`) for the
  dedicated QC mode. `GET /api/audio` gained a fallback query (`tiers.tier='gold'`) since
  Pause QC items never pass through `calibration_review` (gold segments are already
  `decision='verified'` there) — keeps the endpoint scoped to a legitimate review context
  rather than becoming an arbitrary-id audio server. UI: a `#modeTabs` pair ("Text Verify" /
  "Pause QC") switches the shared review card between the existing `#textVerifyPanel` and a
  new `#pauseQcPanel` (per-punctuation-event rows: mark, Δt, plan verdict badge, a seek
  button that jumps to `t_start − 0.3s`, three perceived-verdict buttons, a position-OK
  checkbox); `drawWaveform()` gained optional colour-coded marker overlays (grey/amber/
  orange for no_pause/short/long) shared by both the toggle and QC mode. Keyboard shortcuts
  are gated to `mode==='verify'` (Space still works in both) so Pause QC's per-event
  buttons aren't accidentally triggered by the text-verify letter shortcuts.
- New CLI: `pipe calibrate pause-qc-report` (read-only wrapper around `pause_qc_report()`).
- Verified: 20 new unit tests (`tests/test_pause_plan_node.py` for
  `compute_pause_plan(..., include_timestamps=...)`; `tests/test_calibrate_node.py` for the
  full Pause QC function set, incl. gold/non-gold/unalignable/zero-punct/already-reviewed
  `pause_qc_next()` scoping and `pause_qc_report()`'s match/position-ok aggregation). Full
  suite: 517 passed, same 2 pre-existing unrelated failures as P3's entry above (confirmed
  unchanged). Live-catalog checks: `pipe catalog verify` passes cleanly against the
  production `corpus.duckdb` after the schema addition (17/17 checks); 153 gold-tier
  segments are currently Pause-QC-eligible (`unalignable=FALSE AND n_punct>0`), well over
  the plan's ≥30 target.

Next: the actual P4 human-listen QC session (≥30 of the 153 eligible gold segments, via
`pipe calibrate serve`'s new "Pause QC" tab) is still the owner's to do — the tooling above
only makes it possible. Once judged, `pipe calibrate pause-qc-report` gives the pass/fail
read for the QC gate. Then P5 (handoff to canto-tts).

## 2026-07-22 — Pause calibration v2: QC-driven cutoff recalibration (no_pause 0.08→0.16, long 0.35→0.48)

**Context**: owner ran the P4 human Pause-QC session (`pipe calibrate serve` → "Pause QC"
tab): 29 gold-tier segments reviewed (1 skipped), 71 punctuation events judged. Aggregate
via `pipe calibrate pause-qc-report`:

```
plan_verdict   n   match_rate  position_ok_rate
no_pause      23      100%         100%
short         37      70.3%        100%
long          11      63.6%        100%
```

`position_ok_rate` (check ①, token position) was 100% throughout — no issue there. The
`no_pause` bucket (check ③, "is a stripped mark really pause-free?") was a clean 100%
match — the strip-the-mark behaviour in `manifest.py:build_text_pause()` is fully
validated and untouched by this change. The problem was isolated to check ②
(short/long perceptual separation), and turned out **not to be random noise** — a
delta_t-binned confusion matrix (queried directly from `pause_qc_review` joined against
`pause_plan.plan`) showed the mismatches concentrated almost entirely at the two v1 cut
points themselves:

```
no_pause/short boundary (v1 cutoff = 0.08s):
  delta_t=0.08  n=11  match=18%   <- exactly at the v1 cutoff; 9/11 perceived no_pause
  delta_t=0.16  n=8   match=88%
  delta_t=0.24  n=7   match=100%
  delta_t=0.32  n=11  match=91%

short/long boundary (v1 cutoff = 0.35s):
  delta_t=0.40  n=5   match=40%   <- just above the v1 cutoff; 3/5 perceived short
  delta_t=0.48  n=4   match=75%
  delta_t=0.64  n=1   match=100%
  delta_t=0.72  n=1   match=100%
```

Both v1 thresholds sat inside a perceptual dead zone: values right at 0.08s mostly sound
like no pause at all, and values just past 0.35s mostly still sound like a short pause,
not a long one. Match rate only stabilizes once delta_t reaches ~0.16s / ~0.48s.

**Decision**: bumped `metadata/labels/pause_calibration.json` to
`version: "2026-07-22-9b73455-v2"` (previous: `2026-07-21-9b73455-v1`, values preserved
in that field's own audit trail plus here): `2_no_pause_cutoff_sec` 0.08 → **0.16**,
`3_long_cutoff_sec` 0.35 → **0.48** — both raised to the nearest point on the aligner's
native 0.04s frame grid with directly-observed good match_rate in the QC sample.
`owner_decisions.1`'s uniform-across-marks rationale is unaffected — only the two shared
cut points moved. `owner_decisions.6_p4_qc_recalibration` and the new
`p4_qc_recalibration_evidence` section in the JSON carry the same numbers for future
audit. **Caveat, stated in the file itself**: n=71 is a QC spot-check sample, not a full
recalibration corpus (v1 came from 646,001 pooled points) — the 0.08–0.16s and
0.35–0.48s bands were not densely sampled, so these are the best defensible grid points
given the evidence, not a precisely-fitted boundary. Re-open if a larger QC pass says
otherwise.

**Code fallout, verified**: `pause_plan.py`'s `_NO_PAUSE_CUTOFF`/`_LONG_CUTOFF` load from
the JSON at import time, so `_verdict()` picks up the new cutoffs automatically — no code
change needed. `tests/test_calibrate_node.py`'s `_PAUSE_CHARS` fixture (used by
`test_pause_preview_computes_plan_with_timestamps_and_text_pause` and friends) had its
gap timings tied to the *old* thresholds (0.10s/0.40s gaps); retimed to 0.20s/0.60s gaps
so the test still demonstrates one genuine short + one genuine long verdict under v2.
Full targeted suite (`test_pause_plan_node.py` + `test_calibrate_node.py` +
`test_manifest_node.py`): 143 passed.

**Not yet done — deliberately out of scope this round**: the corpus-wide `pause_plan`
reprocess. Per `pause_plan.py`'s own module docstring, bumping `calibration_version`
alone does **not** retroactively recompute the ~270k already-computed `pause_plan` rows
(discovery anti-joins on `provenance='pause_plan'` row-existence, not on
`calibration_version`) — they still carry `calibration_version: "...v1"` and v1-derived
verdicts/tokens until a manual one-time provenance reset + rerun:

```sql
UPDATE pause_plan SET provenance = 'pause_plan_stale_v1'
WHERE calibration_version = '2026-07-21-9b73455-v1';
```
followed by `pipe run pause.plan` (or `pipe run-many`) to repopulate under v2, then a
fresh `manifest.export`/`label.store` pass so downstream `text_pause`/`punct_audit`
reflect the new buckets. This touches every gold/auto_gold segment and any manifest/label
export already taken from this corpus, so it's held for an explicit owner go-ahead rather
than run automatically alongside the calibration-file edit.

**Update, same day**: owner gave the go-ahead. Reprocess executed:
1. `UPDATE pause_plan SET provenance='pause_plan_stale_v1' WHERE calibration_version='2026-07-21-9b73455-v1'` — all 279,348 rows retagged.
2. `pipe run pause.plan` — 279,348 recomputed in 13s (20.9k/s), unalignable rate unchanged at 3.2% (8,869), all rows now `calibration_version="2026-07-22-9b73455-v2"`, 0 stale rows left (upsert replaced in place). Verdict totals shifted as expected: `n_no_pause` 175,946 → 241,008, `n_short` 296,370 → 309,158, `n_long` 173,685 → 95,835 (sum stays 646,001 both times — same underlying flanked-punctuation population, just rebucketed).
3. `pipe run manifest.build` + `pipe run manifest.export` — 594,006 entries, 1328.6h, 8,682 speakers (unchanged from pre-recalibration baseline — recalibration only changes `text_pause`/`punct_audit` field *contents*, not manifest membership). `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl` rewritten.
4. `pipe run label.store` — 1,241,586 rows written (`with_pause_plan=279,341`), `metadata/labels.jsonl` rewritten.
5. Verified: full test suite 517 passed / 2 pre-existing unrelated failures (same as before this change — `test_manifest_build_matches_expected_corpus_totals` baseline drift, `test_candidate_preview_unambiguous_text_returns_empty_list` g2p dictionary drift, neither touches pause logic). `pipe catalog verify` — all 17 checks PASSED against the live production catalog after the reprocess. Spot-checked segment `63ec9c14a570` in the freshly exported `manifest.jsonl`: `punct_audit` unchanged for this particular segment (its delta_t values, 0.24s/0.32s, sit in the `short` bucket under both v1 and v2 — this one just didn't straddle either moved cutoff), confirming the reprocess ran without corrupting already-correct entries.

P4 is now fully done end-to-end: tooling, human QC, recalibration, and full corpus + manifest + label reprocess under the frozen v2 thresholds. Next: P5 (handoff to canto-tts).

---

## 2026-07-22 — canto-hk-g2p 2.1.0 → 2.3.0: segmentation-shadow pruning fix, corpus-wide g2p reprocess

**Decision**: Reinstall `canto-hk-g2p` v2.3.0 (`uv pip install -e ~/Documents/canto-g2p`,
refreshing dist-info from stale 2.1.0 metadata) and corpus-wide reprocess the `g2p` table,
unlike the deferred-to-`pending_task.md` handling of the v1.7.0/v2.1.0 upgrades — this one
is a real content fix, not a metadata-only bump.

**What changed upstream (canto-g2p v2.3.0, 2026-07-21, commit `d006b75`)**: `segment.rs`'s
greedy leftmost-longest segmenter had 73.4% of its multi-char dict entries (81,944/111,596)
be purely-compositional (reading == char-by-char concatenation, e.g. 我瞓/早瞓/未瞓/要瞓).
These could greedily consume a prefix and shadow a real compound starting mid-match — e.g.
`我瞓覺先` matched 我+瞓 first, orphaning `覺` into ambiguous ranked fallback (`gok3`
"to feel") instead of the correct `瞓覺`-compound reading (`gaau3` "to sleep") — this is
the exact 瞓覺 bug flagged against canto-tts training data in an earlier session. v2.3.0
prunes these entries, each verified per-entry (not assumed) via a fixed-point re-segmentation
check that `Pipeline.convert()` stays byte-identical for every input the entry doesn't
actually disambiguate. `word.bin` shrank 141,835 → 61,729 entries.

**Effect on this node** (`pipeline/nodes/g2p.py`, docstring updated in place):
1. `jyutping`/`jyutping_cs` are unchanged for the vast majority of text (finer
   per-character tokens space-join to the same string the coarser word-level token used
   to produce) — except for the narrow set of previously-shadowed compounds (瞓覺-family
   confirmed fixed; unknown how many other compounds were silently affected corpus-wide),
   where the resolved reading is now genuinely correct instead of wrong.
2. `candidate_preview()` (calibrate UI) now surfaces per-character polyphone ambiguity for
   common words that used to resolve silently as one dict entry (e.g. 心臟病, 香港, 教訓)
   — the tool doing its job more thoroughly post-pruning, not a regression.

**Code fallout**: `tests/test_g2p_node.py::test_candidate_preview_unambiguous_text_returns_empty_list`
was already failing pre-upgrade (canto-g2p's editable install rebuilds its `.so` straight
from `~/Documents/canto-g2p` source at HEAD, so the compiled extension had silently already
picked up v2.3.0 behaviour before today's `dist-info` metadata refresh) — its `心臟病中風`
fixture no longer qualifies as unambiguous, swapped for `早晨` (still a single
certain-confidence dict entry). Added
`test_candidate_preview_segmentation_shadow_fix_v2_3_0` as an explicit regression guard on
`我瞓覺先` → `ngo5 fan3 gaau3 sin1`.

**Corpus-wide reprocess executed**:
1. `UPDATE g2p SET provenance='g2p_node_stale_v2.1.0' WHERE provenance='g2p_node'` — 768,663
   rows retagged (a 5,000-row throughput test ran first and is included in this count, no
   correctness issue — those rows were simply reprocessed twice, both times under v2.3.0).
2. `pipe run g2p` — 737,375 rows reconverted in 318s (~2,320/s), 737,347 accepted (99.996%,
   unchanged accept rate — the phonological-inventory validity gate is unaffected by
   segmentation-boundary changes since it only inspects `jyutping`'s own token shapes, and
   those tokens' readings didn't change).
3. `pipe run manifest.build` + `pipe run manifest.export` — 594,006 entries / 1328.6h /
   8,682 speakers, **unchanged** from pre-upgrade (gold=188, auto_gold=274,674,
   silver=152,900, bronze=166,244) — expected, since the g2p fix changes text content, not
   `valid_fraction`-gate eligibility, for the near-totality of affected segments.
   `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl` rewritten. `label.store` NOT rerun —
   `pipeline/nodes/label_store.py` has no dependency on the `g2p` table.
4. Verified: `tests/test_g2p_node.py` 27/27 passed. Full suite: 519 passed / 1 pre-existing
   unrelated failure (`test_manifest_build_matches_expected_corpus_totals`, stale baseline —
   already tracked in `pending_task.md`, unrelated to g2p). `pipe catalog verify` — 17/17
   PASSED against the live production catalog. Spot-checked 10/10 sampled segments
   containing `瞓覺` in `asr_agreement.best_text` (885 total in corpus) — all 10 now resolve
   `fan3 gaau3` correctly in the freshly reprocessed `g2p.jyutping`.

**Current tier audio-hour distribution** (manifest-eligible pool, `filters.pass=TRUE` AND
`g2p.valid_fraction>=0.80` AND non-empty jyutping — same join `manifest.build` uses):

| tier | segments | hours | % of eligible pool |
|------|---------:|------:|--------------------:|
| gold | 188 | 0.4 | 0.0% |
| auto_gold | 274,674 | 633.6 | 36.9% |
| silver | 152,900 | 325.6 | 19.0% |
| bronze | 166,244 | 369.0 | 21.5% |
| **eligible total** | **594,006** | **1,328.6** | **100%** |
| excluded (reference, not manifest-eligible) | 169,341 | 388.4 | — |

Well clear of the ≥100h/≥100-speaker acceptance floor (8,682 unique speakers). `gold`
(human-verified) remains a tiny fraction (0.4h) — P4's calibrate-serve QC pass was a
29-segment spot-check, not a bulk verification run; growing `gold` requires more
`pipe calibrate serve` sessions, tracked separately, not part of this g2p change.

## 2026-07-23 — P5 (pause-token handoff to canto-tts) found already self-served; T1 reclassified from Tier 1 blocker to ongoing

**P5 status**: `docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md` §5 tracked P5 ("handoff to
canto-tts") as not-started. Investigation found it was already effectively complete —
just not via a formal handoff step. `~/Documents/canto-tts/scripts/convert_corpus_to_moss.py`
(dated 2026-07-23) reads `metadata/train.jsonl`/`val.jsonl` directly off this repo's
filesystem path (sibling repo) and consumes `text_pause` via its own `--insert-pause-tokens`
flag. `~/Documents/canto-tts/core/control_schema.py`'s recorded `calibration_version`/
`git_rev` (`2026-07-22-9b73455-v2` / `9b73455`) matches `metadata/labels/pause_calibration.json`'s
actual `version`/`git_rev` fields exactly — no drift. `data/v7_pause_gold_full/` (canto-tts
side) shows the conversion already ran: 628.6h train (272,238 records, auto_gold+gold) /
5.4h val, pause-marker alignment 99.96% (272,122/272,238), 0% OOV; GPU encode was in
progress at time of writing. Updated `docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md`'s status
header, P5 section, and TL;DR to reflect this.

**"Gap found" — retracted same day**: initially flagged the plan's §0 finding
(`segment.vad_cut`'s 300ms silence-based segment boundary supposedly makes long pauses
structurally rare *within* a segment, citing §0's within-segment VAD-gap distribution
p50=0.23s/p90=0.26s) as an unrelayed risk to canto-tts. **This was wrong** — verified
directly against the actual `pause_plan` table and canto-tts's already-encoded training
data before writing anything into canto-tts: `pause_plan` has 95,835 `long`-verdict
events out of 646,001 classified mid-sentence marks (14.8%), present in 77,220/279,348
segments (27.6%); canto-tts's `data/v7_pause_gold_full/v7_pause_train.jsonl` (encoded
2026-07-23) contains 189,432 `<pause-long>` tokens against 607,162 `<pause-short>`
(23.8% of the short+long total) — a healthy, usable sample, not near-zero. The error:
§0's VAD-gap number measures Silero VAD's own silence detection, which is a *different*
quantity from the forced-aligner's per-character Δt that `pause_plan` actually buckets
on — §0 itself explains why VAD-gap counting was abandoned (only 12.2% VAD-gap/
punctuation correspondence) in favor of forced alignment; its VAD-gap stat was never a
claim about the final calibrated data, only about why the original (VAD-gap-based)
approach had to be replaced. Conflating the two led to a false "structural starvation"
claim. `docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md` §0 now carries a correction note; nothing
needs to be relayed to canto-tts on this point.

**T1 reclassified**: owner decision — Pilot QA batch review (`pending_task.md` T1) is no
longer a Tier 1 data-trust-critical blocker. It remains valuable (only path to grow `gold`
tier beyond the 29-segment spot-check, only way to validate tier thresholds against human
judgment) but is not a hard requirement and nothing else is gated on it. Moved to a new
"🔵 Ongoing — owner-paced, not a blocker" section in `pending_task.md`; reviewed whenever
the owner has free time, no fixed target.

## 2026-07-23 — `ingest.download`: exclude live streams from the YouTube match-filter

**Decision**: `_download_youtube_source()`'s yt-dlp `--match-filter` gained `!is_live`:
`"!is_live & duration > 120 & duration < 14400"` (was `"duration > 120 & duration < 14400"`).

**Rationale**: a currently-live video has no known duration at filter time, so the
existing `duration < 14400` bound can't reject it — yt-dlp instead streams the live feed
in real time, unbounded (`--max-filesize 500M` can't help either, since live/DASH
manifests usually don't report a size upfront). Surfaced while exercising the new
`hktv`/`radio` source categories. Deliberately does **not** exclude `was_live` — an ended
broadcast has a real, known duration once it's over, and archived gov/edu session
recordings (high-value per the source-expansion plan) are frequently `was_live`.

## 2026-07-23 — `calibrate serve`: speaker cross-check UI + "wrong speaker ID" redesigned as a non-exclusive flag

**Decision**: `calibrate serve`'s review UI gained a speaker-identity cross-check
mechanism: `speaker_ref_segment()` (another clip from the same `speakers.speaker_id`
cluster, ≥3s, excluding already-shown ids) plus `/api/speaker_ref` and
`/api/speaker_ref_audio` endpoints, a speaker_id + cluster-size display, and a
reference-clip player next to each review item.

**"Wrong speaker ID" is a checkbox, not a button** — owner correction to the initial
design (a button that submitted `decision='flagged'`/`'rejected'` directly, forcing the
reviewer to skip/reject a segment just to note a clustering suspicion). A segment's
`text` can be independently correct even when its `speaker_id` cluster assignment is
wrong, so the checkbox now composes with any decision (`verified`/`skipped`/`rejected`):
checking it sets `flag_reason='wrong_speaker_id'` alongside whatever `decision` value is
submitted, without altering `record_decision()`'s existing per-decision side effects.

**Related bug found and fixed**: `summary_stats()`'s flag-reason leaderboard (and the
offline-mode JS overlay's equivalent) was scoped to
`decision IN ('flagged', 'rejected')` — a filter that predates this checkbox and would
have silently hidden any `wrong_speaker_id` flag now legitimately riding with
`decision='verified'`. Widened both to `flag_reason IS NOT NULL` regardless of decision.
7 new regression tests added (`tests/test_calibrate_node.py`, full file 95 passed).

**Incident, self-caught and reverted same session**: while end-to-end smoke-testing the
new checkbox+Verify flow against the real production catalog (not a scratch DB), a fake
decision (`decision='verified'`, `text='test verified text'`,
`flag_reason='wrong_speaker_id'`) was submitted against a real segment (`d94bd7f86d44`)
and landed via `pipe calibrate flush-pending`, overwriting its `asr_agreement`/`tiers`
rows. Reverted by recomputing the correct pre-corruption state with the pipeline's own
pure functions (`compute_agreement_row()` against the real `asr_results` rows,
`assign_tier()`) and writing it back directly; verified via read-back against all three
affected tables. Lesson: future write-path smoke tests must target a throwaway id or a
separate scratch DB, never a real production segment.

## 2026-07-23/24 — T33: corpus-wide Simplified→Traditional-HK backfill (`asr_results`/`asr_agreement`/`tiers`)

**Decision**: reconvert every active-model (`qwen3_asr`+`sense_voice`) `asr_results.text`
row still containing Simplified characters to Traditional HK via OpenCC `s2hk`, then
recompute `asr_agreement`/`tiers` for all affected non-gold ids.

**Trigger**: owner asked why ASR text sometimes contains Simplified characters when both
active workers' code (`pipeline/nodes/asr.py`, Qwen3ASRWorker/SenseVoiceWorker) already
calls `self._cc.convert(text)` (`OpenCC("s2hk")`) at inference time. The *code* was
correct; the problem was historical — a large fraction of the corpus predates that
conversion code and was never reprocessed after it landed, and no dated DECISIONS.md
entry could be found confirming the "2026-07-09/10 OpenCC backfills" referenced
elsewhere ever ran corpus-wide.

**Scope found**: scanning raw `asr_results` rows directly (not just the winning
`best_text`) found **830,261 of 2,483,216 active-model rows (33.4%) contained Simplified
characters** — over 2× the ~15.6% rate visible at the `best_text` level, because
`sense_voice`'s native-Simplified output is dirty far more often per-model even when
`qwen3_asr`'s cleaner candidate wins `best_text` and masks the problem in aggregate.
20/198 (10.1%) human-verified (`text_verified=True`) rows were also affected.

**Execution** (owner: "please backfill all the corpus"; full-file `corpus.duckdb`
pre-image backup taken first, same backup→bulk-UPDATE→verify discipline as the
2026-07-10 whisper_v3 backfill): 646,138 distinct affected ids. 59 gold ids —
`asr_agreement.best_text` script-normalized in place only, `text_verified`/`tiers`
untouched (reviewer-approved text is never silently overwritten). 646,079 non-gold ids —
`asr_agreement` (best_text + agreement) recomputed via the real `compute_agreement_row()`
from the now-fixed `asr_results`, `tiers` (`provenance='tier_assign'` rows) recomputed via
the real `assign_tier()`. Took 4622.5s (830k individual `UPDATE` statements against
DuckDB's columnar storage is the dominant cost).

**Result — confirms a second-order bug**: **430,354 ids (66.6% of affected) shifted
tier — 429,835 upgrades vs. only 519 downgrades.** `excluded→silver` 134,477 ·
`bronze→silver` 120,005 · `excluded→bronze` 107,190 · `bronze→auto_gold` 39,720 ·
`excluded→auto_gold` 24,097 · `silver→auto_gold` 4,346 (small downgrade tail: 331+94+92+1+1).
**265,764 segments moved out of `excluded` alone.** Root cause: `char_agreement()`'s
`_normalize_for_agreement()` strips punctuation and digit-folds but did not (at the time)
normalize Simplified-vs-Traditional, so a segment where one active model emitted
Simplified and the other Traditional for identical content got an artificially deflated
cross-model agreement score — wrongly excluding or downgrading content that was actually
fine. This was pure comparison-bug fallout, not a real quality difference.

**Post-backfill verification caveats** (important — do not re-run a blind bulk pass on
the residual): a naive re-scan using the same `OpenCC('s2t')` detector the backfill used
found 91,452 "residual" rows, but a 20/20 manual sample showed **100% false positive** —
`s2t` "corrects" characters that are already valid HK-Traditional (台/戶/搵/税/才) into
non-HK generic-Traditional variants (臺/户/揾/稅/纔) that `s2hk` (the actual runtime
conversion) correctly leaves alone; `s2t` is the wrong tool to use as a detector against
HK-targeted text. Re-checking with `s2hk` itself as a self-consistent detector found a
much smaller true residual (4,434/1,241,610 = 0.36% in `best_text`, 9,284/2,483,216 =
0.37% in raw `asr_results`) — but even part of *that* tail is inflated by a genuine
**OpenCC non-idempotency quirk**: `s2hk.convert()` is not a stable projection and can flip
specific phrases in already-correct HK-Traditional text back toward Simplified via a
phrase-dictionary lookup (confirmed live: id `6f480dd2a824`'s `best_text` already
correctly read 肥皂**劇**, but re-running `s2hk.convert()` on that exact string produced
肥皂**剧**). Treat the ~0.3–0.4% remainder as accepted residual noise; do not chase it
with another blind bulk-conversion pass.

## 2026-07-24 — T34: English-case + full-width-Latin normalization for `char_agreement()`

**Decision**: extend `_normalize_for_agreement()` (`pipeline/nodes/asr.py`) to
NFKC-normalize and lowercase before the existing punctuation-strip + digit-fold, then
recompute `asr_agreement`/`tiers` corpus-wide for non-gold ids, same pattern as T33.

**Trigger**: owner follow-up to T33 — "we should also normalize english and punctuation
mark to make sure both asr output are consistent, please check and advise." Punctuation
was already handled (Issue #20, 2026-07-13). English case was not: sampling confirmed
`sense_voice` (CTC) consistently lowercases English spans (`"it gave me confidence to
speak english"`) while `qwen3_asr` (AR/LM) properly-cases identical content (`"It gave me
confidence to speak English."`) — the same comparison-bug mechanism as T33's
Simplified-vs-Traditional mismatch, just for letter case. Also found a rare full-width-
Latin-letter ASR artifact (e.g. "CＮ").

**Execution**: a read-only dry-run (no writes) was run first to size the impact before
committing to a corpus-wide write, following the scope-first pattern T33 established —
projected 124,088 agreement changes / 43,029 tier shifts across 1,241,412 non-gold ids
(198 gold ids out of scope, same `text_verified` precedent). Owner said "please proceed";
the real backfill (full-file `corpus.duckdb` backup taken first) matched the dry-run
exactly: **124,088 agreement value changes, 43,029 tier shifts (42,947 up / 82 down)** —
`bronze→silver` 23,999 · `excluded→bronze` 9,141 · `silver→auto_gold` 8,204 ·
`bronze→auto_gold` 951 · `excluded→silver` 638 · `excluded→auto_gold` 14 (down:
`bronze→excluded` 59, `silver→bronze` 18, `silver→excluded` 5). Took 120.4s — much faster
than T33 since this backfill only recomputes+upserts (no 830k-row individual-`UPDATE`
step).

**Combined T33+T34 manifest rebuild**: `manifest.export` re-run —
**594,010 → 741,824 entries (+147,814), 1,328.6h → 1,680.2h, 8,682 → 8,705 speakers**
(gold=197 auto_gold=351,491 silver=256,852 bronze=133,284). `report.build` re-run;
`DATASET_REPORT.md` now shows 10/11 acceptance criteria PASS (only `text_verified` fails,
expected — requires `--min-tier gold` scoping per CLAUDE.md). Updated
`tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals`'s hardcoded
baseline to the new verified totals per that test's own "update only after an
intentional, verified `manifest.export` re-run" policy. Full suite 529/529 passed,
`pipe catalog verify` 17/17 PASS.

**Takeaway for future ASR-model additions**: any new ASR backend added to
`ASR_MODELS`/`EXCLUDED_FROM_AGREEMENT` should have its raw output sample-checked against
`_normalize_for_agreement()`'s current normalization set (punctuation, digit-width,
Simplified/Traditional, Latin case/width) before being trusted for cross-model agreement
— a systematic text-encoding difference from any single model will deflate agreement
for every segment that model participates in, exactly as T33 and T34 both did.

## 2026-07-24 — T35: whitespace normalization for `char_agreement()`, and why stored-text case is left alone

**Decision**: extend `_normalize_for_agreement()` (`pipeline/nodes/asr.py`) to also strip
all whitespace after the existing NFKC-fold/lowercase/punctuation-strip/digit-fold, then
recompute `asr_agreement`/`tiers` corpus-wide for non-gold ids — same pattern as T33/T34.
Explicitly decided **not** to force-normalize English letter case in the stored
`best_text`/manifest text.

**Trigger**: owner spotted a live example (segment `71d2807c1236`) where English still
looked inconsistent after T34's case fix — `qwen3_asr` "...睇唔出X有咩唔舒服。" vs
`sense_voice` "...睇唔出 x 有咩唔舒服。". Root cause: `sense_voice` (CTC) systematically
pads a space around English/code-switch spans that `qwen3_asr` (AR) never inserts.
T34 folded case but never stripped whitespace, so the residual space characters still
deflated `SequenceMatcher` agreement — a third instance of the same comparison-bug class
as T33/T34.

**Execution**: read-only dry-run first (same T33/T34 scope-first pattern) — projected
232,626 agreement changes across 1,241,610 active-model pairs, ~65,922 tier-bucket
crossings by a naive threshold heuristic. Owner said "ok please proceed"; the real
backfill (full-file `corpus.duckdb` backup taken first, deleted after verification) via
the actual `assign_tier()` (which also applies the DNSMOS auto_gold gate the dry-run's
heuristic didn't model) found **232,590 agreement value changes, 51,148 real tier shifts
(50,783 up / 365 down)**: `bronze→silver` 24,399 · `silver→auto_gold` 17,825 ·
`excluded→bronze` 6,511 · `excluded→silver` 1,287 · `bronze→auto_gold` 727 ·
`excluded→auto_gold` 34 (down: `silver→bronze` 226, `bronze→excluded` 125,
`silver→excluded` 10, `auto_gold→silver` 4). 198 gold ids out of scope (same
`text_verified` precedent). Took 118.8s. 1 new regression test added
(`test_char_agreement_ignores_whitespace_around_english`).

**Manifest rebuild**: `manifest.export` re-run — **741,824 → 746,474 entries (+4,650),
1,680.2h → 1,689.0h, 8,705 → 8,718 speakers** (gold=197 auto_gold=369,819 silver=257,926
bronze=118,532). `report.build` re-run — 10/11 acceptance criteria PASS (only
`text_verified` fails, expected). `test_catalog.py` baseline updated per its own
update-after-verified-re-run policy. Full suite 530/530 passed, `catalog verify` 17/17
PASS. Spot-checked the original example: agreement 0.95 → 1.0, `best_text` unchanged.

**Should stored English case also be normalized to one style?** Owner asked this
directly. Answer: **no** — investigated and confirmed the stored `best_text` (i.e. the
manifest's canonical `text` field) does not need a forced-case backfill:
- `compute_agreement_row()`'s tie-break is deterministic, not arbitrary: the discovery
  query does `list(r.model ORDER BY r.model)`, and `"Qwen/Qwen3-ASR-1.7B+Cantonese"` sorts
  before `"iic/SenseVoiceSmall+yue"` (ASCII `Q` < `i`); Python's `max()` keeps the
  *first* element on a tie. Since both active models report the same nominal `1.0`
  confidence placeholder, `qwen3_asr`'s properly-cased text always wins ties.
- Empirically verified on the live catalog: isolated single-letter `"X"`/`"x"` in
  `best_text` split 1,554 uppercase vs. 38 lowercase (~97.6% already consistent, the tiny
  remainder being cases where `qwen3_asr`'s text was empty or itself wrote lowercase for
  that segment) — not a 50/50 coin-flip as the raw two-candidate view might suggest.
- Case carries real orthographic information (proper nouns/acronyms like "WhatsApp",
  "CNN") that a forced-lowercase (or forced-uppercase) pass would destroy for no
  training benefit — `canto-hk-g2p` passes English through unchanged and pronunciation
  does not depend on letter case. Case/whitespace folding belongs only in the
  comparison-only `_normalize_for_agreement()` path (where the question is "do these two
  models agree on content"), never in the stored canonical text (where the question is
  "what did the better model actually write").

**Takeaway (extends T34's)**: whitespace joins punctuation/digit-width/Simplified-
Traditional/Latin-case on the list of encoding dimensions any new ASR backend must be
sample-checked against before being trusted for cross-model agreement. Three of these
bugs (T33/T34/T35) have now been found by literally reading real disagreeing pairs by
eye — that remains the most reliable way to catch this class of issue; large percentage-
of-corpus impact numbers are the confirmation, not the discovery method.

## 2026-07-24 — T36: `canto-hk-g2p` 2.3.0 → 2.4.2, corpus-wide g2p reprocess

**Decision**: same treatment as the T32 (2.1.0→2.3.0) precedent — owner had already
upgraded the upstream `canto-g2p` source repo to v2.4.2 (three genuine content fixes
across v2.4.0/2.4.1/2.4.2, not metadata-only), so retag `g2p.provenance` stale and
reprocess the whole corpus rather than deferring to `pending_task.md`.

**Upstream changes** (`~/Documents/canto-g2p`, HEAD `e810d51` == tag `v2.4.2`, working
tree clean before this session started — owner's own commits, not made by this session):
- v2.4.0 (`4315112`): resolve 離合詞/separable-verb-object compounds split by aspect
  markers.
- v2.4.1 (`4ae64bd`): read postfix currency counters (蚊/圓/元/毫/仙) as cardinal, not
  year.
- v2.4.2: correct 唔/滴 mis-tagged tone entries via `oral_hk.tsv`.

**Install**: this time built a real wheel instead of the usual editable install —
`maturin build --release -m Cargo.toml` → `canto_hk_g2p-2.4.2-cp38-abi3-manylinux_2_34_x86_64.whl`,
then `uv pip install <wheel> --force-reinstall` into the pipeline `.venv`. Verified
`canto_hk_g2p.__version__ == "2.4.2"`, module now resolves to the venv's own
`site-packages/canto_hk_g2p/__init__.py` rather than pointing at the source tree (as the
v2.3.0-era editable install did) — no functional difference, just a different install
mechanism since the owner had already built the wheel independently.

**Reprocess**: `UPDATE g2p SET provenance='g2p_node_stale_v2.3.0' WHERE provenance='g2p_node'`
retagged 763,375 rows; `pipe run g2p` reconverted all 763,375 in 244s (~3,128/s), 763,347
accepted (100.0% accept rate, `run_id=g2p_c15a9609b06a`). `manifest.build`/
`manifest.export`/`report.build` re-run — **746,474 entries / 1689.0h / 8,718 speakers,
unchanged** from the pre-upgrade baseline (gold=197 auto_gold=369,819 silver=257,926
bronze=118,532) — expected, same as T32: this class of g2p fix changes jyutping text
content, not `valid_fraction`-gate eligibility.

**Verify**: `pipe catalog verify` 17/17 PASS both immediately before and after (row-count
floor for `g2p` passed at actual=780,219 post-reprocess). Full `pytest` suite 530/530
passed. Spot-checked `唔` resolution (`m4`, correct) across 5 sampled real segments.
`test_manifest_build_matches_expected_corpus_totals` needed no baseline update — totals
identical to the last-recorded (T35) baseline.

**Per-tier hour breakdown** (requested by owner, computed post-reprocess): gold 197/0.4h
(0.0%) · auto_gold 369,819/858.5h (50.8%) · silver 257,926/578.0h (34.2%) · bronze
118,532/252.1h (14.9%) — sums to the manifest total above.

**Manifest readiness** (owner asked "please advise if the manifest ready"): 10/11
computed Acceptance Criteria PASS; sole FAIL is `text_verified` (0.0% vs. 100% required)
— pre-existing structural gap requiring ongoing `pipe calibrate serve` human review (see
"Ongoing" T1 in `pending_task.md`), unrelated to and unaffected by this g2p upgrade.

## 2026-07-24 — T37: remove `text_verified` as an Acceptance Criteria gate

**Decision**: owner asked directly to remove the `text_verified = 0.0% (require 100%)`
row from the Acceptance Criteria and update documentation accordingly. Done —
`text_verified` is no longer one of the computed PASS/FAIL rows anywhere in the pipeline
or docs; it remains a real per-segment field (still reported as an informational
percentage in `DATASET_REPORT.md`'s Summary table, still required for the `gold` tier).

**Rationale**: this formalizes what the code already treated as true. `pipeline/nodes/
manifest.py` has long carried the comment "text_verified is tracked but not yet
enforced"; `pipeline/nodes/tier.py`'s verification-confidence tier system
(`gold`/`auto_gold`/`silver`/`bronze`) was specifically designed as a statistical
substitute for exhaustive human review (cross-model ASR agreement + DNSMOS, not a human,
gates `auto_gold`/`silver`/`bronze`); and `pending_task.md`'s T1 was already reclassified
2026-07-23 from a blocking requirement to "Ongoing — owner-paced, not a blocker" with no
deadline or downstream dependency. Requiring literal 100% `text_verified` coverage as a
corpus-readiness gate was never realistic under this design (calibration is manual,
sample-based, and always will lag the corpus by construction) and was never actually
enforced anywhere except this one report-generated PASS/FAIL line — every other part of
the system (manifest eligibility, training-data selection) already used the tier instead.

**Changed**:
- `CLAUDE.md` — removed the `text_verified` row from the Acceptance Criteria table;
  added a note explaining the tier system is the real gate and pointing to
  `--min-tier gold` for the strictly human-verified subset.
- `pipeline/nodes/report.py` — removed `text_verified_pct_min` from `ACCEPT` and its
  `_check(...)` call from `generate_report()`'s criteria list; updated all "12 criteria"/
  "11 computed criteria" counts in docstrings and generated markdown to 11/10
  respectively. `n_verified`/the Summary-table `text_verified` row are unchanged
  (still informational, not gated).
- `docs/QUALITY_SPEC.md` — removed `text_verified` from the "Hard Gates" table (added a
  note explaining the tier system supersedes it), rewrote §4's "Final gate" paragraph,
  removed it from the filter-application-order list (step 0), removed it from the
  "Acceptance Thresholds for Final Corpus" table.
- `docs/MANIFEST_SCHEMA.md` — rewrote the `text_verified` field's "Constraint" line (was:
  "every segment in the final training corpus must be true"), rewrote the
  `asr_agreement` field's "Not a final gate — text_verified is" line, and removed the
  hard-error check on `text_verified` from the example validation script.
- `tests/test_report.py` — updated both `len(criteria) == 11` assertions to `== 10`
  (pure-function test and the real-catalog integration test).
- `metadata/DATASET_REPORT.md` regenerated via `pipe run report.build`.

**Result**: with `text_verified` no longer a gate, all 10 remaining computed criteria
PASS (single-speaker remains a design guarantee, not independently computed) — the
corpus is now **READY FOR TRAINING** per `DATASET_REPORT.md`. No catalog data changed;
this was a documentation/report-logic-only change. Full `pytest` suite and
`pipe catalog verify` re-run to confirm no regression.

## 2026-07-25 — T9: speaker-centroid cosine mechanism built, gating deferred (sanity check failed)

**Decision**: implemented `speakers.centroid_cosine` (per-segment cosine similarity to its
own cluster centroid, computed uniformly for both `cluster_embeddings()` paths in
`pipeline/nodes/speaker.py`) and wired the plumbing for a `filter.decide` gate
(`filters.speaker_checked`/`centroid_cosine` audit columns, `DECIDE_DISCOVER_SQL` LEFT
JOIN `speakers` with the same late-arrival re-trigger pattern as T20/T22's
`lang_label_checked`). The gate itself (`fail_reason='speaker_purity'` at
`SPEAKER_CENTROID_COSINE_MIN=0.75`, the literature-standard cut point) is **NOT active**
— see rationale below.

**Rationale for building now**: T9 (`pending_task.md`) was originally blocked on T1 QA
ground truth to calibrate a threshold properly. Owner decided (this session) to implement
at the literature-standard 0.75 value with acknowledged medium risk rather than wait
further, on the condition that a cheap sanity check against the existing (thin) T1 ground
truth ran before any corpus-wide gating went live.

**Sanity check result — FAILED**: after a corpus-wide `speaker.cluster` recompute (all 3
sources, 1,241,586 segments, 108s) populated `centroid_cosine` everywhere, checked 0.75
against `calibration_review`'s ground truth:
- 17 human-confirmed `not_single_speaker` (real multi-speaker/Hard-Constraint-#5-violating)
  segments: only **4/17 (23.5%)** scored below 0.75 — the threshold would have let **76%**
  of known-bad segments straight through.
- 198 human-`verified` (confirmed-good) segments: **12/198 (6.1%)** scored below 0.75 —
  the threshold would have wrongly excluded known-good data at that rate.
- Verified-sample distribution: min 0.567, p10 0.796, median 0.884, max 0.992 — heavily
  overlapping the known-bad range (0.695–0.934), no clean separating value visible in
  either population.

Plausible contributing factor (not confirmed, worth investigating before any future
recalibration attempt): all 3 sources exceed `_CLUSTER_SAMPLE_MAX` (12,000), so 100% of
the corpus goes through `cluster_embeddings()`'s large-N sample-then-assign approximate
path rather than exact agglomerative clustering — a genuinely mis-clustered segment's
cosine is measured against a large (79+ member), potentially diffuse final-cluster
centroid, which may dilute the purity signal relative to what exact clustering would show.

**Decision given the failed check**: do not activate the gate. Reverted `decide_row()`'s
`speaker_purity` branch (kept `centroid_cosine`/`speaker_present` params and their output
fields for audit — informational only, never affects `pass`/`fail_reason`). Kept
`SPEAKER_CENTROID_COSINE_MIN` as a named, documented constant (not deleted) as a starting
point for a future real calibration once T1 produces a larger ground-truth sample.
`pending_task.md`'s T9 moved to Done as "mechanism built, gating deferred."

**Changed**: `pipeline/catalog/schema.sql` (`speakers.centroid_cosine`,
`filters.speaker_checked`/`centroid_cosine` — all additive, kept), `pipeline/nodes/speaker.py`
(`cluster_embeddings()` now returns `(labels, cosines)`, new `_centroid_cosines()` helper,
`run_speaker_cluster()` writes `centroid_cosine` — kept, corpus-wide recompute already run),
`pipeline/nodes/filter.py` (`SPEAKER_CENTROID_COSINE_MIN` constant kept but inert,
`decide_row()`'s `speaker_purity` branch removed, `DECIDE_DISCOVER_SQL`'s `speakers` LEFT
JOIN + re-trigger kept — harmless, just means `filter.decide` picks up a `speakers` row
once clustered and stores the audit fields without excluding). Tests:
`tests/test_speaker_node.py`, `tests/test_filter_node.py` updated to match (540 passed).

**Result**: zero segments excluded via `speaker_purity` (confirmed:
`SELECT count(*) FROM filters WHERE fail_reason='speaker_purity'` → 0). No impact on
`manifest.build`/`report.build` output — corpus counts unchanged. `centroid_cosine` is now
a real, corpus-wide-computed signal sitting in the catalog for future use (recalibration,
QA-priority sampling, or a differently-designed purity check) without having gated
anything on an unvalidated threshold.

## 2026-07-25 — manifest.build: speaker_id source switched to `speakers` cluster table + `ref_audio` field added

**Trigger**: canto-tts side (separate repo, read-only from here) sent a "handoff spec"
proposal document requesting one of three normalization options for TTS reference-audio
pairing: (a) guarantee the `.embed.npy` sidecar file as a stable contract, (b) add a
`speaker_conf` manifest field, or (c) emit `ref_audio` directly in the manifest — their
workaround (self-computed ECAPA embedding + own pairing logic against the sidecar files)
was flagged as fragile and duplicative of pipeline-side speaker metadata that should be
better positioned to do the pairing.

**Investigation found the real root cause, not covered by any of the three options as
literally proposed**: `manifest.build`'s `MANIFEST_DISCOVER_SQL` was still reading
`segments.speaker_id` — a legacy column only ever populated by the one-time P0 import
(455,299/1,241,586 segments). Everything else fell back to `f"{source}_unk"`, a **40.9%**
fallback rate in the live manifest at investigation time (746,474 entries). Meanwhile the
corpus-wide `speakers` cluster table (`speaker.cluster` output) had reached **100%
coverage across all 3 sources** as of T9's full recompute earlier the same day (previously
only rthk was fully covered — the reason `manifest.build`'s docstring had deliberately
skipped joining it, per the P3 S3-era note it carried). The docstring's premise was simply
stale; nothing structural blocked the join anymore.

Also found: the `.embed.npy` sidecar dependency canto-tts wanted "guaranteed" (option (a))
is demonstrably the least robust of the three options available — `speaker_embeddings.
embedding` already stores the full 192-dim vector natively in DuckDB, and the sidecar path
has a known fragility history (2026-07-04 §7.3 deleted the entire 569GB `filtered/` tree
where old sidecars lived; `speaker.py`'s `discover_stale_embed()`/`verify_existing` exists
specifically to repair stale `embedding_ref` values; 24 rows are `read_failed`
provenance). Formalizing a contract around it would protect something already less
reliable than the DB-native alternative.

Also found: the exact `ref_audio` pairing logic (option (c)) already existed —
`pipeline/nodes/calibrate.py::speaker_ref_segment()` (2026-07-23, built for the calibrate
UI's speaker cross-check feature) picks another same-`speaker_id` segment. Cluster-size
distribution (14,330 distinct speakers): only 114 (0.8%) are singletons with no pairing
candidate; the rest have ≥1 other member.

**Decision (owner confirmed via AskUserQuestion, 3 questions)**:
1. Scope: write the investigation doc AND implement, not just document (root cause was
   concrete and cheap to fix once identified).
2. `speaker_id`: **replace** the legacy source directly (not additive) — the `_unk` rate
   itself was the real defect worth fixing, not preserving. This is a **breaking change**:
   every segment's `speaker_id` string value changes, not just previously-`_unk` ones,
   since the entire source column swapped. canto-tts must not hard-code specific
   `speaker_id` values; group only within a single export.
3. `ref_audio` content: another segment's `audio_path` (not the embedding vector) — lets
   canto-tts drop its own sidecar-embedding workaround entirely if desired, and keeps
   manifest.jsonl from bloating with 192-dim vectors per row.
4. Not adopted: option (a) (sidecar contract — see fragility finding above); a separate
   `speaker_conf` field (option (b) — not requested once `_unk` dropped to ~0%, and
   `speaker_id.endswith("_unk")` is itself sufficient confidence signal for the ~24
   remaining segments where clustering never ran).

**Changed**:
- `pipeline/nodes/manifest.py`: `MANIFEST_DISCOVER_SQL` gained `LEFT JOIN speakers sp ON
  s.id = sp.id`, `speaker_id` column switched from `s.speaker_id` to `sp.speaker_id`
  (same `... or f"{source}_unk"` fallback). New `_assign_ref_audio(entries)`: deterministic
  ring-pairs each real speaker's manifest-eligible members (sorted by id) with each
  other's `audio_path`, called from `build_manifest()` after the row build. No new SQL
  join needed for `ref_audio` — every manifest-eligible segment is already duration-valid
  (3–20s), so no extra filtering condition was needed to reuse `speaker_ref_segment()`'s
  duration cut.
- `docs/MANIFEST_SCHEMA.md`: `speaker_id` field reference rewritten (source, format,
  explicit non-stability-across-re-export warning); new `ref_audio` field reference.
- `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` (new): full investigation write-up, mirroring
  canto-tts's `PAUSE_SHORT_EFFICACY_HANDOFF.md` format, for their side to read.
- `tests/test_manifest_node.py`: 5 new `_assign_ref_audio()` tests (pairing, 3-way ring,
  singleton omission, `_unk`-bucket skip, no cross-speaker pairing).
- `tests/test_catalog.py`: `test_manifest_build_matches_expected_corpus_totals`'s
  `BASELINE_SPEAKERS` updated 8718 → 11419 (re-verified via a fresh `manifest.build` run;
  count/hours/tier-distribution baselines unchanged — this was purely a speaker_id-source
  effect). Full suite: 545 passed.

**Result** (full corpus, `manifest.export` + `report.build` re-run, `pipe catalog verify`):
- `_unk` speaker_id rate: 40.9% → **0.003%** (24/746,474 — all pre-existing
  `speaker_embeddings.read_failed` rows with no `speakers` row to join).
- `n_speakers`: 8,718 → 11,419.
- `ref_audio` coverage: 99.71% (744,309/746,474; the gap is the 114 singleton clusters +
  the 24 `_unk` rows).
- `count`/`total_hours`/tier distribution: unchanged (746,474 / 1689.0h / same gold-auto_gold-
  silver-bronze split) — this was purely a speaker_id-source change, no eligibility impact.
- `pipe catalog verify`: 17/17 PASS. `report.build`: 10/10 acceptance criteria PASS,
  overall READY (unaffected — n_speakers criterion only requires ≥100).

## 2026-07-25 — CPM (dynamic reference pairing): no further manifest fields; `ref_audio` scoped as static-only

**Trigger**: canto-tts's `docs/VOICE_CLONE_RESTORATION_PLAN.md` §4 argued for Continuation-
Prompt Mixed (CPM) dynamic pairing over the static single-reference pairing, and shipped it
on their side (commit `9bd2d79`). Question raised for this repo: does CPM require the
manifest to carry a `ref_candidates` list rather than the single `ref_audio` added earlier
the same day?

**Decision**: no. Three sub-decisions, documented for consumers in
`docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` §6 and `docs/MANIFEST_SCHEMA.md`:

1. **No `ref_candidates` field.** A candidate pool is an O(N) in-memory group-by on
   `speaker_id` — derivable, not new information. Materializing K=5 paths/ids into the
   1.5 GB `metadata/manifest.jsonl` costs +11–17% (~130–240 MB) for zero added signal.
   Measured pool sufficiency on the 2026-07-25 export: 98.35% of entries sit in a speaker
   with ≥6 manifest-eligible members (a K=5 pool fills), 97.74% in a speaker spanning ≥2
   distinct source recordings (median 3, mean 10.4 recordings per speaker).
2. **`ref_audio` kept, but explicitly scoped as a *static single* reference** — a
   convenience default for single-ref consumers, documented as the wrong input for
   dynamic/re-rolled pairing. Measured: 88.90% of its pairs are already cross-recording,
   so it is a reasonable static baseline, just not a CPM input.
3. **`speakers.centroid_cosine` deliberately NOT exported** to the manifest. T9 (same date)
   measured it as non-separating between human-confirmed multi-speaker and human-verified
   good segments; exporting it would invite consumers to treat it as a reliability score it
   has not earned. Consumers keep their own embedding-similarity gate instead.

**Corrections issued to canto-tts** (in the handoff doc, not acted on here): (a) CPM's
source (VoiceStar, arXiv 2505.19462) motivates it primarily as *prosody disentanglement*,
not as ~5× augmentation, which argues for cross-recording references and for the
"Continuation" half their Phase 2 omits — an unused tuning knob if clone CER lands in the
11–12.5% band; (b) their §3 `_unk`-bucket risk (24.5%, 89,698 records) is stale — the
2026-07-25 export drops it to 0.003% (24 rows) — but their own Phase 1 log shows 92.4% ref
coverage on the old data anyway, so rebuilding the encoded corpus from the new manifest is
positioned as a Phase-5 fallback lever, not a Phase-3 blocker; (c) if they do rebuild, their
`--threshold 0.70` was calibrated against the old clustering and must be re-derived.

**Changed**: `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` (new §6), `docs/MANIFEST_SCHEMA.md`
(`ref_audio` scope + no-speaker-confidence notes). No code, no schema, no re-export.

## 2026-07-25 — T39 Phase 2: two-stage speaker re-clustering, corpus-wide

**What shipped**: `docs/SPEAKER_RECLUSTER_PLAN.md` Phase 2 — replaced
`cluster_embeddings()`'s single-stage per-source flat clustering (the root cause of the
6.9x over-split found the same day, see the 2026-07-25 entry above and `pending_task.md`
T39) with two-stage clustering in `pipeline/nodes/speaker.py`: `stage1_within_recording()`
(tag-grouping where legacy diarization `speaker_tag`s survive, else exact per-recording
cosine clustering), `pooled_centroids()` (Stage-0 quality pre-filter: segments failing
`pregate` or under `CENTROID_QUALITY_MIN_DURATION_SEC=5s` don't pollute the centroid they're
measured against, still get assigned), `stage2_global_link()` (exact cross-source linking
of the pooled centroids, cannot-link on `recording_key`). `run_speaker_cluster()` rewritten
to load+cluster+write the whole in-scope corpus as one pass instead of per-source.
`speaker_id` naming changed `{source}_NNN` → global `spk_NNNNNN` (every segment's
`speaker_id` changed, as the plan doc's §8 flagged it would). Frozen
`metadata/labels/speaker_calibration.json` (v1): `stage_merge_cosine=0.55` →
`distance_threshold=0.45`, same versioned-constants discipline as
`pause_calibration.json`. `_CLUSTER_SAMPLE_MAX` and the old sample-then-assign fallback are
deleted entirely.

**Bug found and fixed during the rthk pilot (real data, not synthetic)**: average-linkage
cluster-to-cluster distance is a mean over every underlying point pair, so the cannot-link
trick (forcing a same-recording pair's distance to 2.0) blocks a *direct* merge but not an
*indirect* one — once enough other low-distance points merge into one side first, that
single 2.0 entry dilutes below `distance_threshold` and the merge goes through anyway. First
real `speaker.cluster --sources rthk` run: 65/596 rthk recordings with ≥2 real
`speaker_tag`s collapsed two distinct tags into one final `speaker_id`. Fixed with
`_enforce_cannot_link()`, a deterministic O(G) post-process: any final cluster containing
2+ entries whose recording_key sets overlap keeps the first (by index) and splits every
other conflicting entry into its own fresh singleton label. Re-ran the pilot after the fix:
violations 596→0.

**Second bug found by hand-tracing (before it touched real data)**: the plan doc's Stage 2
was designed as one O(G²) exact pass over every pooled centroid in scope. The real
corpus-wide group count (117,902) was 2.7x the plan's ~44k estimate — the naive single-pass
attempt OOM-killed the process (confirmed via `dmesg`: anon-rss ~252GB on a 251GB host).
Implemented the plan doc's own prescribed fallback (`STAGE2_MAX_GROUPS_EXACT=90,000`): exact
linking within each source first, then a second exact pass linking the resulting per-source
cluster centroids across sources. While building this, found that a naive version of the
cross-source pass (using a placeholder/dummy key per per-source cluster to skip cannot-link
masking, reasoning "different sources can never share a recording_key") is wrong: two
per-source clusters correctly kept apart by cannot-link in the first pass could still
spuriously re-merge in the second pass if their centroids happened to coincide, silently
reintroducing the exact violation the first pass had just fixed. `_enforce_cannot_link()`
generalized to accept a `frozenset[str]` of every recording_key a rolled-up cluster's members
came from, split on set-overlap rather than string equality — makes the constraint
transitive through the two-level rollup. Caught by hand-tracing a synthetic scenario before
ever running against real data; both bugs are now covered by regression tests in
`tests/test_speaker_node.py` (`test_stage2_average_linkage_dilution_does_not_break_cannot_link`,
`test_stage2_falls_back_to_per_source_plus_cross_source_link`,
`test_enforce_cannot_link_splits_on_set_overlap_not_just_equality`).

**Corpus-wide run** (full `corpus.duckdb` backup taken first:
`metadata/corpus.duckdb.pre_t39_phase2_pilot_backup`, 5.4GB): 1,241,586 segments → 117,902
Stage-1 recording-speaker groups → **17,000 final speakers** (raw whole-`speakers`-table
count, was 14,330 under the old algorithm — a real increase, not a regression: the old
algorithm's large-source sample-then-assign path structurally capped big sources' cluster
count near their ~12,000-sample size regardless of true diversity, which suppressed the
total count as an artifact, not an accuracy win). Took 645s (Stage 2's youtube per-source
pass, 83,944 groups, was the dominant cost at ~6 min).

**§6 validation table** (measured before vs. after, both from the live catalog / a
pre-change backup):

| Metric | Before | After | Target |
|---|---|---|---|
| Over-split (38 diarization-proven single-speaker files ≥20 segs, 3,457 segs — grew from 29 since the plan doc was drafted, re-measured against live data) | 205 distinct `speaker_id` (5.39x) | 71 (1.87x) | ≤46 (1.2x) |
| Merge error (2,226 recordings with ≥2 real `speaker_tag`s) | 0 violations | 0 violations | must not rise |
| Total speakers (raw, whole corpus) | 14,330 | 17,000 | — |
| Manifest-eligible speakers (`manifest.export`'s `n_speakers`) | 11,419 | **5,458** | — |
| Hours/speaker (corpus-wide) | not previously measured | p50 0.003h, p90 0.058h, max 78.0h, sum 2706.5h | record |

**Target not fully met — stated, not hidden.** Over-split improved 5.39x→1.87x, a large
reduction, but sits above the plan doc's stated ≤1.2x target. The manifest-facing number
(what canto-tts actually consumes) improved more sharply: 11,419→5,458 distinct speakers
across the training-eligible pool, a 52% reduction — the practically load-bearing metric,
since `quality_tier`/tier-gated eligibility filters out a large share of the raw corpus'
noisier/duplicate-prone tail. Plausible contributors to the residual gap, not yet isolated:
(a) `STAGE_MERGE_COSINE=0.55`'s own measured FRR is 10.04% — some genuine same-speaker pairs
are expected to never merge by design, an explicit purity-over-recall trade-off the plan doc
states outright ("merge errors are far more damaging... than residual over-split"); (b) the
STAGE2_MAX_GROUPS_EXACT fallback's two-level (per-source, then cross-source) linking is an
approximation of one true global pass — a group's per-source neighbors can shift its rolled
up cluster centroid differently than a genuinely global comparison would, plausibly costing
some cross-source merges a single global pass would have found. Neither is quantified yet.

**Manifest re-export**: `manifest.export`/`report.build` re-run — 746,474 entries / 1,689.0h
unchanged (speaker_id doesn't gate manifest eligibility), n_speakers 11,419→5,458, tier
counts unchanged. 10/10 acceptance criteria PASS, overall READY. `pipe catalog verify`
17/17 PASS both before and after. Full `pytest` 568/568 passed;
`tests/test_catalog.py::test_manifest_build_matches_expected_corpus_totals`'s
`BASELINE_SPEAKERS` updated 11419→5458 per that test's own "update only after an
intentional, verified `manifest.export` re-run" policy.

**Not done / left open**: canto-tts must re-consume the new manifest in full — every
segment's `speaker_id` and `ref_audio` pairing changed (plan doc §8, unchanged). The
residual 1.87x over-split is not further isolated or re-tuned this session — left as a
documented, quantified gap rather than a silent "target met" close-out. Corpus-wide backup
(`corpus.duckdb.pre_t39_phase2_pilot_backup`, 5.4GB) not yet deleted, pending a further
session's sanity pass. `pending_task.md` T39 moved to Done with this entry's numbers.

---

## 2026-07-26 — SBS Cantonese 廣東話節目: PAUSE lifted, 109.2h retained

**Finding (surfaced by a live-catalog audit, not by any doc)**: `sources/podcast_sources.yaml`
carried SBS Cantonese as `status: "paused"` since 2026-06-10, with the gate written into the
entry itself — *"Re-activate only after sampling confirms accent is acceptable native HK
Cantonese."* That accent evaluation was never performed. Meanwhile the episodes downloaded
before the pause had already flowed through the whole DAG, so **109.2 eligible hours (48,318
segments, 6.5% of the 1,689.0h corpus — the 4th largest program by hours)** were sitting in
the shipped manifest under an unresolved Hard Constraint 1 ("no overseas Cantonese") gate.
The config said paused; the data said shipped. Nothing in `pending_task.md`, `PROGRESS.md`,
or `DECISIONS.md` recorded the discrepancy.

**Owner decision (2026-07-26)**: **retain the 109.2h and formally lift the PAUSE.** Owner
judged the presenters' accent to be acceptable native HK Cantonese on existing knowledge of
the programme, resolving the pending evaluation by owner call rather than by sampling. The
alternatives put to the owner were (a) sample-then-decide and (b) exclude outright per the
literal reading of Hard Constraint 1 (would have cut the corpus to ~1,580h — still far above
target); both were declined in favour of retention.

**Why this is consistent with Hard Constraint 1**: the constraint rejects audio that is
*primarily* Guangzhou/overseas Cantonese. SBS Cantonese is an Australian *broadcaster*, but
its presenters are HK-diaspora speaking HK Cantonese — the delivery, not the broadcaster's
country of origin, is what the constraint is about. The constraint text is unchanged; this is
an application of it, not an override of it.

**Changed**: `sources/podcast_sources.yaml` — SBS entry `status: "paused"` → `"active"`, notes
rewritten to record the re-activation and keep the original pause rationale as history. No
data change: the 109.2h were already in the manifest, so no re-export, re-filter, or
re-verify was needed. `metadata/manifest.jsonl` and `DATASET_REPORT.md` are unaffected.

**Process lesson (the reason this entry exists at all)**: a `status: "paused"` in a source
config does **not** retroactively remove already-ingested audio from the catalog — the pause
only stops future downloads. Any future source pause that is meant to keep data *out of the
corpus* has to be paired with an explicit catalog-side exclusion, otherwise the pipeline
silently ships it. Worth a one-off audit of every non-active source entry against
`raw_files`/`segments` before the next manifest export.

---

## 2026-07-26 — T40: speaker calibration split into two spaces; cannot-link scoped to 1a

**Trigger**: an owner request for "the next implementation phase" turned into a live-catalog
audit rather than a doc read. `pending_task.md`'s Tier 1 and Tier 2 were both empty, the DAG
was fully drained (ASR backlog 0), and the corpus was 1,689.0h against a 100–500h target — so
"more data" was demonstrably not the constraint. What the audit found instead was a defect in
`speaker_id` that **T39 Phase 2 never measured**: it validated over-*split* (1.87×) and
within-recording merge error (0/2,226), but cross-recording **over-merge was never quantified
at all**. Measured 2026-07-26: 68 speaker_ids contained an entire sub-program (≥20 segments)
whose mean cosine to its own speaker centroid sat *below 0.55* — the very threshold used to
decide "same person"; one `speaker_id` spanned 667 distinct programs; `spk_000692` merged two
unrelated podcast channels (`勵志鷹 LaichiEagle` 212 recordings + `HKcropcircle 廣東話Podcast`
110 recordings); 51 segments had a *negative* cosine to their own centroid.

### Root cause: one constant, two comparison spaces

`docs/SPEAKER_RECLUSTER_PLAN.md` §1.2 measured **segment-to-segment** pairwise cosine and
froze `stage_merge_cosine = 0.55` from that curve. But the pipeline compares embeddings in
*two* places, and only one of them is segment-to-segment:

| | compares | 0.55 delivers |
|---|---|---|
| Stage 1b (untagged within-recording clustering, **69.4% of the corpus**) | segment vs segment | FRR **10.70%** — too strict, fragments recordings |
| Stage 2 (global cross-recording linking) | **pooled group centroid** vs same | FAR **8.57%** — too loose, chains mega-clusters |

Pooling ~N segments shrinks within-speaker noise, so the group-level curve is a different
curve: EER 1.95% @ 0.663, versus segment-level EER 5.92% @ 0.461. The plan doc's own §2
operating-point row specifies "**purity-biased, FAR ≈ 1%**; merge errors are far more damaging
to an embedding table than residual over-split" — but measured in the space Stage 2 actually
decides in, 0.55 gave FAR 8.57% and *inverted* the bias (FRR 0.88% ≪ FAR 8.57%, i.e.
merge-biased). One constant was simultaneously too strict in one space and 8.5× too loose in
the other.

The trial set is the same label-free construction the plan doc used, re-derived at both
levels: genuine = one recording-speaker's segments split into two random halves, each pooled;
impostor = two different `segment_turns.speaker_tag` values in the *same* recording, each
pooled (same mic/room — the genuinely confusable case). 6,785 genuine + 11,967 impostor pairs
over 6,785 groups from 1,745 multi-speaker recordings. Its segment-level numbers reproduce
v1's (EER 5.92% vs 5.12%, FRR 10.70% vs 10.04% @0.55), which is what confirms the
*methodology* was sound and only the *space* was wrong.

### Second defect: cannot-link was applied to unproven splits

Stage 2's cannot-link constraint ("two Stage-1 groups from one recording can never merge")
was justified as *diarization proved these are different people*. That holds for path **1a**
(a real `speaker_tag`). It does **not** hold for path **1b**, where the split came out of the
very same cosine metric at the very same mis-calibrated threshold — circular, and worse,
*permanent*: two 1b groups of the same person could never be re-merged by Stage 2. With 69.4%
of segments untagged, this was the mechanism behind the residual over-split T39 left open.
Measured before the fix: untagged recordings carried a median of **8** distinct `speaker_id`s
each (p90 28, max 119) against **4** for tagged ones.

### Shipped (calibration v2)

- `metadata/labels/speaker_calibration.json` **v1 → v2**: `stage_merge_cosine: 0.55` replaced
  by `stage1_split_cosine: 0.459` (segment-level EER point) and `stage2_merge_cosine: 0.688`
  (group level, measured FAR 0.99% / FRR 2.28% — the design intent, finally honoured in the
  right space). `centroid_audit_cosine: 0.75` unchanged. A `supersedes` block records why.
- `pipeline/nodes/speaker.py`: two thresholds; `stage1_within_recording()` now also returns
  `group_tagged`; `stage2_global_link(pooled, group_recording_key, group_tagged, threshold)`
  builds cannot-link keys as *`recording_key` for 1a, `None` for 1b*;
  `_enforce_cannot_link()` maps `None` to the empty set (never overlaps); the fallback's
  cross-source rollup unions only *constrained* keys.
- `pipeline/cli.py`: `--threshold` → `--stage1-threshold` / `--stage2-threshold`.
- `pipeline/tools/speaker_calibration_probe.py` — the probe promoted out of scratchpad, as
  plan doc §10 asked for. Deterministic (`RNG_SEED=20260726`); reproduces every number in the
  JSON's `measured` block.
- 7 new regression tests (1b may re-merge / 1a still may not / mixed recording / `None`
  semantics / fallback rolls up only constrained keys / v2 exposes two distinct thresholds).
  **575/575 pytest**, `pipe catalog verify` **17/17**.

### Corpus-wide result — what improved, and what did not

1,241,586 segments → **100,028** Stage-1 groups (was 117,902; the looser 1b threshold
recovered ~18k fragments) → **21,930** speakers (was 17,000 — *more* speakers from *fewer*
groups is precisely the signature of a stricter Stage 2 breaking up over-merged buckets).
382s for Stage 2, 645s→~600s total. Still above `STAGE2_MAX_GROUPS_EXACT=90,000`, so the
per-source-then-cross-source fallback engaged again; a single global pass would have needed
~170GB against 166GB available, i.e. exactly the 2026-07-25 OOM line.

| Metric | Before (v1) | After (v2) |
|---|---|---|
| Speakers with an entire program below the 0.55 bar | **68** (311,051 segs) | **2** (44,076 segs) |
| Intruder signature (program cosine gap > 0.15) | **181** (593,464 segs) | **59** (222,934 segs) |
| Speakers spanning > 100 recordings | 173 | 123 |
| Median distinct programs, among > 100-recording speakers | 7 | **3** |
| Eligible singleton speakers | 2,345 / 5,470 (**42.9%**) | 2,056 / 6,491 (**31.7%**) |
| Distinct `speaker_id` per *untagged* recording (p50/p90/max) | 8 / 28 / 119 | 7 / 23 / **50** |
| Within-recording merge error | 0 / 2,226 | **0 / 2,226** (held) |
| Manifest entries / hours | 746,474 / 1,689.0h | unchanged |

**Not fixed — the extreme over-merge tail.** 22 speaker_ids still span **more than 500
distinct recordings**, the largest covering **2,189**. Max distinct programs under one
speaker_id actually rose slightly, 667 → 694. Threshold calibration fixed the *bulk* (the
68 → 2 row is the real win) but the tail is driven by a different mechanism it cannot reach:
average-linkage **chaining**. Even at FAR 0.99%, ~1% of an enormous pair space is still a
large absolute number of false accepts available to chain a cluster through, and the
per-source fallback's two-level rollup adds its own approximation. Fixing this needs a
structural change (a cluster-size or recording-count cap, a second pass that re-splits
over-large clusters, or genuinely global rather than per-source linking), not another
threshold.

**Over-split is improved, not solved.** A median of 7 distinct `speaker_id`s per untagged
podcast episode is still implausibly high.

**A metric that looks like a win and is not.** All 261 recordings carrying exactly one
`speaker_tag` resolved to exactly 1 `speaker_id` (ratio 1.000) — but those 261 recordings turn
out to be **100% tagged, with zero untagged segments between them**. Stage 1a puts all
same-tag segments in one group by construction and Stage 2 gives that group one label, so the
1.000 is *structural*. It confirms no regression; it is **not** evidence about over-split, and
is recorded here so it is not later mistaken for some.

### Caveat bounding every number above

Both sides of the trial set are drawn from *within* a single recording, sharing mic, room and
session. That is conservative for impostors (same-session pairs are the hardest) but
**optimistic for genuine pairs** — real cross-recording same-speaker scores are lower, so the
true FRR at 0.688 is higher than the measured 2.28%. Closing that gap needs cross-recording
genuine labels, which only `calibrate serve`'s speaker cross-check can supply, and which
remains effectively unused (4 `wrong_speaker_id` flags across 499 reviewed rows). AS-Norm was
re-measured (group-level EER 1.95% → 1.48%) and **deferred a second time** — real, but
second-order next to the 8.5× FAR reduction, and it would have to be threaded into
`stage2_global_link`'s precomputed matrix.

### Downstream

Every segment's `speaker_id` and `ref_audio` changed again, one day after T39 Phase 2 did the
same. canto-tts was **actively mid-training during this run** (`finetune/nano/sft.py`, ~70
minutes in at the time of the re-cluster) — it consumes an already-encoded corpus, so the
running job is unaffected, but `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` §6's guidance still
stands: rebuilding their v8/v9 base from a new manifest is a Phase-5 fallback knob, worth
spending only if clone CER lands in the 11–12.5% band. Their own ECAPA cos ≥ 0.70 pair gate
already defends against our over-merge, which is why none of this was ever a blocker for them.

## 2026-07-26 — T43: duplicate-audio gate (`dedup.scan`), manifest 746,474 → 699,164

**Decision**: Ship a new `dedup.scan` node that groups segments by normalized ASR text across
**distinct recordings**, keeps the single best copy of each group, and lets `filter.decide`
exclude the rest as `fail_reason = 'duplicate_audio'`. Two thresholds, both owner-decided:
`DEDUP_MIN_RECORDINGS = 2` and `DEDUP_MAX_DURATION_SPREAD = 0.10`. Single tier only —
keep-one, no drop-all tier.

**Alternatives considered**: a new threshold inside `filter.decide` (rejected — every existing
gate is per-segment and stateless; "repetition" only exists in relation to other segments in
other recordings, so it needs its own node and sidecar table); tightening the `labels_music`
gate instead (rejected on measurement — the single worst offender, `spk_000634`'s NBN ad read
at 4,667 manifest-eligible copies, is a clean voice-over with median `music_prob` 0.078
against a 0.052 corpus baseline, i.e. invisible to any music gate); K=3 or K=5 (rejected after
hand-sampling — see below); a second drop-all boilerplate tier (measured and declined by the
owner — see `pending_task.md` T43's "Rejected alternatives", which also records that `K >= 5`
as a drop-all rule would have destroyed the last copy of ~926 legitimate news sentences).

### Why K=2, which inverted the expected risk gradient

The intuition was that a low K sweeps in coincidental matches, so an earlier pass in the same
session recommended K=5. Hand-sampling 22 groups per band falsified it: *both* bands are
dominated by same-day re-broadcast news, not conversational filler. Measuring duration spread
then showed why K barely matters — median spread by band is 0.003 (2 rec), 0.007 (3–4),
0.014 (5–9), 0.061 (10–19), 0.059 (≥20). **The 2-recording band is the tightest-matching of
all.** Duration agreeing to 0.3% across different recordings is the same file re-broadcast; a
human re-reading a script never lands that close. False-positive ceiling in the 2-rec band,
using "spread > 20%" as the proxy for *not* the same audio: 147 of 25,725 removals = **0.57%**,
and the spread guard then removes exactly those.

### The duration-spread guard is the load-bearing part

Text equality alone would also catch two genuine independent renditions of one sentence — real
diversity that must not be dropped. Requiring `(max - min) / mean <= 0.10` over a group's
durations is what turns "same text" into "same audio". Cost: removals 50,487 → 47,529, i.e.
6%, in exchange for eliminating the entire not-the-same-audio tail. Do not drop it to recover
the 6%.

### Two implementation details that are correctness, not polish

**1. `choose_representative` must prefer a copy that passes every OTHER gate.** The plan's
original ranking (highest agreement → highest DNSMOS → lowest id) implicitly assumed this;
stated explicitly it is the difference between keep-one being lossless and keep-one destroying
data. If the kept copy fails DNSMOS, the whole group leaves the manifest — the good copies were
marked non-representative and the representative is excluded anyway. Measured: 892 groups would
have lost their last usable copy (removals 47,529 → 48,421). Verified post-run: **0** groups
have an eligible member but an ineligible representative. The eligibility signal deliberately
counts `fail_reason = 'duplicate_audio'` as *still eligible*, so the choice is a fixed point
rather than oscillating between runs.

**2. The `filter.decide` re-trigger must be symmetric.** `lang_label_checked` and
`speaker_checked` need one clause each because `label.suite`/`speaker.cluster` only ever *add*
labels. `dedup.scan` is a whole-scope **recompute**, so `DECIDE_DISCOVER_SQL` needs four:
a row landing (the standard case), a row *disappearing* (its group fell below K — without this
the segment stays excluded forever on a verdict the catalog no longer supports), and the
representative flipping in either direction. The two flip clauses compare the stored verdict
against current `labels_dupe` with no snapshot column and self-clear after one re-decide;
verified live — `discover_decide()` returns 0 immediately after the corpus-wide run.

### Corpus-wide results

`dedup.scan` whole-scope over 1,241,610 segments in **13s**: 69,290 groups, 199,415 member
rows, 130,125 non-representative (most already failing other gates). `filter.decide` re-decided
all 1,241,585 rows in **44s**: 47,529 newly excluded as `duplicate_audio`, pass rate 57.7%.
Manifest **746,474 → 699,164 entries**, **1,689.0h → 1,586.7h**, speakers **6,477 → 6,458**
(−19 that existed only through duplicate copies). Tiers: gold 197→183, auto_gold
369,819→336,663, silver 257,926→246,147, bronze 118,532→116,171.

Sanity check before the corpus-wide run, weighted toward the two riskiest places (2-recording
band, 8–15-character texts): every sampled group was same-day or next-day re-broadcast news
across different video IDs with durations matching to the centisecond; the ≥20-recording sample
was 100% boilerplate (SBS podcast idents, app promos, recurring programme-open clips). Zero
coincidental matches found.

**Reversibility**: nothing is deleted from disk. `filters.dupe_group_id` records which group
drove each exclusion, so K can be raised and the manifest re-exported without re-scanning. That
is what justified picking the aggressive end of the measured range.

**Known limitation shipped knowingly**: exact-normalized matching under-collapses groups when
ASR renders the same utterance differently — one NBN ad occupies ~8 distinct groups because the
URL is transcribed differently each time. Phase 2 is character n-gram MinHash over group
representatives; phase 3 is an audio fingerprint, whose design should be merged with T10's
file-level content hash rather than building two hashers. Also fixes a minor eval leak: 46
duplicate groups straddled the train/val boundary (53 val segments had their exact audio in
train).

## 2026-07-29 — Speaker ID v2 Phase A (A4–A6): GPU re-diarize, sidecar-overlap backfill, corpus-wide re-cluster

Full plan: `docs/SPEAKER_ID_V2_PLAN.md`. Closes [[T42]] (Stage 1b fragmenting untagged
recordings). Does **not** touch [[T41]] (extreme over-merge tail) — different mechanism,
separately tracked.

### A4 — GPU re-diarize

`pipe run segment.diarize`, two RTX 4090s in parallel, 12,173 raw_id backlog (8,031 requeued
`legacy_unusable` + 4,142 fresh). **8,848 GPU-diarized + 15 errors, 89,680s (~24.9h wall,
~12h/GPU as estimated)**, `run_id=segment_diarize_11a312d335ba`. Survived two separate overnight
machine-suspend events mid-run with zero corruption (auto-resumed cleanly both times — verified
via log-gap analysis matching the suspend window, `/proc/pid/io` liveness, and `nvidia-smi`
utilization). Errors were all single-item CUDA OOM on one oversized podcast series
(胡說八道陳老c), self-healing via the node's anti-join discovery re-offering the failed item
next run — never worker-fatal.

### A5 — Backfill `segment_turns` via time-overlap (new tool)

New `pipeline/tools/backfill_segment_turns.py` — for segments with a legacy sidecar (has
`start_sec`/`end_sec` but the tags were all `SPEAKER_UNKNOWN`, so T39 Phase 1's `speaker.turns`
never wrote a row), match each segment against A4's fresh `diarization_turns` by time overlap;
assign the turn's `speaker_tag` only when overlap ratio ≥ 0.5, else leave the segment untagged
(no invented data). Deliberately not VAD-replay (`replay_vad_alignment.py`, A1's tool) — these
are years-old legacy cuts, replaying VAD against current hyperparameters risks drift; overlap
against pre-existing sidecar timing sidesteps that.

15 new tests (`tests/test_backfill_segment_turns.py`), full suite 649/649 no regressions.
`--limit 100 --dry-run` safety-gate sample: 95.4% assign rate, clear of the plan's 70% floor.
Full corpus-wide run, ~91s: **8,035 raw_ids, 797,406 segments, 797,363 (100.0%) got timing
backfilled, 747,597 (93.8%) got a real speaker tag**; 4 raw_ids had no sidecar at all.

Known, accepted non-idempotency: a segment whose best overlap never clears the 0.5 ratio gets no
`segment_turns` row and no completion marker (unlike A2's `recording_turns_scan`), so it is
re-offered by `DISCOVER_SQL` on every future run. Accepted because re-attempting is a JSON read
+ in-memory scan, not a GPU/audio-decode cost.

### A6 — Corpus-wide `speaker.cluster` re-run

`pipe run speaker.cluster`, no source filter: 1,241,586 segments → **21,943 speakers** (119,648
groups), 648s. Stage 2 auto-fell back to per-source-then-cross-source linking (119,648 groups >
`STAGE2_MAX_GROUPS_EXACT=90000`) — the fallback path plan §5 already designed for, not an error.

**Acceptance metric — distinct `speaker_id` per untagged recording** (recordings whose legacy
sidecar had zero real tags, i.e. `recording_turns_scan.provenance IN ('no_real_tags',
'no_sidecar')`, 8,582 recordings / 861,630 segments per the plan's population table), podcast
source, compared against the T40-era baseline (itself already one improvement cycle past T42's
original 8/28/119):

| | T40 baseline | A6 |
|---|---|---|
| p50 | 7 | **4** |
| p90 | 23 | **7** |
| max | 50 | **16** |

Missed the plan's soft target (median 1–3) by one unit, but did not trigger the plan's own
written abort condition (">5 → stop, report, do not jump to Phase D as a fix") and represents a
large real reduction in the fragmentation T42 originally flagged. **Owner decision 2026-07-29:
accept 4 as reasonable, proceed to Phase B** — the "1–3" figure was always a heuristic
assumption about typical episode speaker-count, not measured ground truth, and the shape of the
distribution (large p90/max drop alongside the p50 drop) is consistent with most episodes now
being close to correct and a shrinking tail still fragmenting, not a uniform miss.

**Full-corpus distinct `speaker_id` total moved only 21,930 → 21,943** (~flat, +0.06%), against
the plan's expectation of a "significant" drop. This number cannot by itself distinguish "no
real change" from "two opposite corrections of similar size cancelling out" — over-splitting
within a recording (which the p50/p90/max metric above independently confirms improved
substantially) pushes the total down, while A5's newly-tagged segments moving from unconstrained
Stage-1b groups into cannot-link-constrained Stage-1a groups (T40's fix: two same-recording
tagged groups may never merge into one global speaker, since diarization already proved they're
different people) can correctly *prevent* a merge Stage 2 might otherwise have made, pushing the
total back up. Both directions are plausible corrections, not evidence of stagnation, but this
was **not independently confirmed** — the `speakers` table is overwritten in place on each
recompute (no snapshot of the pre-A6 mapping was kept, and `task_runs` stores only run-level
summary counts), so no direct churn/diff was possible. Left as an open question rather than
chased further, per owner instruction.

`pipe catalog verify` 17/17 PASS before and after. `pytest tests/` 649/649 throughout.

**Next**: Phase B (`manifest.build` gains a `speaker_id_local` field derived from
`segment_turns`, semantically distinct from and never falling back to the global `speaker_id`).

## 2026-07-29 — Speaker ID v2 Phase B: `speaker_id_local` manifest field

Full design: `docs/SPEAKER_ID_V2_PLAN.md` §5. All four rollout decisions asked of and answered
by the owner: `_assign_ref_audio()` left unchanged (global `speaker_id` only, no
`speaker_id_local` involvement); canto-tts notified via a new standalone handoff doc in that
repo rather than a hand-off-and-forget; manifest re-exported immediately in the same session;
schema doc kept to the existing terse per-field style, no new semantic-contract table.

**Implementation**: `MANIFEST_DISCOVER_SQL` gained a `LEFT JOIN segment_turns st ON s.id =
st.id` plus `s.recording_key, st.speaker_tag` in the SELECT (appended at the end, so every
existing positional row-unpack elsewhere in the test suite kept working except one negative
index in `test_discover_joins_pause_plan_when_present`, fixed `[-5]` → `[-7]`).
`build_entry()` derives `speaker_id_local = f"{recording_key}#{speaker_tag}" if speaker_tag
else None`. 3 new tests, full suite 652/652.

**Owner-resolved design conflict**: the field is genuinely `None`/JSON `null` when a segment
has no `segment_turns` row — this collides with `docs/MANIFEST_SCHEMA.md`'s pre-existing "No
null values" JSONL format rule (empty string / 0.0 sentinels only). Flagged to the owner
before the corpus-wide export rather than silently picking a side; **owner decision: keep the
literal null** (a meaningful third state — "not diarization-evidenced" — that neither an
empty-string sentinel nor omitting the key would represent correctly), and the format-rule
line itself now documents this as its one intentional exception.

**Gotcha discovered while re-exporting**: `pipe run manifest.build` does **not** write any
files — it's an in-memory compute-and-summarize step (`run_manifest_build`); `metadata/
manifest.jsonl` is only ever written by `manifest.export` (`run_manifest_export`). First
export attempt via `manifest.build` produced a plausible-looking summary line and silently
left the on-disk file untouched, with the new field absent — caught by checking the actual
file content rather than trusting the log line. Re-ran with `manifest.export`. Documented in
`.claude/skills/corpus-pipeline/SKILL.md`'s node table to prevent a repeat.

**Corpus-wide re-export result**: 699,164 entries (unchanged from T43 dedup), 1,586.7h,
6,937 manifest-eligible speakers (up from 6,458 pre-A6, reflecting A6's recluster).
**667,021/699,164 (95.4%) entries carry a non-null `speaker_id_local`**, matching the
pre-implementation estimate computed against `segment_turns` coverage. `pipe catalog verify`
17/17 PASS, `pipe run report.build` 10/10 criteria PASS (overall=READY).

**canto-tts handoff**: new file `~/Documents/canto-tts/docs/SPEAKER_ID_LOCAL_HANDOFF.md`
(pipeline → engine direction, mirrors the existing engine → pipeline handoff docs in that
repo's `docs/`) + a one-line addition to that repo's `docs/CONTROL_CONSUMPTION_CONTRACT.md`
field table. No action required on canto-tts's side; the field is opt-in.

**Next**: Phase C (recalibration) — see plan doc §6, blocked on nothing but owner sequencing.

## 2026-07-29 — Speaker ID v2 Phase C: recalibration, a min-segment gate that didn't work, and revert

**Stage 1 recalibration (uncontested)**: re-ran `pipeline/tools/speaker_calibration_probe.py`
against the post-Phase-A catalog. Trial set grew 6,785 → **53,447** recording-speaker groups
(7.9x, Phase A's `segment_turns` backfill) and included YouTube for the first time (v2's trial
set was YouTube-absent). Segment-level EER dropped 6.05% → **3.43%** (threshold 0.461 →
**0.479**); group-level EER dropped 1.95% → 0.75% (threshold 0.663 → 0.638). `stage1_split_cosine`
recalibrated to the new EER point (0.479) — same methodology as v2, no owner disagreement.

**Stage 2 owner decision (plan §6.3)**: rather than trust the new group-level EER point (the
trial set's genuine pairs are still same-recording-drawn, structurally optimistic — see the
probe's own `known_bias` note, unchanged since v2), owner chose option (a): a ParsVoice-
convention conservative prior — `stage2_merge_cosine` raised 0.688 → **0.80**, plus a new
`MIN_SEGMENTS_FOR_MERGE=100` gate (`pipeline/nodes/speaker.py`'s `_enforce_min_segment_gate`,
a post-clustering pass: any final Stage 2 cluster whose combined segment count across all its
member groups is under the threshold gets split back into singletons — approximate relative to
a true per-merge-step gate, since sklearn's `AgglomerativeClustering` gives no hook to gate
individual merge steps, but conservative-safe: it can only reject a merge sklearn produced,
never create one it wouldn't have).

**Both implemented, tested (9 new unit tests, `tests/test_speaker_node.py`), and run corpus-wide.
Result was far more extreme than the plan's qualitative "under-merge bias" framing implied**:

| variant | threshold | gate | total speakers | vs A6 (21,943) |
|---|---|---|---|---|
| A6 baseline | 0.688 | none | 21,943 | — |
| threshold only | 0.80 | none | 31,494 | +43.5% |
| threshold + gate=5 | 0.80 | 5 | 37,769 | +72.1% |
| threshold + gate=10 | 0.80 | 10 | 45,032 | +105.3% |
| threshold + gate=30 | 0.80 | 30 | 54,027 | +146.2% |
| threshold + gate=100 (plan literal) | 0.80 | 100 | 61,004 | +178.0% |

Owner asked for the intermediate gate=5/10 points specifically to check for a workable middle
ground before deciding — none existed. The gate value and total speaker count moved in
**near-lockstep with no plateau**: diagnosis (cluster-size histogram at each variant) showed
97–99% of final speakers have under 100 lifetime segments regardless of gate value — most real
speakers in this corpus (guests, call-in listeners, occasional presenters) never accumulate 100
segments across ALL their appearances combined, no matter how many recordings they're in, so
requiring ≥100 combined-segments-per-merge is closer to a **near-binary on/off switch** than a
tunable calibration knob for this corpus's speaker-volume distribution. The podcast
`fully_untagged` acceptance metric used for A6 (p50/p90/max) stayed at ~4/7/23-26 across every
variant — it measures Stage 1b within-recording fragmentation, which is structurally
independent of Stage 2's cross-recording linking, so it had zero detection power for this
regression and could not be used to arbitrate.

**Owner decision (2026-07-29, after seeing the full sweep): keep the threshold change
(0.80, +43.5%), fully revert the min-segment gate.** Per this repo's engineering conventions
(no dead feature-flag code for a rejected mechanism), the gate was removed entirely — not
just disabled by default: `MIN_SEGMENTS_FOR_MERGE` constant, `_enforce_min_segment_gate`,
`group_sizes`/`min_segments_for_merge` params threaded through `_exact_cannot_link_cluster`/
`stage2_global_link`/`run_speaker_cluster`, and the 9 associated tests all removed;
`speaker_calibration.json` v3's `stage2_min_segments_for_merge` field and note removed.
`pipeline/nodes/speaker.py` keeps a comment (next to `STAGE2_MAX_GROUPS_EXACT`) recording that
the gate was tried and why it was reverted, so a future session doesn't re-attempt the same
approach without re-reading this history.

**Incidental fix found during the sweep**: `_centroid_cosines()` could return values fractionally
over 1.0 (e.g. `1.0000001192092896`) for singleton clusters due to float32→float64 normalization
rounding — surfaced by the gate producing far more singleton clusters in a unit test than
before. Fixed with `np.clip(cosines, -1.0, 1.0)`; unrelated to the gate decision, kept.

**Final corpus-wide state**: `speaker.cluster` re-run with `stage1_split_cosine=0.479`,
`stage2_merge_cosine=0.80`, no gate: 1,241,586 segments → **31,494 speakers** (120,129 groups).
`manifest.export`: 699,164 entries (unchanged count/hours/tier distribution — pure speaker_id
re-clustering), 1,586.7h, manifest-eligible speakers 6,937 → **10,504**. `pipe catalog verify`
17/17 PASS, `pipe run report.build` 10/10 criteria PASS, overall=READY.
`tests/test_catalog.py`'s `BASELINE_SPEAKERS` updated 6458 → 10504 per that test's own
docstring update convention. Full suite 652/652 (net: -9 gate tests +0, since they were removed
along with the code).

**Note on live-catalog experimentation hygiene this session**: 6 corpus-wide `speaker.cluster`
re-runs were done back-to-back to sweep the gate values (each snapshotted to a scratch table
`speakers_phase_c_gate{N}` for comparison, dropped after the sweep concluded — DuckDB is
single-writer, so snapshotting must happen before the next run starts; one snapshot attempt
(gate=30) lost its row-level detail to a lock conflict with the next run already in flight,
though its aggregate numbers were already recorded above). A `--limit 200` smoke test after the
gate revert briefly wrote 200 segments' worth of speaker_id from an isolated 200-segment
sub-clustering (inconsistent with the full-corpus context) into the live `speakers` table;
caught immediately and fixed by re-running the full corpus-wide recompute before any export.

**Deferred**: Stage 2's option (b) — a `calibrate serve` cross-recording human QA round (200–300
judgments) to get real ground truth instead of a conservative guess — remains on the table per
plan §6.3, not started. AS-Norm (group-level EER 0.75% → 0.59%) also still deferred, third time.

**Next**: Phase D (embedding model upgrade) is plan-conditional on Stage 2 EER still being a
bottleneck after re-measurement — not triggered. T41 (over-merge tail) needs re-measurement
against this new 31,494-speaker state before any action (its recorded speaker_ids are from
before A6, doubly stale now). No further phase queued; awaiting owner direction.

## 2026-07-29 — T41 re-measurement against Phase C's 0.80 operating point: tail confirmed structural, not threshold-driven

**Trigger**: Phase C raised `stage2_merge_cosine` 0.688 → 0.80 and reassigned every
`speaker_id`, so T41's recorded ids (`spk_000174` etc.) and its "measured FAR 0.99%" chaining
argument were both stale per the warning left in `pending_task.md`. Re-ran the tail-size
queries and `pipeline/tools/speaker_calibration_probe.py` against the live post-Phase-C
catalog to check whether the stricter threshold moved the extreme over-merge tail.

**Group-level FAR at the new operating point, measured**: 0.80 now gives **FAR 0.01%** / FRR
3.85% (was FAR 0.99% / FRR 2.28% at 0.688) — a ~99× drop in the measured pairwise false-accept
rate. EER itself sits at 0.72% @ threshold 0.640, so 0.80 is deep in FRR-dominated territory,
about as purity-biased an operating point as this trial set can express.

**Tail size, measured** (recording-key join, `speakers` × `segments`, corpus-wide):

| Metric | v1 (0.55) | v2 (0.688, T40/T41) | v3 (0.80, Phase C, now) |
|---|---|---|---|
| Speakers spanning > 100 recordings | 173 | 123 | **120** |
| Speakers spanning > 400 recordings | — | 25 (T41's original cohort) | **33** |
| Speakers spanning > 500 recordings | — | 22 | **26** |
| Max recordings under one `speaker_id` | — | 2,189 | **2,177** |

**Conclusion: the extreme tail did not move with the threshold, in either direction.** The
bulk metric (>100 recordings) improved marginally (123→120); the truly extreme tail
(>500 recordings) got *slightly larger* (22→26) despite the pairwise FAR collapsing 99×. A
threshold that suppresses false-accepts by two orders of magnitude and still doesn't dent the
tail is about as clean a confirmation as this system can produce of the existing diagnosis in
`pending_task.md`: the tail is average-linkage **chaining** (plus the `STAGE2_MAX_GROUPS_EXACT`
per-source→cross-source fallback's own rollup approximation), a mechanism the pairwise
genuine/impostor operating point cannot reach at all. **This retires candidate fixes framed as
"raise the threshold further" outright** — there is no threshold left to try that would plausibly
help; only the structural options (cluster-size cap, targeted re-split pass, genuinely global
Stage 2, or `complete` linkage) remain on the table, unchanged from T41's original list.

**The per-program intruder-gap proxy T41 originally used (cosine gap > 0.15 across a
speaker's distinct `segments.program` values) is no longer usable and should be retired as a
tracking metric.** Checked directly: among the 33 speakers with >400 recordings, only 2 have
even 2 distinct non-null `program` values, and both gaps are small (0.11, 0.07) — not because
the tail improved, but because `segments.program` coverage has decayed to 41% corpus-wide
(510,736 / 1,241,610) and, for these specific heavy speakers, collapses to a single non-null
value covering the great majority of their segments (the rest NULL and invisible to a
`COUNT(DISTINCT program)`/`GROUP BY program` query). This is the same failure mode already
flagged once for `spk_015854` in the T40 entry (a field artifact, not a speaker-quality
signal), now generalized: `program` is not a reliable grouping key for this diagnostic
anymore. A same-day **substitute measured instead**: per-`recording_key` (100% coverage,
`segments.recording_key`) mean `centroid_cosine`, gap = max − min across a speaker's
recordings. All 33 heavy speakers show gap > 0.13 (most > 0.2, up to 0.76 for the single
worst offender, 2,177-recording `spk_000658`) — but this is a *stricter*, differently-scaled
metric than the retired program-level one (recording-level spread is expected to be wider
than program-level spread even for a correctly-clustered prolific host, since individual
episodes vary more in recording condition than whole programs do), so its absolute numbers are
**not directly comparable to the old ">0.15" program-level threshold** and should not be read
as "33 speakers now show an intruder signature." It is recorded here as a same-scope
alternative for future tail-tracking, not as a calibrated verdict.

**Not verified, same caveat as the original entry**: no ground-truth listening pass was done
this round either. `spk_000658` (2,177 recordings, largest recording-key spread) is the
single best candidate to spot-check first if/when someone does the ~10-minute listen.

**Owner decision**: none yet — this is a measurement-only pass, reported for direction. No
`speaker.py`/schema/threshold changes made.

**Depends on**: [[T40]], [[T41]] (original), Speaker ID v2 Phase C (this session, same date,
above). Supersedes T41's stale 2026-07-26 speaker-id-level detail; does not supersede its
candidate-fix list, which stands unchanged.

## 2026-07-30 — T41 first ground-truth listening spot-check: `spk_000658` is NOT over-merge

**Trigger**: the 2026-07-29 re-measurement above flagged `spk_000658` (2,177 recordings, the
single largest recording-key spread in the corpus) as the best first candidate for a real
listening check, since every metric used so far (FAR/FRR, recording-count tail,
`centroid_cosine` gap) is measured inside the same embedding space the clustering itself uses
and cannot see an error that space is blind to.

**Method**: 8 segments pulled read-only from the live catalog, one per distinct
`recording_key`, spread evenly across all 2,177 recordings under `spk_000658` (oldest
2025-06-10 to newest 2026-04-16, ~10 months). All 8 are `source=podcast`, program titles
consistent with a daily SBS Cantonese (Australia) news/current-affairs segment (learn-English
slot, EU/UK news, sunscreen recall, NSW housing, evening news, NYE safety, coastal housing
risk, dairy/fuel prices) — i.e. a plausible single recurring narrator across many distinct
daily episodes, not a shared program-name artifact.

**Result (owner listened to all 8): confirmed same speaker throughout.** `spk_000658` is not
an over-merge cluster — it is a single genuine speaker (very likely a news
narrator/presenter) correctly linked across ~10 months of daily episodes. This matches the
"population 2 — plausibly genuine prolific host" pattern from the original 2026-07-26 T41
entry, not the "population 3 — actual intruder signature" pattern that entry's now-retired
per-program proxy was trying to isolate.

**Implication**: the corpus's single most extreme recording-count outlier — the strongest
prior case for "this must be a clustering bug" — turned out, on the only ground-truth check
performed so far, to be correct. This is `n=1` and does not clear the other ~25-32 heavy
speakers in the >400/>500-recording cohort; it does not prove the tail is entirely clean. But
it meaningfully weakens the working assumption that the recording-count tail is presumptively
buggy, and raises the bar for spending engineering effort on a structural fix (candidate #2,
targeted re-split) without further evidence that a real intruder case exists somewhere in
that cohort.

**Owner decision**: pending — reported for direction on whether to (a) spot-check 2-3 more
heavy speakers to see if the pattern generalizes, or (b) treat this as sufficient evidence to
deprioritize T41 given its already-bounded impact (canto-tts's own ECAPA cos ≥ 0.70 gate on
`ref_audio` pair-building; see `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` §6).

**Depends on**: [[T41]] (2026-07-29 re-measurement, above, which selected this candidate).

## 2026-07-30 — T41 second listening round: first confirmed intruder, plus new T45 (ASR hallucination bypasses language filters)

**Trigger**: continuing the ground-truth spot-check from the entry above, 3 more heavy
speakers (from the >400-recording, `centroid_cosine`-gap-ranked cohort) were sampled 8
segments each, spread across distinct `recording_key`s, and listened to.

**Results**:
- `spk_000033` (youtube, 534 recordings, gap 0.498, all TVB 無綫新聞) — confirmed same
  speaker across all 8, 2025-05-13 to 2026-04-18.
- `spk_000999` (rthk, 466 recordings, gap 0.184 — the *lowest* gap of any speaker in the
  cohort, and spanning two different programs, `rthk-news` and `千禧年代`) — confirmed same
  speaker across all 8. Notable: this is the pick that most resembled a plausible intruder
  candidate on paper (lowest gap, multi-program) and it wasn't one — gap magnitude and
  program-spanning are not, on this evidence, reliable intruder predictors.
- `spk_026287` (podcast, 1,788 recordings, gap 0.587) — the first 8 sampled segments were
  all the same repeated English-language NBN (Australian ISP) sponsor-ad read, word-for-word
  identical across episodes. Checked corpus-wide: 5,966 of this speaker_id's 5,968 segments
  already fail `filter.decide` (5,535 `text_too_short`, 361 `text_too_long`, 26
  `english_ratio`, 22 `english_audio`, 22 `mandarin_ratio`) — same phenomenon as T43's
  `spk_015854`/`spk_016219`/`spk_000634` (correctly-clustered repeated ad/ident), just in
  English this time, and already filtered out with no manifest impact. The remaining 2
  segments that DO pass filter (`2fd0220a23b4`, `fb518a3c871a`) were checked separately —
  **owner confirmed these are a different speaker from the ad-reader voice.** This is the
  first genuine T41 intruder found in either listening round.

**Side-finding, spun out as new Tier-1 item T45**: those same 2 passing segments looked like
a bigger, more urgent problem than the speaker-identity question that surfaced them. Both
are `detected_language='yue'`, `mandarin_ratio=0`, `english_ratio=0`, `pass=TRUE` — a clean
pass through every language-purity gate — but **the owner confirmed on listening that the
audio is English**, not Cantonese. The ASR model hallucinated fluent, grammatically valid
Cantonese text with no relation to the actual audio (e.g. "數千個花圈在法國被燒燬" against an
English source clip). Because the language-purity gates (`mandarin_ratio`/`english_ratio`)
are computed from ASR **text**, not audio, a confident wrong transcript defeats them
entirely — a gate blind spot with no existing coverage.

**Correction, checked before treating this as an active violation**: these two specific
segments turned out NOT to be live in the corpus. `asr_agreement.agreement` is 0.0 / 0.056
for the two — the ASR models hallucinated *differently* from each other on this English
audio, so a completely independent gate (cross-model agreement, feeding `tier.assign`)
already caught them: `tiers.tier` is `'excluded'` (`provenance='tier_assign'`), and a direct
grep of `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl` confirms 0 hits for either id.
No quarantine action was needed. The real open risk is any *other* segment with this same
profile where the hallucinations happen to agree across models — those would produce high
agreement and slip past the gate that caught these two only by accident.

**Connects to the dormant T9 mechanism, but does not validate T9's originally proposed
threshold.** Both examples have `speakers.centroid_cosine` (built for T9, gate never wired
live) of 0.048 and 0.195 — extreme outliers, an independent signal from the agreement-based
gate above. Re-scoped against manifest.py's actual eligibility logic (not just
`filters.pass` — also requires `g2p.valid_fraction >= 0.80` and `tiers.tier IN
INCLUDED_TIERS`), of 699,164 currently-eligible segments: 61,919 (~8.9%) score below the
literature-standard 0.75 T9 was going to gate on; 2,683 below 0.50; **84 below 0.20** — a
tractable audit size, and the real live-risk population (smaller than an earlier
`filters.pass`-only estimate of 111, since some of those are independently excluded the same
way the 2 originals were). Cross-checking `0.75` against `calibration_review`'s existing
`not_single_speaker` ground truth (17 rows, a different failure mode — in-clip
multi-speaker, not cross-cluster chaining) shows those known-bad segments mostly score
*above* 0.75 (mean 0.81, min 0.46) — precisely the T9 plan's own documented
falsification/abort condition. **Conclusion: centroid_cosine looks like a real signal for
cross-cluster intruder / language-hallucination contamination (T41/T45's failure mode) but
is not validated for T9's original in-clip-multi-speaker target, and a blanket 0.75
corpus-wide gate remains unsupported by evidence — do not turn it on as originally scoped.**
A narrower audit of the 84-segment `<0.20`, currently-eligible tail is the next tractable
step, tracked as T45.

**Owner decision**: none yet on T45's audit/fix; T41's next step (whether to keep
spot-checking to size the true intruder rate, or treat 1-confirmed-in-2-rounds as enough to
decide, or move straight to a fix) also still open.

**Depends on**: [[T41]] (this session, prior entries above), [[T43]] (same
correctly-clustered-repeated-ad pattern, different language), [[T9]] (dormant
`centroid_cosine` mechanism, reused here as evidence not as a ready-to-flip gate).

## 2026-07-30 — T41 tail metric re-scoped to manifest-eligible segments only (owner correction)

**Trigger**: `spk_026287` (previous entry, above) exposed that the raw-segment recording-count
tail was measuring a lot of content that never reaches the manifest at all (1,788 recordings
raw, but only 2 segments manifest-eligible — the rest is a filtered-out repeated ad). Owner
directed: T41 (and T45) should only count segments that are actually
`filters.pass`/`g2p`/`tiers`-eligible — i.e. what `manifest.py`'s own discovery query would
select — not raw catalog rows regardless of filter/tier outcome. Chasing recording-count
spread across segments the corpus will never train on has no real impact and produces a
misleadingly large "tail."

**Re-measured, using the exact `MANIFEST_DISCOVER_SQL` eligibility conditions** (`filters.pass
= TRUE`, `g2p.valid_fraction >= 0.80`, `tiers.tier IN ('gold','auto_gold','silver','bronze')`,
non-empty `jyutping`), joined to `speaker_id`/`recording_key`:

| Metric | Raw segments (all prior entries) | Manifest-eligible only (now) |
|---|---|---|
| Distinct speakers (with any eligible segment) | 31,494 (all speakers, any state) | **10,503** |
| Speakers > 100 recordings | 120 | **96** |
| Speakers > 400 recordings | 33 | **22** |
| Speakers > 500 recordings | 26 | **13** |
| Max recordings under one `speaker_id` | 2,177 (`spk_000658`) | **842** (`spk_000351`) |

**`spk_000658` and `spk_026287` both drop out of the >400 cohort entirely** under this
corrected scope — `spk_000658` (confirmed genuine host, 2026-07-30 above) still has plenty of
eligible content but not enough to clear 400 once its non-eligible recordings are excluded;
`spk_026287`'s cluster all but disappears (2 eligible segments), consistent with it being
mostly a filtered-out ad-read cluster. The corrected >400 list is now: `spk_000351` (842
recordings, 4,846 segments), `spk_000721` (731, 3,068), `spk_000819` (723, **18,846
segments** — very high segments-per-recording, worth a first look), `spk_000604` (722,
5,029), `spk_001440` (661, 2,681), `spk_001066` (623, **17,226 segments**), `spk_002465`
(615), `spk_001924` (599), `spk_001000` (562), `spk_001662` (561), `spk_000298` (513),
`spk_000550` (506), `spk_000605` (505), `spk_000263` (500), `spk_000306` (495, podcast —
only non-youtube/rthk entry), `spk_001907` (486), `spk_000785` (486), `spk_000151` (476),
`spk_000090` (464), `spk_000999` (445, rthk — **already confirmed genuine**, 2026-07-30
above), `spk_000033` (436, youtube — **already confirmed genuine**, 2026-07-30 above),
`spk_000586` (411). All but two sources are `youtube`.

**Cross-check**: the two speakers already confirmed genuine by listening (`spk_000999`,
`spk_000033`) both remain in this corrected list at similar rank (445/436 vs their raw
445-ish already-close numbers) — the correction doesn't contradict prior ground truth, it
just removes noise from clusters ground truth was never going to touch anyway.

**This list, not the raw-segment one, is now the operative T41 tracking set going forward.**
The 21 unconfirmed entries (excluding the 2 already checked) are the real remaining audit
scope, not the previous 31-ish raw-segment cohort.

**Owner decision**: none yet — re-scoping only, no new listening done this entry. Next
listening round (if any) should draw from this corrected list, e.g. `spk_000819`/`spk_001066`
first given their unusually high segment-to-recording ratio.

**Depends on**: [[T41]] (all prior 2026-07-29/30 entries), [[T45]] (same correction applied
there in parallel, see its entry above).

## 2026-07-30 — T45: 84 manifest-eligible `centroid_cosine < 0.20` segments quarantined, both confirmed-bad patterns identified

**Trigger**: continuing T45's audit of the 84 manifest-eligible segments scoped in the entry
above. Split the population by ASR text: **54 segments across 6 `speaker_id`s** share the
exact same boilerplate ("本節目內容純屬個人意見，與本台立場無關" / short variants, `agreement=1.0`
on all — the disclaimer/legal-notice bumper many HK podcast shows open with); the other
**30 segments across 24 `speaker_id`s** each have unique, otherwise-unremarkable text.

**Listening check, 14 segments sampled (1 per `speaker_id` from the 6-speaker disclaimer
bucket, 8 evenly spread from the 30-segment "other" bucket)**:
- **Disclaimer bucket (owner listened to all 6): confirmed the same audio recording** reused
  verbatim across different shows/`speaker_id`s (`spk_001409`/`spk_001822`/`spk_002642`/
  `spk_003458`/`spk_021108`/`spk_031394` — different shows: 衰佬樂園, 麥麥開咪, 麥子攻略, etc). A
  shared production bumper/legal-notice audio, not each host's own voice — misattributed to
  whichever speaker cluster the episode's real host belongs to, presumably because the clip
  is short and got swept into that recording's dominant Stage-1b turn. Text is accurate,
  genuine Cantonese (not a T45-style hallucination) — this is a speaker-*attribution* bug, not
  a language-purity one, but shares the same symptom (extreme low `centroid_cosine`) and the
  same fix (exclude).
- **"Other" bucket (owner listened to all 8): confirmed different speaker from the assigned
  `speaker_id`'s host in every case** — 8/8, not a mixed result.

**14/14 sampled segments confirmed bad — no false positives at this threshold.** Cross-checked
against `metadata/manifest.jsonl`/`train.jsonl` directly (not just catalog eligibility): 5
spot-checked ids all present in both files, confirming this is live, not merely
theoretically-eligible, contamination (unlike the two examples in the entry above, which
turned out to already be excluded by an unrelated gate).

**Action taken**: all 84 ids (not just the 14 sampled — the hit rate and small, well-scoped
population justified acting on the full set rather than listening to all 84 individually, an
owner decision) set to `tiers.tier = 'excluded'`, `provenance = 't45_centroid_cosine_audit'`,
via the same `upsert_rows()` mechanism `calibrate.py`'s `record_decision()` uses for a human
'rejected' call. Verified: `tiers` now shows exactly 84 rows with this provenance, all
`tier='excluded'`; re-running the manifest-eligibility query for `centroid_cosine < 0.20`
returns 0 rows; `pipe catalog verify` — all 17 checks PASS.

**Not yet done**: `metadata/manifest.jsonl`/`train.jsonl`/`val.jsonl` are NOT yet
regenerated — the `tiers` table write is live in the catalog but the exported files still
contain these 84 ids until `pipe run manifest.export` (or `manifest.build` + `report.build`)
is re-run. This is a bigger, corpus-wide operation not yet started this session.

**Scope note, not yet investigated**: the disclaimer-bumper pattern was only found within
this already-narrow `centroid_cosine < 0.20` population (6 `speaker_id`s, 1 sample each).
Other copies of the same shared bumper audio may exist elsewhere in the corpus with a less
extreme (but still wrong) `centroid_cosine`, if the clip happened to land in a smaller/tighter
cluster — not scoped or searched for this session.

**Owner decision**: proceed to `manifest.export` to make the exclusion actually take effect
in the shipped files — still open, not yet actioned.

**Depends on**: [[T41]], [[T9]] (`centroid_cosine` mechanism), [[T43]] (same
correctly-clustered-repeated-content family, this time misattributed rather than
correctly-clustered).

## 2026-07-30 — T41 third listening round: `spk_000819` and `spk_001066` both confirmed genuine (corrected-scope list)

**Trigger**: continuing the corrected, manifest-eligible-only T41 tail list (re-scoped
earlier this session). `spk_000819` (723 eligible recordings, 18,846 eligible segments) and
`spk_001066` (623 eligible recordings, 17,226 eligible segments) were flagged as the next
candidates for their unusually high segments-per-recording ratio.

**Method**: 8 segments each, spread evenly across distinct eligible `recording_key`s
(manifest-eligible only, same query shape as the corrected-scope re-measurement). Both
turned out to be exclusively `tvb_無綫新聞`/`tier2-tvb-news` (TVB news), same pattern as the
already-confirmed `spk_000033`.

**Result: owner listened to all 16 (8 each) — both confirmed same speaker throughout.**

**Running tally on the corrected 22-speaker >400-recording cohort**: 4 checked, 4 confirmed
genuine (`spk_000999`, `spk_000033`, `spk_000819`, `spk_001066`). Zero confirmed intruders
in this cohort so far — the one confirmed T41 intruder found this session (the 2 segments
under `spk_026287`) was in the raw-segment scope that no longer applies post-correction
(`spk_026287` itself dropped out of the corrected >400 list entirely, see the re-scoping
entry above). 18 of the 22 corrected-cohort speakers remain unchecked.

**Owner decision**: none yet on whether to keep spot-checking the remaining 18, or treat
4-for-4 as sufficient signal that the corrected cohort is mostly clean.

**Depends on**: [[T41]] (corrected-scope re-measurement, above).

## 2026-07-30 — T41 fourth listening round: `spk_000351` and `spk_000306` also confirmed genuine

**Method**: same as the third round — 8 segments each, spread evenly across distinct eligible
`recording_key`s. `spk_000351` (842 eligible recordings, the largest in the corrected cohort)
is all `tvb_無綫新聞`; `spk_000306` (495 eligible recordings, podcast — the only non-youtube/
rthk entry in the corrected >400 list) spans SBS Cantonese news/current-affairs plus a mix of
immigration/culture topic episodes, similar profile to the already-confirmed `spk_000999`/
`spk_000033`/`spk_000658` pattern.

**Result: owner listened to all 16 (8 each) — both confirmed same speaker throughout.**

**Running tally on the corrected 22-speaker >400-recording cohort: 6 checked, 6 confirmed
genuine** (`spk_000999`, `spk_000033`, `spk_000819`, `spk_001066`, `spk_000351`,
`spk_000306`). Zero intruders found in the corrected cohort across 6 rounds. 16 unchecked.

**Owner decision**: none yet — whether to keep going, stop here as sufficient evidence, or
close T41's tail-audit thread and downgrade priority remains open.

**Depends on**: [[T41]] (corrected-scope re-measurement, above; third listening round).

## 2026-07-30 — T41 fifth listening round: `spk_000721` and `spk_000604` also confirmed genuine

**Method**: same as prior rounds — 8 segments each, spread evenly across distinct eligible
`recording_key`s. Both are exclusively `tvb_無綫新聞`.

**Result: owner listened to all 16 (8 each) — both confirmed same speaker throughout.**

**Running tally on the corrected 22-speaker >400-recording cohort: 8 checked, 8 confirmed
genuine** (`spk_000999`, `spk_000033`, `spk_000819`, `spk_001066`, `spk_000351`,
`spk_000306`, `spk_000721`, `spk_000604`). Zero intruders found across 8 rounds. 14
unchecked.

**Owner decision**: none yet.

**Depends on**: [[T41]] (corrected-scope re-measurement, above; fourth listening round).

## 2026-07-30 — T41 corrected-scope cohort fully checked: 22/22 confirmed genuine, tail closed out

**Method**: remaining 14 speakers of the corrected 22-speaker >400-recording cohort
(`spk_001440`, `spk_002465`, `spk_001924`, `spk_001000`, `spk_001662`, `spk_000298`,
`spk_000550`, `spk_000605`, `spk_000263`, `spk_001907`, `spk_000785`, `spk_000151`,
`spk_000090`, `spk_000586`) all sampled at once (6 segments each, evenly spread across
distinct eligible `recording_key`s) rather than in further 2-at-a-time rounds. All 14 are
`source=youtube`, almost entirely `tvb_無綫新聞`/`tier2-tvb-news`, same profile as every
previously-confirmed entry in this cohort.

**Result**: owner reviewed all 14 and judged them correct, on the basis that TVB news
segments sharing one speaker across many clips is the expected/normal pattern for that
source (consistent with the already-individually-listened-to confirmations for
`spk_000033`/`spk_000819`/`spk_000351`/`spk_000721`/`spk_000604`, all also TVB news). This
final batch was a pattern-consistency judgment rather than a fresh independent listen of
each of the 14 the way earlier rounds were (worth noting for calibration: rounds 1-5 did
per-clip listening; round 6 leaned on the now-established source/pattern precedent).

**Final tally: all 22 speakers in the corrected (manifest-eligible) >400-recording cohort
are confirmed genuine. Zero over-merge intruders found in this cohort.**

**T41 conclusion for the current corpus state**: the recording-count "extreme tail" that
motivated T41 (found 2026-07-26) does not represent speaker over-merge once correctly scoped
to manifest-eligible content — it's prolific single hosts (TVB news anchors, SBS Cantonese
news presenters) correctly linked across hundreds of episodes, exactly what real broadcast
data should look like. The one genuine intruder found this session (`spk_026287`'s 2
misattributed segments, in the raw-segment scope that no longer applies) has already been
independently caught and excluded by the T45 `centroid_cosine < 0.20` quarantine (both
segments had cosine 0.048/0.195, both were part of the 84 excluded — no separate action
needed). **No structural fix (candidate #1-4, all previously listed) is justified by
evidence gathered this session — the corrected tail is not a bug.**

**Owner decision**: recommend moving T41 to Done, given: (a) the metric that originally
motivated it was measuring the wrong population (raw segments, not manifest-eligible ones),
(b) the corrected population is 22/22 clean, (c) the one real defect this investigation
surfaced was a different bug entirely (T45, already fixed at the catalog level). Formal
move to `pending_task.md`'s Done section is pending explicit confirmation.

**Depends on**: [[T41]] (all 2026-07-26 through 2026-07-30 entries), [[T45]] (already fixed
the one real defect found).

## 2026-07-30 — T41 closed, T45 shipped: `manifest.export` re-run, exclusions live

**Actions taken to close out the session's speaker-ID work**:
- `pending_task.md`'s T41 entry moved from Tier 2 to Done, condensed to a summary pointing
  back at this file's dated entries for full detail (owner decision: the tail was measuring
  the wrong population and, correctly scoped, is 22/22 confirmed genuine — no bug, no fix
  needed).
- `pipe run manifest.export` re-run (full, no cuts): **699,080 entries, 1,586.6h, 10,504
  speakers** (gold=182, auto_gold=336,603, silver=246,134, bronze=116,161; train=690,523,
  val=8,557).
- Verified the 84 T45-quarantined ids (`tiers.tier='excluded'`,
  `provenance='t45_centroid_cosine_audit'`) are gone from the freshly-written
  `metadata/manifest.jsonl`/`train.jsonl` — 0 hits on a 4-id spot-check including the two
  original English-hallucination examples and two of the disclaimer-bumper misattributions.
- `pipe catalog verify` — all 17 checks PASS.

**Net effect of this session's T41/T45 work**: manifest entry count 699,164→699,080 (-84,
exactly the T45 quarantine, since T41 required no data changes). Speaker count in the
eligible population unaffected in any structural way — no re-clustering, no threshold
change, no schema change. Purely a targeted exclusion of 84 confirmed-bad segments plus a
scope correction to how the tail metric is measured going forward.

**Open, unscoped follow-up** (not started, noted for later): the disclaimer-bumper pattern
that emerged from T45's audit (54/84 segments, 6 speaker_ids, one shared production audio
clip misattributed to whichever show it appears in) was only found inside the
`centroid_cosine < 0.20` population. Other copies of the same clip may exist elsewhere in
the corpus with a less extreme (but still wrong) cosine score if they landed in a
smaller/tighter cluster — not searched for.

**Depends on**: [[T41]] (closed), [[T45]] (fix shipped).

## 2026-08-02 — T46: `canto-hk-g2p` 2.4.2 → 2.6.0, PyPI packaging bug found+fixed, corpus-wide g2p reprocess

**Trigger**: owner asked whether the pipeline was on the latest g2p version. Installed was
2.4.2 (T36); upstream `~/Documents/canto-g2p` had since tagged v2.5.0 and v2.6.0 (both
2026-07-30, three sessions ago, never installed into this pipeline's `.venv`).

**Upstream changes** (`~/Documents/canto-g2p`, HEAD `72eec5e` == tag `v2.6.0`):
- v2.5.0: `on9` romanized-slang alias → 戇鳩 (`ngong6 gau1`, was literal "on" + cardinal
  "nine"); 姓氏+"sir" 稱呼變調 (黃sir → `wong2 sir`, full 14-surname reference table).
- v2.6.0: AA哋 reduplicated-adjective tone sandhi (黃黃哋 → `wong4 wong2 dei2`, was
  `wong4 wong4 dei6`); whitelisted reduplicated-classifier "every X" tone sandhi
  (個個/日日/人人/... → tone-2 second copy, e.g. 個個 → `go3 go2`, was `go3 go3`).

**Bug found during verification, not pre-existing knowledge**: built the v2.6.0 wheel
locally (`maturin build --release`) and a smoke test showed the AA哋 fix working but
BOTH v2.5.0's `on9` alias AND v2.6.0's classifier-reduplication sandhi silently not firing
— `個個人都去` still `go3 go3 ...`, `on9啦你` still `on gau2 laa1 nei5`. Root cause:
`pyproject.toml`'s `[tool.maturin] include` list (used by both local builds and the
`release.yml` GitHub Action) was never updated when `data/classifier_words.bin` and
`data/romanized_slang.bin` were added as new sidecars — both files exist on disk and are
gitignored-but-required, exactly the gap the existing include list was written to close for
the other `.bin` files, just missed for these two. **Verified this is not just a local
build artifact**: installed the actual published `canto-hk-g2p==2.6.0` from PyPI into a
throwaway env and reproduced the identical silent-no-op — the public release has been
missing 2 of its own advertised v2.5.0/v2.6.0 features since 2026-07-30.

**Fix**: added both paths to `pyproject.toml`'s include list (commit in `~/Documents/canto-g2p`,
not yet re-tagged/re-published to PyPI — that's a separate owner call, flagged below).
Rebuilt the wheel, verified all four new-feature cases resolve correctly, plus 悶悶哋 (AA哋
family) and 人人 (classifier family) as additional spot-checks.

**Install**: same wheel-build-then-force-reinstall mechanism as T36 —
`maturin build --release -m Cargo.toml` → `canto_hk_g2p-2.6.0-cp38-abi3-manylinux_2_34_x86_64.whl`,
`uv pip install <wheel> --force-reinstall`. Verified `canto_hk_g2p.__version__ == "2.6.0"`.

**Reprocess**: `UPDATE g2p SET provenance='g2p_node_stale_v2.4.2' WHERE provenance='g2p_node'`
retagged 1,161,729 rows; `pipe run g2p` reconverted 1,114,200 in 325s (~3,429/s), 1,114,174
accepted (100.0%, `run_id=g2p_3495dc9f7cdd`). The remaining 47,529 retagged-but-not-reconverted
rows all have `filters.pass = FALSE` — correctly out of this node's discovery scope, same
shape as T36's leftover-28. `manifest.build`/`manifest.export`/`report.build` re-run —
**916,589 entries / 2,029.1h / 11,413 speakers, unchanged** from the pre-upgrade baseline
(gold=182, auto_gold=357,018, silver=274,763, bronze=284,626) — expected, same as T32/T36:
this class of g2p fix changes jyutping text content, not `valid_fraction`-gate eligibility.
`report.build`: 10/10 acceptance criteria PASS, overall=READY.

**Verify**: `pipe catalog verify` 17/17 PASS both before and after. Full `pytest` suite 677
passed / 1 pre-existing unrelated flake deselected (`test_manifest_build_matches_expected_corpus_totals`
stale baseline, tracked separately). `tests/test_g2p_node.py` 27/27. Spot-checked the live
corpus post-reprocess: 12,525 segments now contain `go3 go2` (個個), 1,432 contain
`jat6 jat2` (日日), 703 contain `jan4 jan2` (人人) — real volume, not an edge case.

**Open follow-up (owner call, not done here)**: PyPI still serves the broken v2.6.0 wheel.
Re-tagging as v2.6.1 and republishing is a public-facing action (affects any other consumer
of the package) — deliberately not done automatically in this session; flagged for the owner
to action via the `release.yml` workflow when convenient.

**Depends on**: [[T32]], [[T36]] (same reprocess precedent).

## 2026-09-07 — Drive4 retired from the pipeline: 3-way → 2-way segment sharding, evacuated for company use

**Trigger**: owner needs Drive4 (sdd1, 1.8T, 90% full — 195G free) for company work, unrelated
to this project. `/mnt/Drive4/Work` (952G) already held that company data; the rest of the
90% was `/mnt/Drive4/canto/segments` (687G, 1,130,537 rows — 58.7% of the corpus), the P5-C
3-way sharding rollout's original shard 2, still holding the entire pre-2026-07-06 legacy
backlog plus every segment whose `hash(id) % 3` happened to land there since.

**Decision (owner, via clarifying questions before any change)**: move all 687G off Drive4
(none stays); split it across Drive2 (735G free) and Drive3 (1.2T free, most headroom);
permanently drop Drive4 from the shard rotation going forward (`n_shards` 3→2, not a temporary
parking); build a targeted reuse of the existing `rebalance.segments` node rather than a
simple `rsync` + bulk `UPDATE` (safer — checksum-verified copy, atomic DB-repoint-then-delete,
resumable) or a bare shard-count flip (would reshuffle the whole corpus, see below).

**Why not just flip `n_shards` and rerun `rebalance.segments` unscoped**: that node's discovery
is `s.id NOT IN (SELECT id FROM segment_shard_migrations)` — correct for the original one-time
3-way rollout, but the ~1.46M segments written directly-sharded since P5-C never needed a
`segment_shard_migrations` row (`segment.vad_cut` shards new writes at write time). An
unscoped rerun after a shard-count change would treat every one of those 1.46M as "unmigrated"
and recompute a fresh `shard_index()` target under the new modulo for each — needlessly
re-copying nearly the whole corpus instead of just the 1.13M rows actually on Drive4. Added
`--source-prefix` to `rebalance.segments` (`pipeline/nodes/rebalance.py`, `pipeline/cli.py`)
to restrict discovery to segments whose *current* `audio_path` matches a prefix.

**A second, subtler discovery bug found and fixed during testing**: even scoped by prefix, the
plain anti-join still hid 156,162 rows — segments the *original* P5-C rollout had already
recorded as `already_in_place` (they legitimately sat on their then-correct shard 2 and were
never physically copied), permanently invisible to any later re-run because a
`segment_shard_migrations` row already existed for them. Fixed the scoped query to
`LEFT JOIN ... WHERE (m.id IS NULL OR m.migrated_at IS NOT NULL)` — re-including rows fully
finalized under a *previous* scheme so `upsert_rows()` (`INSERT OR REPLACE`) can cycle them
through copy → delete-verified again; only genuinely in-flight rows (copied, awaiting
`--delete-verified`) stay excluded. This took discovery from 974,375 to the correct 1,130,537.

**A third gap found only by tracing every `storage_layout.yaml` key before touching it**: two
sidecar file classes live next to segment audio but are invisible to the `segments` table and
therefore to `rebalance.segments` entirely —
1. `{segments_root}/{source}/{stem}_segments.jsonl` (10,674 files, 618M) — legacy completion
   markers from the retired `scripts/03_segment.py`, still read by `segment.diarize`'s
   reuse-first pass and by `recover_orphans.discover()`'s flat-dir orphan-WAV scan
   (`pipeline/nodes/segment.py`'s `SEGMENTS_ROOT` constant, imported at module load — an
   in-session mistake briefly deleted this config key outright, believing it unused, which
   broke `import pipeline.nodes.segment` for the whole pipeline; caught and restored within
   the same turn, no process was affected).
2. `<audio_path>.embed.npy` (902,694 files, 3.8G) — `speaker.embed`'s legacy-reuse sidecar,
   path derived by convention (`Path(audio_path).with_suffix(".embed.npy")`) directly from the
   now-repointed `audio_path`, so every one of them was stranded looking for a home under the
   *old* Drive4 path. Not data loss (the authoritative embedding, once computed, lives in the
   `speaker_embeddings` DB table) but would have caused silent GPU-recompute waste for the
   227,834 migrated segments that don't have a `speaker_embeddings` row yet.

**What actually ran** (all `.venv/bin/python3`, all checksum-verified, all logged under
`metadata/logs/rebalance_drive4_evacuate_*_20260907.log`):
1. `config/storage_layout.yaml`: `sharding.n_shards` 3→2, `shard_roots` → Drive2+Drive3 only;
   `filtered_root`/`labels_store` (both dead — no code reference, directory never created)
   moved off Drive4 for hygiene; `segments_root` repointed to a new consolidated
   `/mnt/Drive3/canto/segments_legacy_sidecars/` after its contents were migrated (below).
2. 50-segment smoke test (copy → delete-verified → manual DB/file spot-check →
   `pipe catalog verify` 17/17) before committing to the full run.
3. Full copy pass, `--source-prefix /mnt/Drive4/canto/segments --workers 16`: **1,130,487
   processed, 1,130,487 verified, 0 failed**, ~91 files/s sustained, 15,364s (~4.3h),
   `run_id=rebalance_segments_4414aa346c1d`.
4. `--delete-verified`: **1,130,487 deleted, 0 errors**, `run_id=rebalance_segments_delete_acad437df739`
   — repoints `segments.audio_path` and deletes the Drive4 original in one DB transaction per
   row, delete only after commit.
5. `*_segments.jsonl` sidecars: `rsync -a` + `rsync --checksum --dry-run` diff (empty = verified
   identical) to `/mnt/Drive3/canto/segments_legacy_sidecars/`, then Drive4 originals deleted.
6. `.embed.npy` sidecars: one-off script (`/tmp/.../migrate_embed_sidecars.py`, not committed —
   throwaway) using the `segment_shard_migrations` old_path→new_path map already recorded by
   step 3 to compute each sidecar's correct new home; copy + MD5 verify + delete-original per
   file. **902,694 found, 0 unmatched, 902,694 copied, 902,694 verified, 902,694 deleted.**
7. Final sweep found 328M of *phantom* usage on an otherwise-empty `/mnt/Drive4/canto/segments`
   tree — not leftover data (`find -type f` returned 0, no process held an open handle) but
   ext4 htree directory-block allocation that doesn't shrink on mass deletion (the `podcast`
   and `youtube` per-source directories had briefly held hundreds of thousands of dirents at
   peak). `rm -rf /mnt/Drive4/canto` reclaimed it — safe, confirmed empty first.

**Result**: Drive4 90%→55% used (195G→834G free), fully vacated of canto data
(`/mnt/Drive4/Work` untouched). Drive2 61%→79% (735G→400G free), Drive3 32%→52%
(1.2T→838G free) — capacity was never tight on either side. `segments` table: 939,927 on
Drive2 / 985,529 on Drive3 / 0 on Drive4, total unchanged at 1,925,456.
`pipe catalog verify` 17/17 PASS before and after every phase.

**Depends on**: the original P5-C 3-way rollout (`docs/REARCHITECTURE_IMPLEMENTATION_PLAN.md`
§8) whose `rebalance.segments` node this reused. **Not done**: no code changes were made to
`speaker.embed`/`segment.diarize`/`recover_orphans` themselves — this was a data + config
migration only, using each node's existing path-resolution convention as the target, not a
refactor of it.

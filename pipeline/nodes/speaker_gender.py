"""
pipeline/nodes/speaker_gender.py
speaker.gender DAG node (T44) -- per-SPEAKER (not per-segment) gender classification.

Owner decision 2026-07-29 (see pending_task.md T44, done_task.md): the corpus has never had
real gender coverage -- `speakers.gender` is hardcoded `'unknown'` by speaker.cluster,
legacy `segments.gender` is NULL/'unknown' only. Preferred approach: classify once per
clustered `speakers.speaker_id`, not per segment (~10k inferences vs. ~1.24M).

Why a separate table, not a `speakers` column
----------------------------------------------
speaker.cluster is `speakers`' sole full-row writer (speaker.py module docstring (b)) and
reassigns every speaker_id from scratch on each recompute -- writing gender into a `speakers`
column would get silently clobbered back to hardcoded 'unknown' on the next recluster. This
node owns a standalone `speaker_gender` table keyed by speaker_id instead; `manifest.py`
LEFT JOINs it in at build time (same pattern as T39 Phase B's `speaker_id_local`). A recluster
that changes speaker_id boundaries doesn't corrupt anything here -- stale speaker_ids just
stop matching, and the new ones they were split/merged into get picked up by this node's next
run via its normal anti-join discovery.

Model
-----
`audeering/wav2vec2-large-robust-24-ft-age-gender` (CC-BY-NC-SA-4.0, non-commercial internal
use only -- fine for this corpus's private, never-published training use, see CLAUDE.md
constraint 9). Fine-tuned on aGender/Common Voice/TIMIT/VoxCeleb2, outputs age (0..1 -> years)
+ 3-way softmax [female, male, child] from 16 kHz mono audio. Same external-best-practice
provenance as WenetSpeech-Yue's own age/gender labeling (see docs/SPEAKER_ID_V2_PLAN.md
Section 1.1, which cites the same "Vox-Profile" class of speech-foundation-model tagging).

Caveat, not yet empirically validated: like `speechbrain/spkrec-ecapa-voxceleb` (flagged in
speaker.py Section 1.3 for its VoxCeleb-English domain mismatch on Cantonese), this model's
fine-tuning corpora are English/German-centric. Gender cues (pitch/formants) are believed to
transfer cross-lingually far better than language-dependent tasks like accent or ASR, but this
has not been spot-checked against Cantonese ground truth here -- treat GENDER_CONFIDENCE_MIN
as provisional, same status as filter.py's other borrowed thresholds, and sanity-check a
sample by ear before trusting it for anything beyond corpus-composition reporting.

Sampling
--------
Up to SAMPLES_PER_SPEAKER segments per speaker_id (longest-duration first, more signal per
clip), probabilities averaged across samples before the argmax/threshold decision below.

Throughput (2026-08-02 optimization)
-------------------------------------
The original implementation ran one decode + one GPU forward call per (speaker, sample) --
batch=1 on a 24-layer transformer is dominated by per-call kernel-launch/Python overhead, not
compute, so the GPU sat mostly idle (~12 speakers/s on an RTX 4090). Now: decoded clips are
padded and batched (GPU_BATCH_SIZE at a time) into one forward call via
`Wav2Vec2Processor(..., padding=True)` + an `attention_mask`-aware masked mean pool (padded
frames must not leak into the pooled representation -- see `AgeGenderModel.forward`), decode
itself is parallelized across a small thread pool (I/O + resample bound, independent of the
GPU), and inference runs under fp16 autocast on CUDA. OOM backs off via the same
recursive-halving pattern as `pipeline/workers/gpu_base.py`'s `infer_with_oom_halving`
(duplicated here in miniature rather than inheriting `GPUWorkerBase`, to keep this module's
lazy torch-free-at-import-time property -- see `_ModelHead`'s docstring).
"""

from __future__ import annotations

import logging
import time

import numpy as np

log = logging.getLogger(__name__)

MODEL_NAME = "audeering/wav2vec2-large-robust-24-ft-age-gender"
SAMPLE_RATE = 16_000
SAMPLES_PER_SPEAKER = 3

# GPU forward batch size (decoded clips padded together into one call) and decode thread-pool
# size. Measured on an uncontended RTX 4090 (2026-08-02): batch=16 peaks at ~80 samples/s
# (~1.7x batch=1's ~47/s); batch=32/64 are SLOWER (68/s, 53/s) because this corpus's clip
# durations are wide-spread (3-20s, hard constraint 5) so bigger batches waste more compute
# padding short clips out to the batch's longest member. Don't raise this without re-measuring
# on real data. infer_with_oom_halving backs off automatically under memory pressure regardless.
GPU_BATCH_SIZE = 16
DECODE_WORKERS = 8

# Owner-provisional (2026-07-30), not yet calibrated against Cantonese ground truth -- see
# module docstring caveat. A speaker whose averaged prediction doesn't clear this confidence
# (or whose top class is 'child', not expected in this corpus's adult-speech sources) is
# written as 'unknown' rather than guessed.
GENDER_CONFIDENCE_MIN = 0.5

GENDER_DISCOVER_SQL = """
    SELECT sp.speaker_id, s.id, s.audio_path, s.duration_sec
    FROM speakers sp
    JOIN segments s ON s.id = sp.id
    WHERE sp.speaker_id IS NOT NULL
      AND s.audio_path IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM speaker_gender sg WHERE sg.speaker_id = sp.speaker_id)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY sp.speaker_id ORDER BY s.duration_sec DESC NULLS LAST
    ) <= {samples_per_speaker}
""".format(samples_per_speaker=SAMPLES_PER_SPEAKER)


def discover(conn) -> list[tuple]:
    """Return (speaker_id, segment_id, audio_path, duration_sec) rows, up to
    SAMPLES_PER_SPEAKER per not-yet-classified speaker_id."""
    return conn.execute(GENDER_DISCOVER_SQL).fetchall()


class _ModelHead:
    """Lazy import wrapper -- torch/transformers only loaded when the node actually runs,
    not at module import time (keeps `pipe --help` and unrelated CLI paths torch-free). Not a
    `GPUWorkerBase` subclass for the same reason: that base class's module imports torch at
    the top level, which would defeat the lazy-import property if inherited here."""

    def __init__(self, device: str):
        import torch
        import torch.nn as nn
        from transformers import Wav2Vec2Processor
        from transformers.models.wav2vec2.modeling_wav2vec2 import (
            Wav2Vec2Model,
            Wav2Vec2PreTrainedModel,
        )

        class ModelHead(nn.Module):
            def __init__(self, config, num_labels):
                super().__init__()
                self.dense = nn.Linear(config.hidden_size, config.hidden_size)
                self.dropout = nn.Dropout(config.final_dropout)
                self.out_proj = nn.Linear(config.hidden_size, num_labels)

            def forward(self, features):
                x = self.dropout(features)
                x = torch.tanh(self.dense(x))
                x = self.dropout(x)
                return self.out_proj(x)

        class AgeGenderModel(Wav2Vec2PreTrainedModel):
            def __init__(self, config):
                super().__init__(config)
                self.wav2vec2 = Wav2Vec2Model(config)
                self.age = ModelHead(config, 1)
                self.gender = ModelHead(config, 3)
                self.init_weights()

            def forward(self, input_values, attention_mask=None):
                hidden = self.wav2vec2(input_values, attention_mask=attention_mask)[0]
                if attention_mask is not None:
                    # Padded frames must not leak into the mean-pooled representation --
                    # _get_feature_vector_attention_mask downsamples the sample-level mask
                    # to match the conv-feature-extractor's output time dimension.
                    frame_mask = self.wav2vec2._get_feature_vector_attention_mask(
                        hidden.shape[1], attention_mask
                    ).unsqueeze(-1).to(hidden.dtype)
                    hidden = (hidden * frame_mask).sum(dim=1) / frame_mask.sum(dim=1).clamp(min=1e-9)
                else:
                    hidden = torch.mean(hidden, dim=1)
                return hidden, self.age(hidden), torch.softmax(self.gender(hidden), dim=1)

        self._torch = torch
        self.device = device
        self.use_fp16 = device.startswith("cuda")
        self.processor = Wav2Vec2Processor.from_pretrained(MODEL_NAME)
        model = AgeGenderModel.from_pretrained(MODEL_NAME).to(device).eval()
        self.model = model.half() if self.use_fp16 else model

    def predict_batch(self, signals: list[np.ndarray]) -> list[tuple[float, float, float, float]]:
        """signals: list of 1-D float32 arrays at SAMPLE_RATE, padded together and scored in
        one forward call. Returns one (age_years, p_female, p_male, p_child) tuple per input,
        same order."""
        torch = self._torch
        enc = self.processor(signals, sampling_rate=SAMPLE_RATE, padding=True, return_tensors="np")
        dtype = torch.float16 if self.use_fp16 else torch.float32
        input_values = torch.from_numpy(np.asarray(enc["input_values"], dtype=np.float32))
        input_values = input_values.to(self.device, dtype=dtype)
        attention_mask = torch.from_numpy(np.asarray(enc["attention_mask"], dtype=np.int64)).to(self.device)
        with torch.no_grad():
            _, age, gender = self.model(input_values, attention_mask=attention_mask)
        age_years = (age.float().cpu().numpy()[:, 0] * 100.0).tolist()
        gender_np = gender.float().cpu().numpy()
        return [
            (age_years[i], float(gender_np[i, 0]), float(gender_np[i, 1]), float(gender_np[i, 2]))
            for i in range(len(signals))
        ]


def _infer_with_oom_halving(head: _ModelHead, signals: list[np.ndarray]) -> list[tuple]:
    """Same recursive-halving OOM backoff as pipeline/workers/gpu_base.py's
    infer_with_oom_halving -- a transient co-running-job memory spike backs off to smaller
    batches instead of crashing the whole run."""
    torch = head._torch
    try:
        return head.predict_batch(signals)
    except torch.cuda.OutOfMemoryError:
        torch.cuda.empty_cache()
        if len(signals) == 1:
            log.warning("speaker.gender: OOM on single clip -- retrying after cache clear")
            return head.predict_batch(signals)
        mid = len(signals) // 2
        log.warning(f"speaker.gender: OOM on batch of {len(signals)} -- splitting")
        return (
            _infer_with_oom_halving(head, signals[:mid])
            + _infer_with_oom_halving(head, signals[mid:])
        )


def _decide_gender(p_female: float, p_male: float, p_child: float) -> str:
    top = max(p_female, p_male, p_child)
    if top < GENDER_CONFIDENCE_MIN or top == p_child:
        return "unknown"
    return "female" if p_female > p_male else "male"


async def run_speaker_gender(
    *,
    conn=None,
    device: str = "cuda:0",
    batch_size: int = 2_000,
    gpu_batch_size: int = GPU_BATCH_SIZE,
    decode_workers: int = DECODE_WORKERS,
    limit: int | None = None,
) -> dict:
    """conn: optional pre-opened DuckDB connection (or cursor) -- pass one when running
    alongside other nodes under `pipe run-many`. Defaults to a fresh self-managed connect()
    for standalone `pipe run speaker.gender` usage.

    gpu_batch_size: decoded clips padded together into one GPU forward call (batch=1 forwards
    are dominated by per-call overhead on this 24-layer transformer, not compute).
    decode_workers: thread-pool size for parallel audio decode within each GPU batch (decode
    is I/O + resample bound, independent of the GPU).

    limit is a SMOKE-TEST FLAG: it truncates the (speaker_id, segment) candidate rows before
    grouping by speaker, so a small limit may under-sample some speakers below
    SAMPLES_PER_SPEAKER -- fine for a smoke test, never used for a real corpus-wide run.
    """
    from concurrent.futures import ThreadPoolExecutor

    from pipeline.audio.bus import decode
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    rows = discover(conn)
    if limit:
        rows = rows[:limit]

    by_speaker: dict[str, list[tuple[str, str, float]]] = {}
    for speaker_id, seg_id, audio_path, duration_sec in rows:
        by_speaker.setdefault(speaker_id, []).append((seg_id, audio_path, duration_sec))

    log.info(
        f"speaker.gender: {len(by_speaker)} speakers to classify "
        f"({len(rows)} candidate segment samples)"
    )
    if not by_speaker:
        return {"processed": 0, "errors": 0}

    head = _ModelHead(device)
    run_id = new_run_id("speaker.gender")
    t0 = time.time()

    flat = [
        (speaker_id, audio_path)
        for speaker_id, samples in by_speaker.items()
        for _seg_id, audio_path, _duration_sec in samples
    ]
    acc = {sid: {"ages": [], "females": [], "males": [], "children": []} for sid in by_speaker}

    with ThreadPoolExecutor(max_workers=decode_workers) as pool:
        for chunk_start in range(0, len(flat), gpu_batch_size):
            chunk = flat[chunk_start:chunk_start + gpu_batch_size]
            futures = [pool.submit(decode, audio_path, SAMPLE_RATE, mono=True) for _, audio_path in chunk]
            kept_speaker_ids: list[str] = []
            signals: list[np.ndarray] = []
            for (speaker_id, audio_path), fut in zip(chunk, futures):
                try:
                    signal = fut.result()
                except Exception:
                    log.exception(f"speaker.gender: decode failed for {audio_path}")
                    continue
                if signal is None or signal.size == 0:
                    continue
                kept_speaker_ids.append(speaker_id)
                signals.append(signal)

            if not signals:
                continue

            try:
                preds = _infer_with_oom_halving(head, signals)
            except Exception:
                log.exception(f"speaker.gender: inference failed for a batch of {len(signals)} clips")
                continue

            for speaker_id, (age_years, p_female, p_male, p_child) in zip(kept_speaker_ids, preds):
                a = acc[speaker_id]
                a["ages"].append(age_years)
                a["females"].append(p_female)
                a["males"].append(p_male)
                a["children"].append(p_child)

            done = chunk_start + len(chunk)
            if done // 2000 > chunk_start // 2000 or done >= len(flat):
                log.info(f"speaker.gender: processed {min(done, len(flat))}/{len(flat)} clip samples ...")

    out_rows = []
    errors = 0
    for speaker_id in by_speaker:
        a = acc[speaker_id]
        if not a["females"]:
            errors += 1
            continue
        p_female, p_male, p_child = (
            float(np.mean(a["females"])), float(np.mean(a["males"])), float(np.mean(a["children"]))
        )
        out_rows.append({
            "speaker_id": speaker_id,
            "gender": _decide_gender(p_female, p_male, p_child),
            "female_prob": p_female,
            "male_prob": p_male,
            "child_prob": p_child,
            "age_estimate": float(np.mean(a["ages"])),
            "n_segments_sampled": len(a["females"]),
            "provenance": "speaker_gender_node",
        })

    for i in range(0, len(out_rows), batch_size):
        batch = out_rows[i:i + batch_size]
        upsert_rows(conn, "speaker_gender", batch, ["speaker_id"])
        record_batch(conn, run_id, "speaker.gender", [r["speaker_id"] for r in batch], "ok")
        log.info(f"speaker.gender: wrote {i + len(batch)}/{len(out_rows)} speaker_gender rows")

    elapsed = time.time() - t0
    log.info(
        f"speaker.gender DONE: {len(out_rows)} speakers classified, {errors} errors "
        f"({elapsed:.0f}s), run_id={run_id}"
    )
    return {"processed": len(out_rows), "errors": errors, "run_id": run_id}

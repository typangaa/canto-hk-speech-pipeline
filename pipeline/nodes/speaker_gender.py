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
"""

from __future__ import annotations

import logging
import time

import numpy as np

log = logging.getLogger(__name__)

MODEL_NAME = "audeering/wav2vec2-large-robust-24-ft-age-gender"
SAMPLE_RATE = 16_000
SAMPLES_PER_SPEAKER = 3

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
    not at module import time (keeps `pipe --help` and unrelated CLI paths torch-free)."""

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

            def forward(self, input_values):
                hidden = self.wav2vec2(input_values)[0]
                hidden = torch.mean(hidden, dim=1)
                return hidden, self.age(hidden), torch.softmax(self.gender(hidden), dim=1)

        self._torch = torch
        self.device = device
        self.processor = Wav2Vec2Processor.from_pretrained(MODEL_NAME)
        self.model = AgeGenderModel.from_pretrained(MODEL_NAME).to(device).eval()

    def predict(self, signal: np.ndarray) -> tuple[float, float, float, float]:
        """signal: 1-D float32 array at SAMPLE_RATE. Returns (age_years, p_female, p_male,
        p_child)."""
        torch = self._torch
        y = self.processor(signal, sampling_rate=SAMPLE_RATE)["input_values"][0]
        y = torch.from_numpy(np.asarray(y, dtype=np.float32)).reshape(1, -1).to(self.device)
        with torch.no_grad():
            _, age, gender = self.model(y)
        age_years = float(age.cpu().numpy()[0, 0]) * 100.0
        p_female, p_male, p_child = (float(v) for v in gender.cpu().numpy()[0])
        return age_years, p_female, p_male, p_child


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
    limit: int | None = None,
) -> dict:
    """conn: optional pre-opened DuckDB connection (or cursor) -- pass one when running
    alongside other nodes under `pipe run-many`. Defaults to a fresh self-managed connect()
    for standalone `pipe run speaker.gender` usage.

    limit is a SMOKE-TEST FLAG: it truncates the (speaker_id, segment) candidate rows before
    grouping by speaker, so a small limit may under-sample some speakers below
    SAMPLES_PER_SPEAKER -- fine for a smoke test, never used for a real corpus-wide run.
    """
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

    out_rows = []
    errors = 0
    speaker_ids = list(by_speaker.keys())
    for i, speaker_id in enumerate(speaker_ids):
        samples = by_speaker[speaker_id]
        ages, females, males, children = [], [], [], []
        for _seg_id, audio_path, _duration_sec in samples:
            signal = decode(audio_path, SAMPLE_RATE, mono=True)
            if signal is None or signal.size == 0:
                continue
            try:
                age_years, p_female, p_male, p_child = head.predict(signal)
            except Exception:
                log.exception(f"speaker.gender: inference failed for {audio_path}")
                continue
            ages.append(age_years)
            females.append(p_female)
            males.append(p_male)
            children.append(p_child)

        if not females:
            errors += 1
            continue

        p_female, p_male, p_child = float(np.mean(females)), float(np.mean(males)), float(np.mean(children))
        out_rows.append({
            "speaker_id": speaker_id,
            "gender": _decide_gender(p_female, p_male, p_child),
            "female_prob": p_female,
            "male_prob": p_male,
            "child_prob": p_child,
            "age_estimate": float(np.mean(ages)),
            "n_segments_sampled": len(females),
            "provenance": "speaker_gender_node",
        })

        if (i + 1) % 500 == 0 or i == len(speaker_ids) - 1:
            log.info(f"speaker.gender: classified {i + 1}/{len(speaker_ids)} speakers ...")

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

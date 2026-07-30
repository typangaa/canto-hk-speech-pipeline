# Manifest Schema — canto-hk-speech-pipeline

> Complete field-by-field specification for `metadata/manifest.jsonl`.
> Each line is a valid JSON object (not JSONC — no comments in the actual file).
> This schema must be consistent across all pipeline stages.

---

## Full Schema

```json
{
  "id":             "rthk_20230325_seg00000",
  "audio_path":     "/mnt/Drive3/canto/segments/rthk_20230325_canto_science_seg00000.flac",
  "source":         "rthk",
  "source_url":     "https://www.youtube.com/watch?v=XXXXXXXXXXX",
  "program":        "創科新里程",
  "domain":         "documentary",
  "text":           "心臟病中風這些常見的心腦血管疾病",
  "text_verified":  true,
  "asr_candidates": [
    {"model": "qwen3_asr",    "text": "心臟病中風這些常見的心腦血管疾病", "confidence": 0.88},
    {"model": "sense_voice",  "text": "心臟病中風這些常見的心腦血管疾病", "confidence": 0.82}
  ],
  "asr_agreement":  0.96,
  "jyutping":       "sam1 zong6 beng6 zung1 fung1 ze2 se1 soeng4 gin3 dik1 sam1 nou5 hyut3 gun2 zat6 beng6",
  "jyutping_cs":    "sam1 zong6 beng6 zung1 fung1 ze2 se1 soeng4 gin3 dik1 sam1 nou5 hyut3 gun2 zat6 beng6",
  "duration_sec":   6.97,
  "sample_rate":    48000,
  "speaker_id":     "rthk_001",
  "speaker_id_local": "rthk/20230325#SPEAKER_00",
  "gender":         "male",
  "style":          "formal",
  "snr_db":         35.2,
  "dnsmos":         3.8,
  "english_ratio":  0.02,
  "created_at":     "2026-06-09",
  "text_pause":     "心臟病中風<pause-short>這些常見的心腦血管疾病",
  "punct_audit":    {"n_punct": 1, "n_no_pause": 0, "n_short": 1, "n_long": 0},
  "ref_audio":      "/mnt/Drive3/canto/segments/rthk_20230410_canto_science_seg00012.flac"
}
```

`text_pause`/`punct_audit` are ADDITIVE and OPTIONAL — present only for gold/auto_gold-tier
segments that have a `pause_plan` row (docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md P0–P3); omitted
entirely for silver/bronze. See their own Field Reference entries below.

`ref_audio` is ADDITIVE and OPTIONAL — present for ~99.7% of entries (added 2026-07-25,
docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md). See its own Field Reference entry below.

---

## Field Reference

### `id` — string, required, unique

Stable segment identifier. Must not change if the file is regenerated.

**Format**: `{source}_{YYYYMMDD}_{slug}_{N:05d}`

**Generation**:
```python
import hashlib
def generate_id(wav_path: Path) -> str:
    """Stable ID from absolute path — survives re-runs."""
    return hashlib.md5(str(wav_path.resolve()).encode()).hexdigest()[:12]
```

**Constraints**: Unique across the entire manifest. If duplicates appear, the pipeline has a bug. Detection:
```bash
python -c "
import json
from collections import Counter
with open('metadata/manifest.jsonl') as f:
    ids = [json.loads(l)['id'] for l in f]
dups = [k for k,v in Counter(ids).items() if v > 1]
print(f'Duplicate IDs: {len(dups)}')
"
```

---

### `audio_path` — string, required

Absolute path to the segment master file.

**Constraints**:
- Must start with `/mnt/Drive2/`, `/mnt/Drive3/`, or `/mnt/Drive4/` — segments are
  3-way sharded across the three drives via `config/storage_layout.py:shard_index()`
  (deterministic `hash % 3` — never hand-pick a shard)
- File must exist and be readable
- File must be a **48 kHz mono lossless master** — FLAC for new segments, legacy 16-bit
  PCM WAV not re-encoded (`KNOWN_ISSUES.md §11`); never a downsampled or lossy copy

**Validation**:
```python
assert str(audio_path).startswith(("/mnt/Drive2/", "/mnt/Drive3/", "/mnt/Drive4/")), \
    f"Invalid path: {audio_path}"
assert audio_path.exists(), f"Missing: {audio_path}"
```

**Never use**:
- `/mnt/d/`, `/mnt/c/` — Windows-style paths
- Relative paths (`./data/...` or `../...`)
- A hand-picked shard drive — always resolve via `shard_index()`

---

### `source` — string enum, required

Which data source this segment came from.

| Value | Meaning |
|-------|---------|
| `rthk` | Radio Television Hong Kong (including YouTube channel) |
| `youtube` | YouTube channels (not RTHK, general list) |
| `podcast` | Podcast RSS feeds |
| `hktv` | Other HK TV broadcasters (HOY, ViuTV, TVB, Now TV) |
| `radio` | Other HK radio stations (D100, Commercial Radio, Metro Radio) |
| `audiobook` | HK Cantonese audiobook / storytelling channels |
| `gov` | HK government / public-sector speech archives (LegCo, ISD) |
| `drama` | HK Cantonese radio drama (廣播劇) |
| `edu` | HK university public lecture / open courseware channels |

(`hktv`/`radio`/`audiobook`/`gov`/`drama`/`edu` added 2026-07-20, T31 — see
`docs/SOURCE_GUIDE.md` and `sources/*_sources.yaml` for the per-channel candidate list;
all seeded at `status: evaluate`, not yet spot-checked or promoted to `active`.)

---

### `source_url` — string, required

Original URL where the source audio was downloaded from. Allows re-downloading if the local file is lost.

**Format**: Full URL including scheme. For RTHK/YouTube: `https://www.youtube.com/watch?v={id}`. For podcasts: the episode audio URL.

**Never use**: Local file paths or partial URLs.

---

### `program` — string, required

Name of the TV program, YouTube channel, or podcast series. In Traditional Chinese where applicable.

**Examples**: `創科新里程`, `鏗鏘集`, `財經快訊`, `毛記葵涌`, `荔枝角的事`

---

### `domain` — string enum, required

Content domain. Affects TTS model prosody generalisation; must be tracked to ensure diversity.

| Value | Description | Example programs |
|-------|-------------|-----------------|
| `documentary` | Documentary, science, history | 創科新里程, 鏗鏘集 |
| `news` | News broadcast, financial news | 財經快訊, 港聞直播 |
| `talk_show` | Talk show, variety, debate | 頭條新聞, 立場普通話 |
| `podcast` | Audio podcast | 荔枝角的事, TMHK podcast |
| `drama` | TV drama, soap opera | 家族榮耀, TVB dramas |
| `vlog` | YouTube vlog, informal | individual YouTubers |
| `educational` | Tutorial, lecture | educational channels |
| `other` | Does not fit above | |

**Diversity target**: No single domain > 50% of total hours. See `docs/QUALITY_SPEC.md`.

---

### `text` — string, required

The **canonical, human-verified** transcript in Traditional Chinese (written Cantonese,
粵語白話文). Includes code-switched English words as-is.

**Constraints**:
- Not empty
- Not padded with leading/trailing whitespace
- Punctuation may be included (it is stripped for G2P but preserved here)
- This is the text produced by human calibration (`pipe calibrate serve`), **not** raw
  ASR output. Until calibrated, an interim entry may carry an ASR candidate here with
  `text_verified: false`.

---

### `text_verified` — boolean, required

`true` once a human has confirmed `text` via `pipe calibrate serve` (a `'verified'`
decision flips `asr_agreement.text_verified` + `tiers.tier='gold'`). `false` for
interim ASR-only entries.

**Constraint**: none — **not** an acceptance criterion (removed 2026-07-24, CLAUDE.md/
DECISIONS.md same date). The corpus's actual inclusion gate is the verification-
confidence tier (`gold`/`auto_gold`/`silver`/`bronze`, see the `corpus-pipeline` skill's
"Two tier axes"),
which substitutes statistical cross-model agreement + DNSMOS for exhaustive human
review. `text_verified: true` is required only to reach the `gold` tier specifically.

---

### `asr_candidates` — array of objects, required

Every ASR model's raw output for this segment, kept for provenance and to support
re-calibration. Each element:

```json
{"model": "<model id, with +lang suffix if forced>", "text": "<raw output>", "confidence": 0.0}
```

**Constraints**:
- At least 2 candidates (the project runs multiple ASR models).
- `confidence` is advisory (range 0.0–1.0); do not use it as a hard gate.

---

### `asr_agreement` — float, required

Mean pairwise character-level overlap across `asr_candidates`, rounded to 3 decimals.
Range 0.000–1.000. 1.0 = all models produced identical text.

**Use**: prioritises human calibration (low agreement reviewed first), is the ASR
filter signal (`docs/QUALITY_SPEC.md §4`), and (with DNSMOS) drives automatic
`tier.assign` placement — the tier, not `text_verified`, is the actual corpus gate.

---

### `jyutping` — string, required

Jyutping romanisation with tone numbers. Space-separated, one token per syllable.

**Format**: `sam1 zong6 beng6 zung1 fung1`

**Constraints**:
- Each token must match `^[a-z]+[1-6]$`
- English words and punctuation are **dropped entirely**, not passed through — this field
  is Cantonese-tokens-only (`pipeline/nodes/g2p.py::_convert_for_moss()` filters
  `lang == "yue"`). For English/punctuation kept inline (code-switch alignment), use
  `jyutping_cs` below instead. (canto-hk-g2p itself does not tokenise or bracket English
  letter-by-letter — see `CLAUDE.md`'s G2P-tooling gotcha — the dropping is this
  field's own filtering, not a library limitation.)
- No empty tokens
- Reject the segment if more than 5% of tokens fail the regex (Hard Constraint 8)

**Validation** (must pass before writing to manifest):
```python
import re
JYUTPING_TOKEN = re.compile(r'^[a-z]+[1-6]$')

def validate_jyutping_field(jyutping: str) -> tuple[bool, float]:
    tokens = jyutping.strip().split()
    valid = sum(1 for t in tokens if JYUTPING_TOKEN.match(t))
    frac = valid / len(tokens) if tokens else 0.0
    return frac >= 0.95, frac
```

**Invalid examples**:
```
"sam1zong6beng6"         # ← missing spaces (pycantonese bug — do not use pycantonese)
"sam1 zong6beng6"        # ← partial concatenation
"sam 1 zong 6"           # ← tone digit separated from syllable
"sam1 zong6 "            # ← trailing space (minor, clean before writing)
```

---

### `jyutping_cs` — string, required (added 2026-07-20, T30)

Jyutping romanisation, same as `jyutping`, but English words and punctuation are kept
**verbatim in their original position** instead of being dropped. Produced via
`canto_hk_g2p.Pipeline.convert()` (vs. `jyutping`'s `.convert_detailed()` +
`lang == "yue"` filter) — see `pipeline/nodes/g2p.py::_convert_codeswitch()`.

**Format**: `gam1 jat6 tin1 hei3 gei2 hou2 ， do1 ze6 saai3 David 。`

**Use**: code-switch-aware consumers (e.g. a TTS model that keeps English orthography
unphonemized) should tokenise this field directly instead of re-running G2P themselves
against `text` — re-implementing G2P downstream is exactly what caused a train/infer
drift risk when canto-hk-g2p was upgraded independently in two repos on the same day
(2026-07-20); `jyutping_cs` is the single source of truth.

**Constraints**:
- **Not** validated against `^[a-z]+[1-6]$` or Hard Constraint 8's 95% threshold — it
  intentionally contains non-Jyutping tokens (English words, punctuation), so it is not
  part of the accept/reject gate. `jyutping`/`valid_fraction` remain the gate.
- Can be non-empty even when `jyutping` is empty (e.g. pure-English text).

---

### `duration_sec` — float, required

Duration of the audio segment in seconds, rounded to 3 decimal places.

**Valid range**: `3.000 ≤ duration_sec ≤ 20.000`

**Source**: Read from WAV file header using `soundfile.info(path).duration`.

---

### `sample_rate` — integer, required

Audio sample rate in Hz.

**Expected value**: `48000` for all segments in this corpus (48 kHz mono master).

This is a hard gate. A segment below 48 kHz cannot enter the corpus — downsampling is
irreversible and modern TTS codecs need ≥24 kHz (`KNOWN_ISSUES.md §11`). If any segment
has a lower rate, the pipeline has a bug (it downsampled the master instead of using a
transient 16 kHz copy for the tools).

---

### `speaker_id` — string, required

Estimated speaker identity from cross-file agglomerative clustering
(`speaker.cluster` / `pipeline/nodes/speaker.py`, joined from the `speakers` table).

**Format**: `{source}_{cluster_id}` — e.g., `rthk_1`, `youtube_184`, `podcast_481` (not
zero-padded).

**⚠️ Not stable across a manifest re-export that follows a corpus-wide `speaker.cluster`
recompute** — cluster IDs are an artifact of that run's agglomerative clustering, not a
persistent per-person identity; a given segment's `speaker_id` string can differ between
two exports even though the segment itself never changed. Do not hard-code specific
`speaker_id` values into training code; group by the value *within* a single export instead.
(Source switched 2026-07-25 from a legacy per-source-import column to the corpus-wide
`speakers` cluster table — see `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` — this was itself a
one-time breaking change to every segment's `speaker_id` value.)

**Note**: Speaker IDs are per-source (cluster IDs are not globally deduplicated across sources). A future merge step may assign global IDs, but that requires cross-source speaker matching — document in DECISIONS.md if implemented.

**Fallback**: If a segment has no `speakers` row (clustering failed for it, e.g. its
embedding read failed — ~0.003% of the corpus), use `{source}_unk`. This is not ideal but
does not corrupt training. `ref_audio` (below) is never set for `_unk` entries, since it is
not a real speaker cluster.

---

### `speaker_id_local` — string or null, always present (added 2026-07-29)

Recording-scoped speaker identity, sourced from `segment_turns` (real diarization-evidenced
`SPEAKER_NN` tags, never `SPEAKER_UNKNOWN`) rather than cross-recording embedding clustering.

**Format**: `{recording_key}#{speaker_tag}` — e.g. `podcast/ep123#SPEAKER_01`.

**Null when** the segment has no `segment_turns` row (~4.6% of manifest-eligible entries at
the 2026-07-29 export) — **never falls back to the global `speaker_id`**. The two fields have
different precision guarantees: `speaker_id_local` is diarization evidence within one
recording (high purity, small pool); `speaker_id` is cross-recording embedding clustering
(large pool, looser — see that field's over-merge/over-split history in
`docs/SPEAKER_ID_V2_PLAN.md`). Substituting one for the other would destroy that distinction
for a consumer relying on it, so this field is always present with an explicit `null` rather
than omitted like `ref_audio` below.

**Not** used by `ref_audio`'s pairing logic (`_assign_ref_audio()`, unchanged) — that stays
keyed on the global `speaker_id`. See `docs/SPEAKER_ID_V2_PLAN.md` §5 for the full design.

---

### `ref_audio` — string, optional (added 2026-07-25)

Absolute path to **another** manifest-eligible segment sharing this entry's real
(non-`_unk`) `speaker_id` — for TTS reference-audio / speaker-conditioning consumers that
need a second same-speaker clip without doing their own embedding-based pairing.

**Format**: same path constraints as `audio_path` (3-way shard root, 48 kHz master).

**Pairing**: deterministic ring over each speaker's manifest-eligible members, sorted by
`id` (each entry points to the next; the last wraps to the first) — reproducible across
re-exports of an unchanged corpus, no randomness involved.

**Omitted (never null) when**:
- `speaker_id` is the `{source}_unk` fallback (not a real cluster — pairing within it
  would pair unrelated speakers together), or
- the speaker's cluster has exactly one manifest-eligible member (no other clip exists).

Roughly 0.3% of entries omit this field (singleton clusters + the `_unk` bucket combined).
See `docs/REF_AUDIO_SPEAKER_ID_HANDOFF.md` for the investigation and rationale behind this
field replacing the `.embed.npy`-sidecar-based pairing approach.

**Scope — this is a *static single* reference, deliberately.** It is a convenience default
for consumers that want one same-speaker clip and nothing more. It is **not** the right
input for dynamic/re-rolled reference pairing (e.g. Continuation-Prompt Mixed training,
where the reference must be resampled per epoch to avoid entangling the reference's prosody
with speaker identity — VoiceStar, arXiv 2505.19462). Those consumers should build their own
candidate pool by grouping manifest entries on `speaker_id`: it is an O(N) in-memory
group-by over data they already hold, so materializing a `ref_candidates` list into the
manifest would add ~11% file size for zero new information. Measured on the 2026-07-25
export: 98.4% of entries sit in a speaker with ≥6 manifest-eligible members (a K=5 pool
fills), 97.7% in a speaker spanning ≥2 distinct source recordings, and 88.9% of the
`ref_audio` pairs above already happen to be cross-recording.

**No speaker-confidence field is exported, on purpose.** `speakers.centroid_cosine` exists
corpus-wide in the catalog but was measured (T9, DECISIONS.md 2026-07-25) to not separate
human-confirmed multi-speaker segments from human-verified good ones at any clean cut point
— exporting it would invite consumers to treat it as a reliability score it has not earned.
Consumers that need a per-pair trust signal should keep their own embedding-similarity gate;
the `speaker_id`'s `_unk` suffix (now only 0.003% of entries) remains the one honest
cluster-vs-fallback signal the manifest carries.

---

### `gender` — string enum

| Value | Meaning |
|-------|---------|
| `male` | Male voice |
| `female` | Female voice |
| `unknown` | Could not determine |

**Source** (T44, 2026-07-30): per-speaker classification via `speaker.gender`
(`pipeline/nodes/speaker_gender.py`, `audeering/wav2vec2-large-robust-24-ft-age-gender`),
propagated to every segment under that `speaker_id`; falls back to `unknown` for speakers not
yet classified or below the node's confidence threshold. Not yet empirically validated
against Cantonese ground truth -- see that module's docstring caveat.

---

### `style` — string enum

Speech style that describes the delivery manner.

| Value | Description |
|-------|-------------|
| `formal` | Scripted broadcast speech, news anchor delivery |
| `casual` | Conversational, unscripted, natural speech |
| `narration` | Documentary narration style (similar to formal but with slower pace) |
| `interview` | Q&A format, mixed formal/casual |

**Source**: Set from the `style` field in the source YAML configuration (e.g., RTHK documentaries → `narration`). May be overridden per-segment in future if prosody analysis is implemented.

---

### `snr_db` — float, required

Signal-to-noise ratio estimate in decibels, rounded to 1 decimal place.

**Valid range**: 0.0 – 80.0 (practical range for speech recordings)

**Minimum for inclusion**: ≥ 25.0 dB

---

### `dnsmos` — float, required

DNSMOS P.835 overall quality score (OVRL field), rounded to 2 decimal places.

**Valid range**: 1.00 – 5.00

**Minimum for inclusion**: ≥ 3.0

---

### `english_ratio` — float, required

Fraction of alphabetic characters that are English (ASCII a-z), rounded to 3 decimal places.

**Valid range**: 0.000 – 1.000

**Maximum for inclusion**: ≤ 0.30

---

### `created_at` — string, required

ISO date (YYYY-MM-DD) when this manifest entry was created.

**Format**: `str(date.today())` — e.g., `"2026-06-09"`

---

### `text_pause` — string, optional (added 2026-07-21, P3)

Derived copy of `text` with `<pause-short>`/`<pause-long>` literal vocab tokens inserted
after mid-sentence punctuation marks (，。？！、；：) that the frozen
`metadata/labels/pause_calibration.json` bucket_rule verdicted `short`/`long` (a real,
forced-aligned acoustic gap flanks the mark). Marks verdicted `no_pause` (qwen3_asr
hallucinated the mark with no acoustic basis — ~29% of mid-sentence punctuation
corpus-wide, see `docs/PAUSE_CALIBRATION_REPORT.md`) are **stripped** from this field
only. Segment-final (`trailing_tail`) marks are left untouched (owner decision: `vad_cut`
already trims true post-utterance silence, so trailing Δt is not a real pause — see
`pause_calibration.json`'s `owner_decisions.4`).

**`text` itself is never modified** — `text_pause` is a strictly additive, derived view;
canto-tts consumes it directly as literal vocab (`docs/PAUSE_TOKEN_CALIBRATION_HANDOFF.md`
§2.3), while `text` remains available unchanged for any other consumer.

**Present only when**: the segment's tier is `gold`/`auto_gold` AND `pause.plan` (P2) has
run for it. Omitted (not null) otherwise.

---

### `punct_audit` — object, optional (added 2026-07-21, P3)

Per-segment summary of the pause-plan reconciliation, copied straight from
`pause_plan`'s own precomputed columns:

```json
{"n_punct": 3, "n_no_pause": 1, "n_short": 1, "n_long": 1}
```

`n_punct` counts every mid-sentence + trailing/leading punctuation event found;
`n_no_pause`/`n_short`/`n_long` sum only `kind="normal"` (fully-flanked) events' verdicts
— they will not sum to `n_punct` when the segment has trailing/leading marks, which is
expected (see `pipeline/nodes/pause_plan.py`'s module docstring). All-zero counts are a
valid, informative value (e.g. a segment with no mid-sentence punctuation, or one flagged
`unalignable` by P2) — not omitted.

**Present only when**: same condition as `text_pause` above (they are always present or
absent together).

---

## Complete Validation Script

Run this after `manifest.build`/`.export` and before `report.build`:

```python
#!/usr/bin/env python3
"""Validate manifest.jsonl against schema."""
import json, re, sys
from pathlib import Path

REQUIRED_FIELDS = [
    "id","audio_path","source","source_url","program","domain",
    "text","text_verified","asr_candidates","asr_agreement","jyutping","jyutping_cs",
    "duration_sec","sample_rate","speaker_id","speaker_id_local",
    "gender","style","snr_db","dnsmos","english_ratio","created_at"
]
SOURCE_ENUM  = {"rthk","youtube","podcast","hktv","radio","audiobook","gov","drama","edu"}
DOMAIN_ENUM  = {"documentary","news","talk_show","podcast","drama","vlog","educational","other"}
GENDER_ENUM  = {"male","female","unknown"}
STYLE_ENUM   = {"formal","casual","narration","interview"}
JP_TOKEN     = re.compile(r'^[a-z]+[1-6]$')
SHARD_ROOTS  = ("/mnt/Drive2/", "/mnt/Drive3/", "/mnt/Drive4/")

errors = 0
with open("metadata/manifest.jsonl") as f:
    for i, line in enumerate(f, 1):
        e = json.loads(line.strip())

        # Required fields
        for field in REQUIRED_FIELDS:
            if field not in e:
                print(f"Line {i}: Missing field: {field}")
                errors += 1

        # audio_path (3-way segment shard — see config/storage_layout.py:shard_index())
        if not e.get("audio_path","").startswith(SHARD_ROOTS):
            print(f"Line {i}: Bad audio_path: {e.get('audio_path')}")
            errors += 1

        # enums
        for field, enum in [("source",SOURCE_ENUM),("domain",DOMAIN_ENUM),
                             ("gender",GENDER_ENUM),("style",STYLE_ENUM)]:
            if e.get(field) not in enum:
                print(f"Line {i}: Invalid {field}: {e.get(field)}")
                errors += 1

        # duration
        dur = e.get("duration_sec", 0)
        if not (3.0 <= dur <= 20.0):
            print(f"Line {i}: duration_sec out of range: {dur}")
            errors += 1

        # sample rate (hard gate: 48 kHz master)
        if e.get("sample_rate") != 48000:
            print(f"Line {i}: sample_rate not 48000: {e.get('sample_rate')}")
            errors += 1

        # NOTE: text_verified is NOT validated here as a hard gate (removed as an
        # acceptance criterion 2026-07-24) -- the tier system substitutes for it.

        # at least 2 ASR candidates
        if len(e.get("asr_candidates", [])) < 2:
            print(f"Line {i}: fewer than 2 asr_candidates")
            errors += 1

        # dnsmos
        d = e.get("dnsmos", 0)
        if not (1.0 <= d <= 5.0):
            print(f"Line {i}: dnsmos out of range: {d}")
            errors += 1

        # jyutping (Hard Constraint 8: reject if > 5% of tokens fail)
        jp = e.get("jyutping", "")
        tokens = jp.strip().split()
        if tokens:
            valid = sum(1 for t in tokens if JP_TOKEN.match(t))
            if valid / len(tokens) < 0.95:
                print(f"Line {i}: Low jyutping validity: {jp!r}")
                errors += 1

print(f"\nValidation done: {i} entries, {errors} errors")
sys.exit(0 if errors == 0 else 1)
```

---

## JSONL Format Rules

- One JSON object per line. No trailing commas.
- UTF-8 encoding. BOM not allowed.
- No null values — use `""` for empty strings, `0.0` for missing numeric scores. **One
  intentional exception: `speaker_id_local` is genuinely JSON `null` when a segment has no
  `segment_turns` row.** Unlike every other field, `null` here is a meaningful third state
  ("not diarization-evidenced") distinct from both "has a value" and "field omitted" — an
  empty-string sentinel would be ambiguous with a real (if malformed) value, and omitting the
  key (the `ref_audio` convention) would make a present-vs-absent check silently do the wrong
  thing for a field consumers are expected to null-check on every single entry, not just some.
- All float fields use `round(value, n_decimals)` — no scientific notation.
- File must be sortable by `id` (useful for reproducible train/val splits).

---

## Split Files

`metadata/train.jsonl` and `metadata/val.jsonl` are subsets of `metadata/manifest.jsonl`. They:
- Are written by the `manifest.build`/`.export` DAG node (95/5 split)
- Use the exact same schema
- Satisfy: no `speaker_id` appears in both train and val
- Are stratified by `source` to preserve source distribution

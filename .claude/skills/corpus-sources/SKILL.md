---
name: corpus-sources
description: "The audio source catalogue (sources/*.yaml): which HK Cantonese sources are seeded, their volume estimates and relative priority, what the entry `status` field actually controls, and how new sources get researched and added. Load when adding, evaluating, or triaging a data source."
---

# Corpus data sources

Each file under `sources/` is a YAML list of channels/feeds consumed by `ingest.download`.
How to research and add a new one: `docs/SOURCE_GUIDE.md`.

| Source | Config file | Priority | Est. hours available |
|--------|-------------|----------|----------------------|
| RTHK (expansion) | `sources/rthk_sources.yaml` | High | 200–500 h |
| YouTube HK Cantonese | `sources/youtube_channels.yaml` | High | varies |
| HK Cantonese podcasts | `sources/podcast_sources.yaml` | Medium | 50–200 h |
| Other HK TV (HOY/ViuTV/TVB/NowTV) | `sources/hktv_sources.yaml` | Medium | ~500 h (est.) |
| Other HK radio (D100/Commercial/Metro) | `sources/radio_sources.yaml` | Medium | ~550 h (est.) |
| HK Cantonese audiobooks | `sources/audiobook_sources.yaml` | Medium | ~335 h (est.) |
| HK gov/public-sector speech (LegCo/ISD) | `sources/gov_sources.yaml` | High | ~1,500 h (est.) |
| HK Cantonese radio drama (廣播劇) | `sources/drama_sources.yaml` | Low–Medium | ~250 h (est.) |
| HK university lectures | `sources/edu_sources.yaml` | High | ~210 h (est.) |

RTHK publishes on YouTube under `@RTHK` plus sub-channels (handle updated 2026-07-19 from
the retired `@rthkhongkong`) — target programs with multiple presenters and diverse styles.

The six categories below RTHK/YouTube/podcast were seeded 2026-07-20 (T31) from online
research — channel handles and volume estimates only, all at `status: "evaluate"`.
`gov` (LegCo, 100+ unique speakers) and `edu` (HKMU/CUHK/HKU) are the highest-confidence
candidates. `drama` carries extra filter-yield risk: BGM and SFX under dialogue commonly
suppress DNSMOS — see that file's header caution. `radio`'s Commercial/Metro entries are
YouTube-clip-only; their full show archives are paywalled apps and out of scope.

## `status: evaluate` is provenance metadata, NOT a download gate

Corrected 2026-07-20 (`DECISIONS.md` same date). `ingest.download`'s
`discover_active_entries()` only excludes `skip` / `done` / `paused` — `evaluate` entries are
downloaded exactly like `active` ones.

This is intentional. No human listening step gates these sources (the owner does not do
manual per-source review), and none is needed: the expensive GPU stages are already
protected automatically, per raw file and regardless of source, by `lang_screen.auto`
(rejects Mandarin-dominant raw files before `segment.diarize` ever runs) and `pregate.snr`
(rejects low-SNR/DNSMOS segments before `asr.transcribe` spends GPU time). A source-level
pre-approval gate would just duplicate that per-file screening one layer up, for no added
protection.

Legacy-corpus re-ingest is long resolved; filename lists are archived at
`metadata/legacy_filenames/*.txt` (see `DECISIONS.md`).

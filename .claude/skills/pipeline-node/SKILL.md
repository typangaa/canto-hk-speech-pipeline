---
name: pipeline-node
description: "Conventions, code template, and pre-flight checklist for writing or editing a DAG node in pipeline/nodes/*.py — conn injection, provenance anti-join discovery, CLI + RUN_MANY_ADAPTERS registration, audio I/O rules, file naming, and the catalog schema-edit traps. Load before adding a node or changing an existing node's discovery or write path."
---

# Writing a pipeline node

## Template

```python
"""
pipeline/nodes/example.py
example.thing DAG node -- one-line description of what it discovers and writes.
"""

async def run_example_thing(*, conn=None, batch_size: int = 5000, limit: int | None = None) -> dict:
    """conn: optional pre-opened DuckDB connection (or cursor) -- pass one when running
    alongside other nodes under `pipe run-many`. Defaults to a fresh self-managed
    connect() for standalone `pipe run example.thing` usage."""
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()                       # never call connect() if one was passed
    rows = discover(conn)                          # anti-join on your OWN provenance tag
    if limit:
        rows = rows[:limit]
    run_id = new_run_id("example.thing")
    for batch in chunks(rows, batch_size):
        out = [{"id": r.id, ..., "provenance": "example_thing"} for r in batch]
        upsert_rows(conn, "your_table", out, ["id"])  # INSERT OR REPLACE
        record_batch(conn, run_id, "example.thing", [r["id"] for r in out], "ok")
    return {"processed": len(rows), "errors": 0, "run_id": run_id}
```

## Checklist

- **`conn=None` injection.** Every `run_*()` takes `conn=None` and does `conn = conn or
  connect()`. Register the node in `RUN_MANY_ADAPTERS` in `pipeline/cli.py`, and add a
  `tests/test_run_many.py` regression test asserting `connect()` is never called when `conn`
  is passed (the existing tests monkeypatch `connect` to raise).
- **Discovery anti-joins on `provenance`, not bare row existence.** Several tables
  (`filters`, `g2p`, `tiers`, `raw_segments`) were pre-populated by the one-time P0 import of
  the old manifest (455,299 rows), so a bare "does a row exist" anti-join finds zero work
  forever. Tag every write with your own `provenance` value and anti-join on that value.
- **A per-item completion marker beats a data-table anti-join** when a node can legitimately
  produce zero output rows for an input (no sidecar found, nothing to import). Otherwise
  those inputs are rescanned on every run forever. `raw_segments` plays this role for
  `segment.diarize`/`segment.vad_cut`; `recording_turns_scan` for `speaker.turns`.
- **Register the CLI subcommand** in `pipeline/cli.py`, and verify the exact registered name
  before referencing it anywhere (it is `lang_screen.auto`, not `lang.screen`).
- **Logging** to `metadata/logs/{node_name}.log` via the standard `logging.basicConfig` pattern.
- **Never partial-write a shared table.** If two nodes produce different parts of one table's
  columns, keep separate tables and let exactly one downstream node merge them —
  `upsert_rows()` is `INSERT OR REPLACE`, so partial writes clobber each other.
- **Test with `--limit N` against the real catalog before a full backlog run.** This is how
  most real bugs in this project were actually caught, not by unit tests alone.

## Catalog schema edits (`pipeline/catalog/schema.sql`)

Additive only: `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` / `CREATE TABLE IF NOT EXISTS`.

**Trap**: `init_schema()` strips only *full-line* `--` comments before splitting the file on
semicolons. A **trailing inline comment containing a semicolon** silently fragments the
statement and surfaces later as an opaque `ParserException: syntax error at end of input`.
Never put a `;` inside a trailing comment.

Verify a schema edit with a throwaway in-memory DB before touching the real catalog:

```bash
.venv/bin/python3 -c "
import duckdb
from pipeline.catalog.catalog import init_schema
c = duckdb.connect(':memory:'); init_schema(c)
print(c.execute('PRAGMA table_info(your_new_table)').fetchall())"
```

## Audio I/O

48 kHz mono lossless — FLAC for new segments; legacy 16-bit PCM WAV is not re-encoded. Use
`soundfile` (it reads both). `pipeline/audio/bus.py` falls back to an ffmpeg pipe for
containers `libsndfile` can't open (`.webm`, `.m4a`). VAD / diarization / ASR / DNSMOS need
16 kHz internally: generate a *transient* 16 kHz copy and discard it. Never overwrite a
48 kHz master with a downsampled or lossy-recompressed version.

## File naming and paths

```
raw:      {YYYYMMDD}_{program_slug}_{video_id}.{ext}             (native bestaudio container)
segments: {YYYYMMDD}_{program_slug}_{video_id}_seg{N:05d}.flac   (new) / .wav (legacy)
```

Raw lives under `/mnt/Drive2/canto-corpus/data/raw/`. Segments are 3-way sharded across
`/mnt/Drive{2,3,4}/canto/segments/` — always derive the shard via
`config/storage_layout.py:shard_index()` / `shard_root()`, never hand-pick one.
`config/storage_layout.yaml` is the SSOT for every data path; the repo-local `data/`
directory is not.

"Filtered" is not a physical copy — `filters.pass` in the catalog is the authoritative
signal, and `segments.audio_path` is read directly wherever it lives on its shard.

## Running things

Use `.venv/bin/python3` — the system python has no `duckdb` and no GPU torch.
Never print secrets or full filesystem paths into logs that leave the machine.

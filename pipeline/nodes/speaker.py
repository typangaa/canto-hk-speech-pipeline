"""
pipeline/nodes/speaker.py
=========================
Two DAG nodes for the Cantonese speech-corpus pipeline:

  speaker.embed   — ensures every ``segments`` row has a matching row in
                    ``speaker_embeddings`` (one ECAPA-TDNN d-vector .npy file
                    reference per segment).

  speaker.cluster — cross-file speaker clustering: loads all embeddings for
                    each source, runs agglomerative clustering, and writes one
                    row per segment into ``speakers``.

-------------------------------------------------------------------------------
Design decisions and rationale
-------------------------------------------------------------------------------

(a) Hybrid reuse-first design for speaker.embed
    A random 2 000-sample check against the live catalog (455 299 rows) found
    that 100 % of ``segments.audio_path`` values already have a matching
    ``<path>.embed.npy`` sidecar on disk, written by the legacy
    ``scripts/08_speaker_id.py``.  Running a full ECAPA-TDNN GPU pass over
    455 k files would waste 10-20 GPU-hours for no gain.  Instead we use a
    three-phase approach:

      1. Discovery (SQL anti-join): find segments not yet in
         ``speaker_embeddings``.
      2. Cheap reuse pass (CPU, thread pool): for every discovered segment,
         check whether the sidecar ``.embed.npy`` file exists on disk.  On a
         hit, upsert immediately with ``provenance='legacy_reused'`` — no
         file content validation (too expensive at this scale; trust the file
         exists = valid, same spirit as bus.py's zero-cost passthrough decode).
      3. GPU fallback: only for the (expected tiny or zero) remainder that has
         no cached sidecar, spawn one ECAPA-TDNN worker per device.  If the
         missing list is empty we skip all subprocess spawning entirely.

    Discovery is scoped off ``segments`` directly (not gated on
    ``filters.pass = TRUE`` the way g2p is) because ``segments`` already IS
    the legacy already-filtered-passing corpus (imported wholesale from
    manifest.jsonl in P0) — unlike g2p's text-domain gate, which specifically
    waits for a segment to be re-decided by the new filter.decide node.
    Speaker embedding is an audio-only operation independent of that text
    re-filtering status.

(b) Two separate tables: speaker_embeddings and speakers
    Splitting the embedding reference from the cluster assignment follows the
    upsert-clobbering precedent established elsewhere in the pipeline: if both
    lived in one table, re-running speaker.embed would clobber speaker_id
    columns written by speaker.cluster, and vice-versa. speaker.embed is the
    sole writer of speaker_embeddings; speaker.cluster is the sole writer of
    speakers — each always writes its full row, so INSERT OR REPLACE never
    clobbers a column the other node owns.

(c) speaker.cluster recomputes the whole scope every run
    Agglomerative clustering is a global, order-dependent algorithm. Adding
    even one new embedding can shift every cluster boundary. Incremental
    per-item discovery makes no sense here: the only correct strategy is to
    reload every in-scope embedding and recluster from scratch. This mirrors
    the legacy script's behaviour (which always reclusters on every
    invocation) and is safe because ``upsert_rows`` does ``INSERT OR REPLACE``,
    so stale rows are simply overwritten. T39 Phase 2 (2026-07-25,
    docs/SPEAKER_RECLUSTER_PLAN.md) changed what "scope" means: originally
    each source was an independent flat-clustering boundary; now Stage 1
    groups within a recording and Stage 2 links every group globally across
    every source in scope, so the same presenter appearing on two sources
    lands in one speaker_id. ``sources=`` still restricts which segments are
    loaded (e.g. a single-source pilot), it just no longer creates a
    clustering boundary between sources both present in scope.
    T40 (2026-07-26) then split the single calibrated threshold in two,
    because Stage 1b and Stage 2 compare in different spaces (segments vs
    pooled group centroids), and narrowed the cannot-link constraint to
    path-1a groups only — see STAGE1_SPLIT_COSINE/STAGE2_MERGE_COSINE and
    stage1_within_recording's docstring.

(d) Golden-parity note
    Because speaker.embed writes exactly the same sidecar files (same path
    convention, same ECAPA-TDNN model and weights, same 16 kHz resampling) as
    the legacy script, and speaker.cluster ports ``cluster_embeddings()``
    verbatim (same threshold, same sklearn back-end), the *co-clustering*
    results should closely match the legacy ``segments.speaker_id`` column.
    However, the integer cluster IDs themselves are arbitrary 0-based labels
    whose numbering is sensitive to data order and sklearn's internal sort.
    Do NOT compare speaker_id *strings* for parity — compare which segments
    end up in the same cluster (confusion-matrix / co-clustering approach).

(e) Resampler consistency
    The GPU fallback worker resamples to 16 kHz using
    ``torchaudio.transforms.Resample`` — the same method the legacy script
    used in ``extract_embedding()`` — rather than soxr (used by bus.py).
    Matching the legacy resampler exactly keeps freshly-computed embeddings
    comparable to legacy-reused ones in the same clustering pass.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import numpy as np
import torch

from pipeline.workers.gpu_base import GPUWorkerBase

log = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent.parent  # repo root

# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _batches(rows: list, size: int):
    """Yield successive fixed-size slices of *rows*."""
    for i in range(0, len(rows), size):
        yield rows[i : i + size]


# ===========================================================================
# speaker.embed
# ===========================================================================

EMBED_DISCOVER_SQL = """
    SELECT s.id, s.source, s.audio_path
    FROM segments s
    LEFT JOIN speaker_embeddings se ON s.id = se.id
    WHERE se.id IS NULL
    ORDER BY s.source, s.id
"""


def discover_embed(conn) -> list[tuple]:
    """Return (id, source, audio_path) for segments not yet in speaker_embeddings."""
    return conn.execute(EMBED_DISCOVER_SQL).fetchall()


EXISTING_EMBED_SQL = """
    SELECT se.id, se.source, s.audio_path, se.embedding_ref
    FROM speaker_embeddings se
    JOIN segments s ON s.id = se.id
    WHERE se.embedding_ref IS NOT NULL
    ORDER BY se.source, se.id
"""


def discover_stale_embed(conn) -> list[tuple]:
    """Return (id, source, audio_path, embedding_ref) for every existing
    speaker_embeddings row with a non-null ref — candidates for the on-disk
    existence check in run_speaker_embed(verify_existing=True).

    Why this exists: unlike asr_agreement.model_count or filters/tiers'
    provenance-tagged anti-join, there is no cheap catalog-only signal for
    "this row's sidecar file got deleted out from under it" — the 2026-07
    `filtered/` tree retirement (§7.3) silently orphaned 455k+ embedding_ref
    values that still point inside that now-deleted tree. Checking file
    existence needs a disk stat per row, so it is opt-in (verify_existing
    flag) rather than run on every invocation — normal runs only need the
    cheap discover_embed() anti-join.
    """
    return conn.execute(EXISTING_EMBED_SQL).fetchall()


def _check_sidecar(row: tuple) -> tuple[str, str, str | None]:
    """I/O task: check whether <audio_path>.embed.npy exists.

    Returns (id, source, sidecar_path_str_or_None).
    Designed to be called inside a ThreadPoolExecutor (GIL-released Path.exists).
    """
    seg_id, source, audio_path = row
    sidecar = Path(audio_path).with_suffix(".embed.npy")
    return (seg_id, source, str(sidecar) if sidecar.exists() else None)


async def run_speaker_embed(
    devices: list[str],
    *,
    conn=None,
    gpu_policy: str = "cap",
    batch_size: int = 5000,
    mem_fraction: float | None = 0.15,
    limit: int | None = None,
    verify_existing: bool = False,
) -> dict:
    """Supervisor coroutine for the speaker.embed DAG node.

    Phase 0 (opt-in, verify_existing=True) — stale-ref repair: stat every
               existing speaker_embeddings.embedding_ref on disk; any row
               whose file is missing (e.g. orphaned by the 2026-07
               filtered/ tree retirement) is re-queued using the segment's
               CURRENT audio_path, so it flows through the normal Phase 2/3
               pass below exactly like a brand-new segment.
    Phase 1 — discovery (SQL anti-join).
    Phase 2 — cheap reuse pass: parallel disk-existence checks for legacy
               sidecar .embed.npy files; on hit, upsert with
               provenance='legacy_reused' without touching the file contents.
    Phase 3 — GPU fallback: only for the remainder without a cached sidecar,
               spawn one ECAPA-TDNN worker subprocess per device.  Skipped
               entirely when the remainder is empty.

    conn: optional pre-opened DuckDB connection (or cursor) — pass one when
    running alongside other nodes under `pipe run-many` (see filter.py's
    run_filter_acoustic docstring for the rationale). Defaults to a fresh
    self-managed connect() for standalone `pipe run speaker.embed` usage.
    """
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch
    from pipeline.orchestrator.pools import PoolRegistry
    from pipeline.orchestrator.resources import GpuPolicy, Sampler
    from pipeline.orchestrator.worker import spawn_worker

    conn = conn or connect()
    rows = discover_embed(conn)

    if verify_existing:
        existing = discover_stale_embed(conn)
        io_workers = min(32, (os.cpu_count() or 4) * 4)
        log.info(
            f"speaker.embed: verify_existing - stat'ing {len(existing)} "
            f"existing embedding_ref files with {io_workers} I/O threads ..."
        )
        with ThreadPoolExecutor(max_workers=io_workers) as pool:
            exists_flags = list(pool.map(lambda r: Path(r[3]).exists(), existing))
        stale = [
            (seg_id, source, audio_path)
            for (seg_id, source, audio_path, _ref), ok in zip(existing, exists_flags)
            if not ok
        ]
        log.info(
            f"speaker.embed: verify_existing found {len(stale)}/{len(existing)} "
            f"rows with a missing embedding_ref file, re-queuing for recompute"
        )
        rows = rows + stale

    if limit:
        rows = rows[:limit]
    log.info(f"speaker.embed: {len(rows)} segments need speaker_embeddings rows")
    if not rows:
        return {"reused": 0, "gpu_computed": 0, "errors": 0}

    run_id = new_run_id("speaker.embed")
    t0 = time.time()

    # -----------------------------------------------------------------------
    # Phase 2 — cheap reuse pass (thread pool, I/O-bound)
    # -----------------------------------------------------------------------
    reuse_rows: list[dict] = []
    missing: list[tuple] = []  # (id, source, audio_path) with no sidecar

    io_workers = min(32, (os.cpu_count() or 4) * 4)
    log.info(f"speaker.embed: checking {len(rows)} sidecar .embed.npy files "
             f"with {io_workers} I/O threads ...")

    with ThreadPoolExecutor(max_workers=io_workers) as pool:
        for batch in _batches(rows, batch_size):
            results = list(pool.map(_check_sidecar, batch))
            hits = [(seg_id, source, sidecar) for seg_id, source, sidecar in results if sidecar]
            misses = [
                (seg_id, source, audio_path)
                for (seg_id, source, audio_path), (_, _, sidecar) in zip(batch, results)
                if sidecar is None
            ]
            missing.extend(misses)
            if hits:
                upsert_batch = [
                    {
                        "id": seg_id,
                        "source": source,
                        "embedding_ref": sidecar,
                        "provenance": "legacy_reused",
                    }
                    for seg_id, source, sidecar in hits
                ]
                upsert_rows(conn, "speaker_embeddings", upsert_batch, ["id"])
                record_batch(
                    conn, run_id, "speaker.embed",
                    [r["id"] for r in upsert_batch], "ok",
                )
                reuse_rows.extend(upsert_batch)
            log.info(
                f"speaker.embed reuse pass: {len(reuse_rows)}/{len(rows)} reused, "
                f"{len(missing)} still missing"
            )

    log.info(
        f"speaker.embed: reuse pass complete - "
        f"{len(reuse_rows)} legacy-reused, {len(missing)} need GPU"
    )

    # -----------------------------------------------------------------------
    # Phase 3 — GPU fallback (only if there are remaining rows)
    # -----------------------------------------------------------------------
    gpu_computed = 0
    errors = 0

    if missing:
        log.info(f"speaker.embed: spawning GPU worker(s) for {len(missing)} segments ...")

        registry = PoolRegistry()
        pool_names = []
        for dev in devices:
            pool_name = f"gpu.{dev.split(':')[1]}" if dev.startswith("cuda") else "cpu"
            registry.register(pool_name, target=1)
            pool_names.append(pool_name)

        handles = {}
        for dev, pool_name in zip(devices, pool_names):
            cmd = [
                sys.executable, "-m", "pipeline.nodes.speaker",
                "--device", dev,
            ]
            if mem_fraction is not None and dev.startswith("cuda"):
                cmd += ["--mem-fraction", str(mem_fraction)]
            handle = await spawn_worker(cmd)
            await handle.wait_ready(timeout=180.0)
            handles[pool_name] = handle
            log.info(f"speaker.embed worker ready: {pool_name} -> {dev} (pid={handle.pid})")

        gpu_policies = {
            name: GpuPolicy(gpu_policy) for name in pool_names if name.startswith("gpu.")
        }
        sampler = Sampler(
            registry, gpu_policies,
            own_pids=lambda: {h.pid for h in handles.values()},
            poll_interval=2.0,
        )
        sampler_task = asyncio.create_task(sampler.run())

        queue: asyncio.Queue = asyncio.Queue()
        for batch in _batches(missing, batch_size):
            queue.put_nowait(batch)

        async def worker_loop(pool_name: str, handle) -> None:
            nonlocal gpu_computed, errors
            pool = registry.get(pool_name)
            while True:
                try:
                    batch = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                # Map id -> source for upsert construction
                meta = {r[0]: r[1] for r in batch}  # id -> source
                items = [{"id": r[0], "path": r[2]} for r in batch]

                async with pool.acquire():
                    await handle.send_task(f"{pool_name}-{gpu_computed}", items)
                    try:
                        result = await handle.read_message(timeout=600.0)
                    except Exception as e:
                        log.error(f"{pool_name}: batch read failed: {e}")
                        errors += len(batch)
                        queue.task_done()
                        continue

                if result["type"] == "error":
                    log.error(f"{pool_name}: worker error: {result['error']}")
                    errors += len(batch)
                    queue.task_done()
                    continue

                out_rows = [
                    {
                        "id": r["id"],
                        "source": meta[r["id"]],
                        "embedding_ref": r["embedding_ref"],
                        "embedding": r["embedding"],
                        "provenance": "speaker_embed_node",
                    }
                    for r in result["rows"]
                ]
                # Always-write-a-row for failures: provenance='read_failed',
                # embedding_ref=None so that discovery never resurfaces them.
                skipped_rows = [
                    {
                        "id": sid,
                        "source": meta[sid],
                        "embedding_ref": None,
                        "embedding": None,
                        "provenance": "read_failed",
                    }
                    for sid in result.get("skipped_ids", [])
                ]
                if skipped_rows:
                    log.warning(
                        f"{pool_name}: {len(skipped_rows)} unreadable segment(s), "
                        f"marked provenance=read_failed: "
                        f"{[r['id'] for r in skipped_rows][:5]}"
                    )
                all_rows = out_rows + skipped_rows
                if all_rows:
                    upsert_rows(conn, "speaker_embeddings", all_rows, ["id"])
                    record_batch(
                        conn, run_id, "speaker.embed",
                        [r["id"] for r in out_rows], "ok",
                        metrics=result.get("metrics"),
                    )
                    if skipped_rows:
                        record_batch(
                            conn, run_id, "speaker.embed",
                            [r["id"] for r in skipped_rows],
                            "error", error="unreadable audio file",
                        )

                gpu_computed += len(out_rows)
                errors += len(skipped_rows)
                queue.task_done()

                total_done = len(reuse_rows) + gpu_computed + errors
                if total_done and total_done % (batch_size * 5) < batch_size:
                    rate = (gpu_computed + errors) / (time.time() - t0)
                    log.info(
                        f"speaker.embed GPU: {gpu_computed} computed, "
                        f"{errors} errors ({rate:.1f}/s), "
                        f"pools={registry.snapshot()}"
                    )

        await asyncio.gather(*(
            worker_loop(pool_name, handles[pool_name]) for pool_name in pool_names
        ))

        sampler.stop()
        await asyncio.gather(sampler_task, return_exceptions=True)
        for handle in handles.values():
            await handle.shutdown()

    elapsed = time.time() - t0
    total = len(reuse_rows) + gpu_computed
    log.info(
        f"speaker.embed DONE: {len(reuse_rows)} legacy-reused + "
        f"{gpu_computed} GPU-computed = {total} total, "
        f"{errors} errors, {elapsed:.0f}s, run_id={run_id}"
    )
    return {
        "reused": len(reuse_rows),
        "gpu_computed": gpu_computed,
        "errors": errors,
        "run_id": run_id,
    }


# ---------------------------------------------------------------------------
# speaker.embed GPU worker (subprocess, JSONL stdio protocol)
# ---------------------------------------------------------------------------

def _load_and_resample_for_embed(item: dict) -> tuple[str, "torch.Tensor", str] | None:
    """I/O + CPU resample only (no GPU/model work) — designed to run inside a
    ThreadPoolExecutor (torchaudio.load releases the GIL during disk I/O), so
    many segments load/resample concurrently while the GPU worker's single
    Python thread would otherwise sit idle waiting on disk one item at a time.
    This is exactly the preprocessing forward_batch used to do inline; moving
    it out doesn't change any per-item numerical result, only when/where it
    runs, so embedding-space parity with the legacy script is unaffected.

    Returns (id, wav, sidecar_path) or None on read failure.
    """
    import torchaudio

    seg_id = item["id"]
    audio_path = item["path"]
    sidecar = str(Path(audio_path).with_suffix(".embed.npy"))
    try:
        wav, sr = torchaudio.load(str(audio_path))
        if sr != 16000:
            resampler = torchaudio.transforms.Resample(sr, 16000)
            wav = resampler(wav)
        if wav.shape[0] > 1:
            wav = wav.mean(0, keepdim=True)
        return (seg_id, wav, sidecar)
    except Exception as e:
        log.warning(f"EmbedWorker: read/resample fail {audio_path}: {e}")
        return None


class EmbedWorker(GPUWorkerBase):
    """ECAPA-TDNN embedding worker.

    Loaded once per subprocess invocation. Audio I/O + 16 kHz resample
    (``torchaudio.transforms.Resample`` — intentionally NOT soxr, to match the
    resampler used by the legacy ``scripts/08_speaker_id.py:extract_embedding()``
    for embedding-space consistency) happens in worker_main()'s parallel
    ThreadPoolExecutor pass, BEFORE forward_batch() — see
    _load_and_resample_for_embed(). forward_batch() itself only does the
    GPU-bound encode_batch() call plus the .npy sidecar write, so the GPU is
    never left waiting on serialized disk I/O between items.
    """

    def load_model(self):
        from speechbrain.inference.speaker import EncoderClassifier

        if str(self.device).startswith("cuda"):
            torch.cuda.set_device(self.device)

        log.info(f"EmbedWorker: loading ECAPA-TDNN on {self.device} ...")
        encoder = EncoderClassifier.from_hparams(
            source="speechbrain/spkrec-ecapa-voxceleb",
            run_opts={"device": str(self.device)},
            savedir=str(ROOT / ".cache" / "speechbrain"),
        )
        log.info(f"EmbedWorker: encoder loaded on {self.device}")
        return encoder

    def forward_batch(self, items: list[tuple]) -> list[dict]:
        """Compute embeddings for *items* (list of (id, wav, sidecar_path)
        pre-loaded by _load_and_resample_for_embed via worker_main's I/O pool).

        The embedding is saved to <path>.embed.npy as a side-effect (same
        sidecar convention as the legacy script).
        Returns list of {id, embedding_ref} dicts (or {id, _failed: True}).
        """
        results = []
        for seg_id, wav, sidecar in items:
            try:
                with torch.no_grad():
                    emb = self.model.encode_batch(wav)  # (1, 1, D)
                emb_np = emb.squeeze().cpu().numpy().astype(np.float32)
                np.save(sidecar, emb_np)
                results.append({
                    "id": seg_id,
                    "embedding_ref": sidecar,
                    "embedding": emb_np.tolist(),
                })
            except Exception as e:
                log.error(f"EmbedWorker: encode failed for {seg_id}: {e}")
                # Signal skip — supervisor will write a read_failed row.
                results.append({"id": seg_id, "_failed": True})
        return results


def worker_main() -> None:
    """Subprocess entry point for the speaker.embed GPU worker.

    Reads JSONL task messages from stdin, writes JSONL results to stdout.
    Protocol mirrors label_music.py exactly.
    """
    ap = argparse.ArgumentParser(description="speaker.embed GPU worker")
    ap.add_argument("--device", default="cuda:0")
    ap.add_argument("--mem-fraction", type=float, default=None)
    ap.add_argument("--io-workers", type=int, default=min(32, (os.cpu_count() or 4) * 4),
                     help="I/O threads for parallel torchaudio.load+resample "
                          "ahead of the (serialized) GPU encode step")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    # Cap torch's own intra-op thread pool to 1. torch.set_num_threads() is a
    # process-global setting (not per-Python-thread) — without this, every
    # torchaudio.transforms.Resample call inside the io_pool below spins up
    # its own OpenMP/MKL thread pool sized to all visible cores, and with
    # --io-workers concurrent Python threads each doing that, the process
    # oversubscribes to ~armies of native threads (observed: 890 OS threads
    # for a 32-worker pool) fighting each other for the same physical cores
    # instead of genuinely parallelizing. One torch thread per Python thread
    # + --io-workers Python threads = real, bounded parallelism.
    torch.set_num_threads(1)

    # fp16=False: SpeechBrain's encode_batch is float32 internally; forcing
    # fp16 here would corrupt the embeddings.
    worker = EmbedWorker(args.device, mem_fraction=args.mem_fraction, fp16=False)
    io_pool = ThreadPoolExecutor(max_workers=args.io_workers)
    log.info(f"speaker.embed worker: {args.io_workers} I/O threads for audio load+resample")

    def emit(msg: dict) -> None:
        sys.stdout.write(json.dumps(msg, ensure_ascii=False) + "\n")
        sys.stdout.flush()

    emit({
        "type": "ready",
        "node": "speaker.embed",
        "pid": os.getpid(),
        "proto": 1,
    })

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        msg = json.loads(line)
        if msg["type"] == "shutdown":
            break
        if msg["type"] != "task":
            continue

        task_id = msg["task_id"]
        items = msg["items"]
        t0 = time.time()
        try:
            # Parallel I/O pass (disk read + CPU resample) across all items in
            # this batch, BEFORE the GPU-bound encode step — this is the fix
            # for the GPU sitting idle while torchaudio.load() ran serially
            # one item at a time (see _load_and_resample_for_embed docstring).
            loaded = list(io_pool.map(_load_and_resample_for_embed, items))
            read_failed_ids = [items[i]["id"] for i, r in enumerate(loaded) if r is None]
            kept = [r for r in loaded if r is not None]

            raw_results = worker.infer_with_oom_halving(kept) if kept else []
            rows = [r for r in raw_results if not r.get("_failed")]
            skipped_ids = read_failed_ids + [r["id"] for r in raw_results if r.get("_failed")]
            elapsed = time.time() - t0
            emit({
                "type": "result",
                "task_id": task_id,
                "rows": rows,
                "skipped_ids": skipped_ids,
                "metrics": {
                    "items_s": round(len(rows) / elapsed, 2) if elapsed > 0 else 0.0
                },
            })
        except Exception as e:
            emit({"type": "error", "task_id": task_id, "error": str(e), "retryable": True})

    io_pool.shutdown(wait=False)


# ===========================================================================
# speaker.cluster -- T39 Phase 2 (docs/SPEAKER_RECLUSTER_PLAN.md): two-stage
# clustering. Stage 1 groups embeddings within a single recording (free tag
# grouping where legacy diarization tags survive, else exact agglomerative
# clustering scoped to that one recording -- always cheap, since every segment
# in a recording shares one mic/room/channel). Stage 2 links those
# recording-speaker groups globally, across every source in scope, subject to
# a cannot-link constraint (two groups from the same recording are, by
# diarization's own evidence, different people and must never merge). This
# replaces the old single-stage per-source flat clustering, whose
# distance_threshold=0.25 (cosine >= 0.75 merge) sat far above the corpus's
# measured 0.55 operating point and whose >12,000-embedding sample-then-assign
# fallback produced ~2-3-point "centroids" with no rejection option --
# together a measured 6.9x speaker_id over-split (see plan doc §1.4).
# ===========================================================================

# Frozen calibration constants (metadata/labels/speaker_calibration.json) --
# same versioned-constants discipline as pause_calibration.json
# (docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md): do not hand-edit the JSON without a
# new owner decision backed by a trial-set re-run.
SPEAKER_CALIBRATION_PATH = ROOT / "metadata" / "labels" / "speaker_calibration.json"


def _load_speaker_calibration(path: Path = SPEAKER_CALIBRATION_PATH) -> dict:
    if not path.exists():
        raise FileNotFoundError(
            f"speaker_calibration.json not found at {path} -- T39 Phase 2's frozen "
            f"stage1_split_cosine/stage2_merge_cosine/centroid_audit_cosine constants "
            f"are required, see "
            f"docs/SPEAKER_RECLUSTER_PLAN.md §3"
        )
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


_SPK_CALIBRATION = _load_speaker_calibration()
# T40 (2026-07-26): v1 used ONE constant for two different comparison spaces.
# Stage 1b compares individual segment embeddings; Stage 2 compares POOLED
# GROUP CENTROIDS, where averaging ~N segments shrinks within-speaker noise and
# moves the whole genuine/impostor curve. Measured on the same trial set, the
# single v1 value (0.55) was simultaneously too STRICT for Stage 1b (segment
# FRR 10.66% -- fragmenting untagged recordings) and too LOOSE for Stage 2
# (group FAR 8.57% vs the ~1% the design intent called for -- merge-biased,
# the opposite of what the plan doc specified). Two spaces, two constants.
# See metadata/labels/speaker_calibration.json's `supersedes` block.
STAGE1_SPLIT_COSINE: float = _SPK_CALIBRATION["stage1_split_cosine"]
STAGE2_MERGE_COSINE: float = _SPK_CALIBRATION["stage2_merge_cosine"]
CENTROID_AUDIT_COSINE: float = _SPK_CALIBRATION["centroid_audit_cosine"]
SPEAKER_CALIBRATION_VERSION: int = _SPK_CALIBRATION["version"]
# AgglomerativeClustering wants a distance, not a similarity.
STAGE1_DISTANCE_THRESHOLD: float = round(1.0 - STAGE1_SPLIT_COSINE, 10)  # 0.541
STAGE2_DISTANCE_THRESHOLD: float = round(1.0 - STAGE2_MERGE_COSINE, 10)  # 0.312

# Stage 0 centroid-quality pre-filter (plan doc §5 Stage 0): a segment failing
# pregate (SNR/DNSMOS) or sitting at the short end of the 3-20s duration range
# doesn't get to pollute the pooled centroid its group is measured against --
# it is still assigned to that group's cluster afterward, same as every other
# member. This cutoff is a plain judgment call (closer to the 3s floor than
# the 20s ceiling), not a calibrated constant -- unlike the two stage
# thresholds it
# carries no trial-set backing and can be adjusted freely without a re-run.
CENTROID_QUALITY_MIN_DURATION_SEC = 5.0

CLUSTER_DISCOVER_SQL = """
    SELECT DISTINCT source
    FROM speaker_embeddings
    ORDER BY source
"""


def discover_cluster(conn) -> list[str]:
    """Return distinct source values present in speaker_embeddings."""
    return [row[0] for row in conn.execute(CLUSTER_DISCOVER_SQL).fetchall()]


CLUSTER_LOAD_SQL = """
    SELECT se.id, s.recording_key, se.embedding, se.embedding_ref,
           st.speaker_tag, p.pass AS pregate_pass, s.duration_sec
    FROM speaker_embeddings se
    JOIN segments s ON s.id = se.id
    LEFT JOIN segment_turns st ON st.id = se.id
    LEFT JOIN pregate p ON p.id = se.id
    WHERE se.source = ANY(?)
      AND (se.embedding IS NOT NULL OR se.embedding_ref IS NOT NULL)
      AND s.recording_key IS NOT NULL
    ORDER BY s.recording_key, se.id
"""


def _centroid_cosines(emb_norm: np.ndarray, labels: np.ndarray) -> np.ndarray:
    """Per-point cosine similarity to its own cluster's renormalized-mean centroid.

    Used as the FINAL step of the Stage 1/Stage 2 pipeline (T39 Phase 2):
    called once, over every in-scope segment's embedding and its final global
    cluster label, so "cosine to cluster centroid" means the segment's cosine
    to its own FINAL speaker's centroid -- unchanged from its original T9
    definition, just now fed final (post Stage-2) labels instead of a single
    flat clustering pass's labels. O(N) after an O(K) centroid pass (K = number
    of clusters), cheap relative to clustering itself. `emb_norm` must already
    be L2-normalized (cosine == dot product). Audit-only field -- see
    filter.py, which never gates on it (T9's gating attempt was reverted).
    """
    from sklearn.preprocessing import normalize

    n = len(emb_norm)
    cosines = np.empty(n, dtype=np.float64)
    for c in np.unique(labels):
        idx = labels == c
        centroid = normalize(emb_norm[idx].mean(axis=0, keepdims=True))[0]
        cosines[idx] = emb_norm[idx] @ centroid
    # Singleton clusters (a point against its own renormalized centroid)
    # should be exactly 1.0, but float32 embeddings normalized through
    # float64 math can overshoot by ~1e-7 -- clip so callers (and the
    # `speakers.centroid_cosine >= -1 AND <= 1` invariant) never see that.
    return np.clip(cosines, -1.0, 1.0)


def stage1_within_recording(
    emb_norm: np.ndarray,
    recording_keys: list[str],
    speaker_tags: list[str | None],
    threshold: float = STAGE1_DISTANCE_THRESHOLD,
) -> tuple[np.ndarray, list[str], np.ndarray]:
    """Stage 1 (plan doc §5): assign each segment to a recording-scoped group.

    1a -- segments carrying a real `segment_turns.speaker_tag` within a
    recording group by that tag directly (free, exact ground truth).
    1b -- segments in the same recording with no tag get exact
    AgglomerativeClustering(distance_threshold, metric='cosine',
    linkage='average') among themselves only. Every segment in a recording
    shares one mic/room/channel, so this local pass is both cheap (median
    ~112 segments/recording corpus-wide) and reliable. A recording can use
    both paths at once (partial tag coverage) -- the untagged remainder
    always falls through to 1b; this is the plan doc §4.3 "known gap" case.

    Parameters
    ----------
    emb_norm: (N, D) L2-normalized embeddings.
    recording_keys: length-N list, one recording_key per segment.
    speaker_tags: length-N list, `segment_turns.speaker_tag` or None.

    Returns
    -------
    (group_id, group_recording_key, group_tagged):
    group_id is an int array of shape (N,), globally unique across every
    recording in scope. group_recording_key[g] is the recording_key every
    member of group g belongs to. group_tagged[g] is True iff group g came
    from path 1a (a real diarization tag).

    group_tagged is what scopes Stage 2's cannot-link constraint (T40,
    2026-07-26). The constraint's justification is "diarization proved these
    are different people" -- which holds for 1a and NOT for 1b, where the
    split came out of the very same cosine metric Stage 2 is about to apply.
    Applying it to 1b output is circular, and worse, permanent: two 1b groups
    of the SAME person in one recording could never be re-merged by Stage 2,
    which is the mechanism behind the residual over-split T39 Phase 2 left
    open (1.87x, plan doc §6). Untagged recordings are 69.4% of the corpus,
    so this is not an edge case; measured 2026-07-26, untagged recordings
    ended up with a median of 8 distinct speaker_ids each (p90 28, max 119)
    against a median of 4 for tagged ones.
    """
    from sklearn.cluster import AgglomerativeClustering

    n = len(emb_norm)
    group_id = np.empty(n, dtype=np.int64)
    group_recording_key: list[str] = []
    group_tagged: list[bool] = []
    next_group = 0

    rec_to_idx: dict[str, list[int]] = {}
    for i, rk in enumerate(recording_keys):
        rec_to_idx.setdefault(rk, []).append(i)

    for rk, idx_list in rec_to_idx.items():
        idxs = np.asarray(idx_list)
        tags = [speaker_tags[i] for i in idx_list]
        tagged_mask = np.array([t is not None for t in tags])

        if tagged_mask.any():
            tag_to_group: dict[str, int] = {}
            for local_i in np.nonzero(tagged_mask)[0]:
                tag = tags[local_i]
                if tag not in tag_to_group:
                    tag_to_group[tag] = next_group
                    group_recording_key.append(rk)
                    group_tagged.append(True)
                    next_group += 1
                group_id[idxs[local_i]] = tag_to_group[tag]

        untagged_idx = idxs[~tagged_mask]
        if len(untagged_idx) == 0:
            continue
        if len(untagged_idx) == 1:
            local_labels = np.zeros(1, dtype=int)
        else:
            local_labels = AgglomerativeClustering(
                n_clusters=None,
                distance_threshold=threshold,
                metric="cosine",
                linkage="average",
            ).fit_predict(emb_norm[untagged_idx])
        for c in np.unique(local_labels):
            group_recording_key.append(rk)
            group_tagged.append(False)
            group_id[untagged_idx[local_labels == c]] = next_group
            next_group += 1

    return group_id, group_recording_key, np.asarray(group_tagged, dtype=bool)


def pooled_centroids(
    emb_norm: np.ndarray,
    group_id: np.ndarray,
    quality_ok: np.ndarray,
) -> np.ndarray:
    """Stage 0 + pooling (plan doc §5 Stage 0 / Stage 1 output): one
    L2-normalized pooled-mean embedding per Stage-1 group.

    Segments where `quality_ok` is False (fails pregate, or sits at the short
    end of the duration range -- see CENTROID_QUALITY_MIN_DURATION_SEC) are
    excluded from the mean so they don't pollute the centroid their group is
    measured against; they are still members of the group and still get
    assigned a final speaker_id downstream, same as everyone else. A group
    with zero quality_ok members (all of them low-quality) falls back to
    using every member -- a centroid must never be undefined.

    Vectorized via np.add.at/np.bincount rather than a per-group Python loop:
    at corpus scale (~44k groups, ~1.2M segments) a naive per-group boolean
    mask over the full array would be O(N*G), far too slow.
    """
    n_groups = int(group_id.max()) + 1 if len(group_id) else 0
    dim = emb_norm.shape[1]

    def _sum_and_count(mask: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        sel = np.nonzero(mask)[0]
        sums = np.zeros((n_groups, dim), dtype=np.float64)
        np.add.at(sums, group_id[sel], emb_norm[sel])
        counts = np.bincount(group_id[sel], minlength=n_groups)
        return sums, counts

    q_sums, q_counts = _sum_and_count(quality_ok)
    all_sums, all_counts = _sum_and_count(np.ones(len(group_id), dtype=bool))

    use_quality = q_counts > 0
    sums = np.where(use_quality[:, None], q_sums, all_sums)
    counts = np.maximum(np.where(use_quality, q_counts, all_counts), 1)
    means = sums / counts[:, None]

    from sklearn.preprocessing import normalize
    return normalize(means)


def _enforce_cannot_link(
    labels: np.ndarray,
    group_recording_key: list,
) -> np.ndarray:
    """Deterministic post-process safety net for the Stage 2 cannot-link
    constraint.

    Setting same-recording pairwise distances to 2.0 blocks a DIRECT merge of
    those two leaves, but average linkage recomputes a cluster-to-cluster
    distance as the mean over every underlying point pair -- once a cluster
    accumulates enough OTHER low-distance members, that single 2.0 entry gets
    diluted below distance_threshold and the merge goes through anyway.
    Measured on the real rthk pilot corpus (2026-07-25): 65/596 recordings
    with >=2 real speaker_tags ended up with two distinct tags collapsed into
    one final speaker_id -- i.e. the raw pairwise block is necessary but not
    sufficient. This pass makes the constraint exact: for any final cluster
    containing 2+ entries whose recording_key sets overlap, the first such
    entry (by index -- deterministic, reproducible across runs) keeps the
    cluster's label; every other conflicting entry is split off into its own
    fresh singleton label.

    `group_recording_key` entries are one of three things:
      * a plain str -- a raw Stage-1 group that IS constrained (path 1a: a
        real diarization tag proved it distinct from its recording-mates);
      * ``None`` -- a raw Stage-1 group that is NOT constrained (path 1b:
        the split came from ordinary cosine clustering, which is not evidence
        of two people; see stage1_within_recording's docstring for why
        constraining these was actively harmful);
      * a set/frozenset[str] -- the STAGE2_MAX_GROUPS_EXACT fallback's
        cross-source pass calls this on entries that are themselves
        per-source CLUSTERS, each carrying every CONSTRAINED recording_key
        its member groups came from (possibly empty, if no member was 1a).

    Set-overlap (not equality) is what makes the constraint transitive
    through that rollup: two per-source clusters must never merge if ANY
    recording contributed a constrained group to both -- checking only "is
    this the same single key" would silently let that violation back in (a
    per-source cluster's representative key is just one of potentially many
    it carries). ``None`` maps to the empty set, which never overlaps
    anything, so unconstrained groups simply never trigger a split.
    """
    labels = np.asarray(labels, dtype=np.int64).copy()
    keysets = [
        frozenset()
        if k is None
        else (frozenset(k) if isinstance(k, (set, frozenset)) else frozenset({k}))
        for k in group_recording_key
    ]
    next_label = int(labels.max()) + 1 if len(labels) else 0
    seen: dict[int, list[set]] = {}
    for g in range(len(labels)):
        c = int(labels[g])
        r = keysets[g]
        bucket = seen.setdefault(c, [])
        if any(r & prev for prev in bucket):
            labels[g] = next_label
            seen[next_label] = [r]
            next_label += 1
        else:
            bucket.append(r)
    return labels


# Plan doc §5 Stage 2 memory guard. Measured 2026-07-25: the naive single-pass
# global Stage 2 (one O(G^2) float64 precomputed distance matrix) OOM-killed
# the process on the real corpus-wide run at G=117,902 groups (anon-rss
# ~252GB on a 251GB host, confirmed via dmesg) -- 2.7x the plan doc's ~44k
# estimate. This is a real, measured limit, not theoretical. Past this cap,
# stage2_global_link falls back to the plan doc's own prescribed scheme:
# exact linking within each source first (far smaller per-source group
# counts), then a second exact pass linking the resulting per-source cluster
# centroids across sources (a much smaller N -- one row per final per-source
# speaker, not per recording-speaker group).
STAGE2_MAX_GROUPS_EXACT = 90_000

# Phase C (2026-07-29, docs/SPEAKER_ID_V2_PLAN.md §6.3 option (a)): a
# ParsVoice-convention min-segment gate (>=100 combined segments required for
# a Stage 2 merge) was implemented and corpus-wide tested alongside the 0.80
# threshold below, then REVERTED same-day after measurement showed no usable
# operating point: gate=5/10/30/100 gave 37,769/45,032/54,027/61,004 final
# speakers (vs 21,943 at the old 0.688 threshold with no gate) -- roughly
# linear in the gate value with no plateau, because most real speakers in
# this corpus never accumulate 100 lifetime segments regardless of how many
# recordings they appear in, so the gate was closer to a near-binary
# on/off switch than a tunable calibration knob. See DECISIONS.md 2026-07-29
# for the full 6-point comparison table. Only the threshold change (0.80,
# +43.5% speakers vs 0.688) was kept.


def _exact_cannot_link_cluster(
    pooled: np.ndarray,
    group_recording_key: list,
    threshold: float,
) -> np.ndarray:
    """The actual O(G^2) precomputed-distance agglomerative pass + the
    deterministic _enforce_cannot_link() post-process -- factored out of
    stage2_global_link so it can be called directly for a scope under
    STAGE2_MAX_GROUPS_EXACT, or twice (once per source, once across the
    resulting per-source cluster centroids) when the scope is too large for
    one O(G^2) matrix. Cannot-link constraint: two entries sharing a
    recording_key are, by diarization's own evidence, different people and
    must never merge. Setting their pairwise distance to 2.0 before clustering
    (metric='precomputed') blocks a direct merge but is NOT sufficient under
    average linkage once dilution from other cluster members kicks in -- see
    _enforce_cannot_link's docstring for the measured real-data proof; that
    function's post-process pass is what makes the constraint exact regardless
    of what the raw pre-masking below did or didn't catch.

    `group_recording_key` entries are str / None / set-of-str, exactly as
    documented on _enforce_cannot_link. Pre-masking below is a fast vectorized
    equality check that only applies when no entry is a set (i.e. the direct
    Stage-2 call sites); ``None`` entries get a per-index sentinel so they
    never compare equal to anything, including each other. The
    STAGE2_MAX_GROUPS_EXACT fallback's cross-source pass passes sets, where
    the O(G^2) vectorized equality trick doesn't generalize to set-overlap
    cheaply -- pre-masking is skipped there. Correctness holds either way,
    because _enforce_cannot_link's post-process below is exact regardless of
    whether pre-masking ran.

    Raises MemoryError with a clear message if `pooled` itself still exceeds
    the safe cap -- fail loudly and immediately, not via the OS OOM killer
    taking down the whole process (and, in a shared-connection `run-many`
    context, everything else sharing it) minutes into a run.
    """
    n_groups = len(pooled)
    if n_groups > STAGE2_MAX_GROUPS_EXACT:
        raise MemoryError(
            f"_exact_cannot_link_cluster: {n_groups} groups exceeds "
            f"STAGE2_MAX_GROUPS_EXACT={STAGE2_MAX_GROUPS_EXACT} -- the O(G^2) "
            f"distance matrix would risk another OOM kill (measured: 117,902 "
            f"groups OOM-killed a 251GB host, 2026-07-25). Caller must "
            f"partition further before calling this."
        )
    if n_groups < 2:
        return np.zeros(n_groups, dtype=int)

    from sklearn.cluster import AgglomerativeClustering

    dist = 1.0 - (pooled @ pooled.T)
    np.clip(dist, 0.0, 2.0, out=dist)
    if not any(isinstance(k, (set, frozenset)) for k in group_recording_key):
        # Per-index sentinel for unconstrained (1b) groups: distinct from every
        # real recording_key AND from each other, so `==` never fires for them.
        rk = np.asarray([
            k if isinstance(k, str) else f"\x00unconstrained{i}"
            for i, k in enumerate(group_recording_key)
        ])
        same_recording = rk[:, None] == rk[None, :]
        np.fill_diagonal(same_recording, False)
        dist[same_recording] = 2.0
    np.fill_diagonal(dist, 0.0)

    labels = AgglomerativeClustering(
        n_clusters=None,
        distance_threshold=threshold,
        metric="precomputed",
        linkage="average",
    ).fit_predict(dist)
    return _enforce_cannot_link(labels, group_recording_key)


def stage2_global_link(
    pooled: np.ndarray,
    group_recording_key: list[str],
    group_tagged: np.ndarray | None = None,
    threshold: float = STAGE2_DISTANCE_THRESHOLD,
) -> np.ndarray:
    """Stage 2 (plan doc §5): exact agglomerative linking of every Stage-1
    group's pooled centroid, across every source in scope (no per-source
    boundary -- the same presenter appearing on two sources must land in one
    final speaker_id).

    No sampling: `pooled` already IS the compact, exact representation (one
    row per recording-speaker group, not per segment) -- this is the whole
    point of Stage 1, and is what makes an O(G^2) exact pass affordable where
    an O(N^2) pass over raw segments would not be, UNDER STAGE2_MAX_GROUPS_EXACT.
    Past that cap, falls back to per-source exact linking (source parsed from
    each group_recording_key's `source/stem` prefix) followed by a second
    exact pass linking the resulting per-source cluster centroids across
    sources -- see STAGE2_MAX_GROUPS_EXACT's docstring for why this fallback
    exists (a real measured OOM, not a hypothetical). The cross-source pass
    passes each per-source cluster's FULL recording_key set (every recording
    any of its member groups came from), not a placeholder -- two per-source
    clusters correctly kept apart by cannot-link in the first pass must never
    be allowed to quietly re-merge here just because their pooled centroids
    happen to coincide; _enforce_cannot_link's set-overlap check (not simple
    equality) is what keeps that constraint transitive through the rollup.

    `group_recording_key` is always the plain recording_key per group -- it is
    what partitions groups by source in the fallback path, so it must stay
    non-null for every group. `group_tagged` (T40) says which of those keys
    actually CONSTRAIN: only path-1a groups carry diarization's evidence that
    they are a different person from their recording-mates, so only they get a
    cannot-link key. Passing None for `group_tagged` treats every group as
    constrained, which is the pre-T40 behaviour and is what synthetic tests
    that predate the split still expect.
    """
    n_groups = len(pooled)
    if n_groups < 2:
        return np.zeros(n_groups, dtype=int)

    if group_tagged is None:
        cannot_link_keys: list = list(group_recording_key)
    else:
        cannot_link_keys = [
            rk if bool(t) else None for rk, t in zip(group_recording_key, group_tagged)
        ]

    if n_groups <= STAGE2_MAX_GROUPS_EXACT:
        return _exact_cannot_link_cluster(pooled, cannot_link_keys, threshold)

    log.info(
        f"speaker.cluster: Stage 2 -- {n_groups} groups exceeds "
        f"STAGE2_MAX_GROUPS_EXACT={STAGE2_MAX_GROUPS_EXACT}, falling back to "
        f"per-source linking + a cross-source pass over per-source cluster "
        f"centroids (plan doc §5 Stage 2 fallback)"
    )
    from sklearn.preprocessing import normalize

    sources = np.array([rk.split("/", 1)[0] for rk in group_recording_key])
    provisional = np.empty(n_groups, dtype=np.int64)
    cluster_centroids: list[np.ndarray] = []
    cluster_keysets: list[frozenset] = []

    next_id = 0
    for source in np.unique(sources):
        idx = np.nonzero(sources == source)[0]
        sub_pooled = pooled[idx]
        sub_keys = [cannot_link_keys[i] for i in idx]
        log.info(f"speaker.cluster: Stage 2 per-source pass -- {source}: {len(idx)} groups")
        local_labels = _exact_cannot_link_cluster(sub_pooled, sub_keys, threshold)
        n_local = int(local_labels.max()) + 1 if len(local_labels) else 0
        for local_c in range(n_local):
            member = idx[local_labels == local_c]
            provisional[member] = next_id
            next_id += 1
            cluster_centroids.append(
                normalize(sub_pooled[local_labels == local_c].mean(axis=0, keepdims=True))[0]
            )
            # Only CONSTRAINED keys roll up -- an unconstrained (1b) member
            # contributes nothing to the cross-source cannot-link check, so a
            # cluster made purely of 1b groups carries an empty set.
            cluster_keysets.append(
                frozenset(
                    k for k in (cannot_link_keys[i] for i in member) if k is not None
                )
            )

    log.info(
        f"speaker.cluster: Stage 2 cross-source pass -- linking {len(cluster_centroids)} "
        f"per-source cluster centroids"
    )
    stacked = np.stack(cluster_centroids)
    cross_labels = _exact_cannot_link_cluster(stacked, cluster_keysets, threshold)
    return cross_labels[provisional]


def _load_npy(args: tuple[str, str]) -> tuple[str, str, np.ndarray | None]:
    """I/O task: load a single .npy embedding file.

    Returns (id, embedding_ref, array_or_None).
    None signals a load failure (corrupt / missing despite a non-null ref).
    """
    seg_id, embedding_ref = args
    try:
        arr = np.load(embedding_ref)
        return (seg_id, embedding_ref, arr)
    except Exception as e:
        log.error(f"speaker.cluster: failed to load {embedding_ref}: {e}")
        return (seg_id, embedding_ref, None)


async def run_speaker_cluster(
    *,
    conn=None,
    stage1_threshold: float = STAGE1_DISTANCE_THRESHOLD,
    stage2_threshold: float = STAGE2_DISTANCE_THRESHOLD,
    sources: list[str] | None = None,
    limit: int | None = None,
) -> dict:
    """Supervisor coroutine for the speaker.cluster DAG node (T39 Phase 2
    two-stage rewrite -- docs/SPEAKER_RECLUSTER_PLAN.md).

    Loads every in-scope segment's embedding, recording_key, legacy
    speaker_tag (if any) and Stage-0 quality signals in one query, then runs
    the whole scope through Stage 1 (within-recording grouping) -> pooling
    -> Stage 2 (global cross-source linking, cannot-link on recording_key) ->
    centroid_cosine, and upserts full rows into `speakers`.

    Unlike every other P3 node this is NOT an anti-join discovery node:
    clustering requires every embedding in scope loaded together, and the
    whole scope is always reclustered on every invocation (mirrors the
    legacy script's behaviour, and the pre-Phase-2 per-source design;
    upsert_rows handles idempotency via INSERT OR REPLACE). Phase 2 changes
    what "the whole scope" means: previously one independent flat clustering
    pass per source, now one global Stage 2 link across every source in
    scope -- passing `sources` still restricts which segments are loaded and
    clustered (e.g. the rthk-only pilot), it just no longer creates a
    per-source clustering boundary.

    Parameters
    ----------
    conn:
        Optional pre-opened DuckDB connection (or cursor) — pass one when
        running alongside other nodes under `pipe run-many` (see filter.py's
        run_filter_acoustic docstring for the rationale). Defaults to a fresh
        self-managed connect() for standalone `pipe run speaker.cluster` usage.
    stage1_threshold:
        Cosine-distance threshold for Stage 1b's within-recording clustering
        of UNTAGGED segments (segment-to-segment space). Defaults to the
        frozen STAGE1_DISTANCE_THRESHOLD.
    stage2_threshold:
        Cosine-distance threshold for Stage 2's global linking of pooled
        group centroids (group-centroid space -- a different curve, hence a
        separate constant, see T40 / speaker_calibration.json v2). Defaults
        to the frozen STAGE2_DISTANCE_THRESHOLD.
        Override either only for tests against synthetic, non-calibrated
        vectors.
    sources:
        Optional allow-list of source names -- scopes which segments load
        into the whole Stage 1+2 pipeline (e.g. the rthk-only pilot).
    limit:
        If given, cap the number of segments loaded in total (testing only).
    """
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    # Safety net: RECORDING_KEY_BACKFILL_SQL/RAW_ID_BACKFILL_SQL are cheap,
    # idempotent SQL UPDATEs (WHERE ... IS NULL is itself the anti-join) --
    # re-run here so segments cut after the T39 Phase 1 corpus-wide backfill
    # (segment.vad_cut does not yet write recording_key directly, see plan
    # doc §4.3) never silently drop out of Stage 1's recording_key grouping.
    conn.execute(RECORDING_KEY_BACKFILL_SQL)
    conn.execute(RAW_ID_BACKFILL_SQL)

    all_sources = discover_cluster(conn)
    if sources:
        all_sources = [s for s in all_sources if s in sources]
    log.info(f"speaker.cluster: {len(all_sources)} source(s) in scope: {all_sources}")
    if not all_sources:
        return {"sources_processed": 0, "total_segments": 0, "total_speakers": 0, "run_id": None}

    run_id = new_run_id("speaker.cluster")
    t0 = time.time()
    io_workers = min(32, (os.cpu_count() or 4) * 4)

    # -----------------------------------------------------------------------
    # Load every in-scope segment's embedding + recording_key + speaker_tag +
    # Stage-0 quality signals in one query (Phase 3 I/O-optimization
    # precedent, docs/archive/IO_OPTIMIZATION_PLAN.md: prefer the in-table
    # `embedding` column over one .npy sidecar open per segment).
    # -----------------------------------------------------------------------
    log.info("speaker.cluster: querying scope ...")
    t_query0 = time.time()
    rows = conn.execute(CLUSTER_LOAD_SQL, [all_sources]).fetchall()
    log.info(f"speaker.cluster: query returned {len(rows)} rows in {time.time() - t_query0:.1f}s")
    if limit:
        rows = rows[:limit]
    if not rows:
        log.info("speaker.cluster: 0 segments in scope, nothing to do")
        return {"sources_processed": len(all_sources), "total_segments": 0, "total_speakers": 0, "run_id": run_id}

    meta_by_id: dict[str, tuple] = {
        seg_id: (recording_key, speaker_tag, pregate_pass, duration_sec)
        for seg_id, recording_key, _emb, _ref, speaker_tag, pregate_pass, duration_sec in rows
    }
    in_table = [(seg_id, ref, np.array(emb, dtype=np.float32))
                for seg_id, _rk, emb, ref, *_ in rows if emb is not None]
    needs_npy = [(seg_id, ref) for seg_id, _rk, emb, ref, *_ in rows
                 if emb is None and ref is not None]

    # Progress logging (2026-07-15 precedent): the .npy fallback path opens
    # one file per row -- ext4 dentry-cache thrashing can make it 40-50x
    # slower than the in-table columnar path with no visible symptom other
    # than the process just taking a long time. Log every 5000 completions
    # (via as_completed, not pool.map, which blocks silently until the whole
    # batch is done) so a slow run is diagnosable from the log alone.
    loaded_npy: list[tuple[str, str, np.ndarray | None]] = []
    if needs_npy:
        log.info(f"speaker.cluster: {len(needs_npy)} rows need .npy sidecar fallback "
                  f"({io_workers} I/O threads) ...")
        t_npy0 = time.time()
        with ThreadPoolExecutor(max_workers=io_workers) as pool:
            futures = [pool.submit(_load_npy, item) for item in needs_npy]
            for i, future in enumerate(as_completed(futures), start=1):
                loaded_npy.append(future.result())
                if i % 5000 == 0 or i == len(futures):
                    rate = i / (time.time() - t_npy0) if time.time() > t_npy0 else 0.0
                    log.info(f"speaker.cluster: npy fallback {i}/{len(needs_npy)} loaded ({rate:.1f}/s)")

    log.info(
        f"speaker.cluster: {len(in_table)} from catalog column, "
        f"{len(needs_npy)} fell back to .npy sidecar"
    )

    valid = in_table + [(seg_id, ref, arr) for seg_id, ref, arr in loaded_npy if arr is not None]
    if not valid:
        log.warning("speaker.cluster: all embeddings failed to load, nothing to do")
        return {"sources_processed": len(all_sources), "total_segments": 0, "total_speakers": 0, "run_id": run_id}

    seg_ids = [v[0] for v in valid]
    refs = [v[1] for v in valid]
    embeddings = np.stack([v[2] for v in valid])
    recording_keys = [meta_by_id[sid][0] for sid in seg_ids]
    speaker_tags = [meta_by_id[sid][1] for sid in seg_ids]
    quality_ok = np.array([
        (meta_by_id[sid][2] is not False)
        and (meta_by_id[sid][3] is None or meta_by_id[sid][3] >= CENTROID_QUALITY_MIN_DURATION_SEC)
        for sid in seg_ids
    ])

    from sklearn.preprocessing import normalize
    emb_norm = normalize(embeddings)

    # NOTE (2026-07-12, still applies to Stage 1+2): tried wrapping the
    # clustering call in `loop.run_in_executor(None, ...)` to keep the event
    # loop responsive when this coroutine shares a loop with another node
    # under `pipe run-many`. That made things worse, not better -- moving the
    # call off the main thread pushed sklearn's joblib backend into a
    # single-threaded fallback, making a solo run take 20x+ longer. Reverted
    # -- run speaker.cluster and any GPU node as separate solo `pipe run`
    # invocations instead of pairing them under `run-many`; see
    # pending_task.md's T15 entry for the full story.
    log.info(f"speaker.cluster: Stage 1 -- within-recording grouping over {len(seg_ids)} segments ...")
    t_stage1 = time.time()
    group_id, group_recording_key, group_tagged = stage1_within_recording(
        emb_norm, recording_keys, speaker_tags, threshold=stage1_threshold,
    )
    n_groups = len(group_recording_key)
    n_tagged = int(group_tagged.sum())
    log.info(
        f"speaker.cluster: Stage 1 done -- {len(seg_ids)} segments -> "
        f"{n_groups} recording-speaker groups ({n_tagged} tagged/1a and "
        f"cannot-link-constrained, {n_groups - n_tagged} untagged/1b and "
        f"unconstrained) ({time.time() - t_stage1:.0f}s)"
    )

    log.info("speaker.cluster: pooling Stage-0-quality-filtered group centroids ...")
    pooled = pooled_centroids(emb_norm, group_id, quality_ok)

    log.info(f"speaker.cluster: Stage 2 -- global cross-source linking over {n_groups} groups ...")
    t_stage2 = time.time()
    global_group_label = stage2_global_link(
        pooled, group_recording_key, group_tagged, threshold=stage2_threshold,
    )
    n_clusters = int(len(set(global_group_label.tolist())))
    log.info(
        f"speaker.cluster: Stage 2 done -- {n_groups} groups -> "
        f"{n_clusters} global speakers ({time.time() - t_stage2:.0f}s)"
    )

    final_labels = global_group_label[group_id]
    cosines = _centroid_cosines(emb_norm, final_labels)

    log.info(f"speaker.cluster: {len(seg_ids)} segs -> {n_clusters} speakers")

    # Upsert full rows into speakers (speakers table sole writer; always
    # write every column — mirrors filter.decide being the sole writer of
    # the filters table in the sibling node). speaker_id naming changed from
    # per-source `{source}_{NNN}` to global `spk_{NNNNNN}` (T39 Phase 2) --
    # Stage 2 is cross-source by design, so a source-scoped id no longer
    # makes sense. Same "arbitrary per-run label, not stable across runs"
    # caveat as before (see module docstring note (d)) -- every full
    # recompute reassigns labels from scratch.
    speaker_rows = [
        {
            "id": seg_id,
            "speaker_id": f"spk_{int(cluster_id):06d}",
            "cluster_id": int(cluster_id),
            "embedding_ref": ref,
            "gender": "unknown",
            "centroid_cosine": float(cosine),
            "provenance": "speaker_cluster",
        }
        for seg_id, ref, cluster_id, cosine in zip(seg_ids, refs, final_labels, cosines)
    ]
    # Write in chunks, not one upsert_rows()+record_batch() call for the
    # whole scope (2026-07-15 precedent): record_batch() writes ONE
    # task_runs row per item_id (pipeline/orchestrator/journal.py), so a
    # 500k+-segment write with zero progress visibility looked
    # indistinguishable from a hang. Same "don't do the whole backlog as one
    # giant write" lesson as filter.decide's OOM fix (DECISIONS.md
    # 2026-07-14) -- chunking gives periodic log lines instead of a silent
    # multi-hour black box.
    CLUSTER_WRITE_BATCH = 20_000
    for i in range(0, len(speaker_rows), CLUSTER_WRITE_BATCH):
        batch = speaker_rows[i:i + CLUSTER_WRITE_BATCH]
        upsert_rows(conn, "speakers", batch, ["id"])
        record_batch(
            conn, run_id, "speaker.cluster",
            [r["id"] for r in batch], "ok",
            metrics={"n_clusters": n_clusters, "n_segments": len(batch)},
        )
        written = i + len(batch)
        log.info(f"speaker.cluster: wrote {written}/{len(speaker_rows)} speaker rows")

    total_segments = len(speaker_rows)
    total_speakers = n_clusters

    elapsed = time.time() - t0
    log.info(
        f"speaker.cluster DONE: {len(all_sources)} source(s), "
        f"{total_segments} segments -> {total_speakers} speakers ({n_groups} groups), "
        f"{elapsed:.0f}s, run_id={run_id}"
    )
    return {
        "sources_processed": len(all_sources),
        "total_segments": total_segments,
        "total_speakers": total_speakers,
        "total_groups": n_groups,
        "run_id": run_id,
    }


# ===========================================================================
# embed.backfill -- one-time (2026-07-12, docs/archive/IO_OPTIMIZATION_PLAN.md Phase 3)
# ===========================================================================

BACKFILL_DISCOVER_SQL = """
    SELECT id, embedding_ref
    FROM speaker_embeddings
    WHERE embedding_ref IS NOT NULL AND embedding IS NULL
    ORDER BY source, id
"""


def discover_backfill(conn) -> list[tuple[str, str]]:
    """Return (id, embedding_ref) for every speaker_embeddings row that has a
    sidecar .npy reference but no in-table embedding value yet. Naturally
    idempotent: a row drops out of this WHERE clause the moment it's
    backfilled, so a killed/resumed run never redoes work."""
    return conn.execute(BACKFILL_DISCOVER_SQL).fetchall()


async def run_embed_backfill(*, conn=None, limit: int | None = None,
                              batch_size: int = 5000) -> dict:
    """One-time migration: stream every existing .embed.npy sidecar's content
    into speaker_embeddings.embedding, so speaker.cluster (and any future
    reader) never has to touch the per-file sidecar again for these rows.

    This is the LAST time these particular files are read the slow way (one
    open() per segment on the flat segments/{source}/ directories) -- after
    this, speaker.cluster's discovery query reads the `embedding` column
    directly. embedding_ref is left untouched (not cleared) so the mapping to
    the physical file survives for the owner-approved sidecar-deletion step
    that follows, once this backfill is verified.

    Uses a raw parameterised UPDATE (not upsert_rows' INSERT OR REPLACE,
    which would require re-supplying source/embedding_ref/provenance to avoid
    nulling them out -- see catalog.py's upsert_rows docstring) so only the
    `embedding` column is touched per row.

    conn: optional pre-opened DuckDB connection (or cursor) — pass one when
    running alongside other nodes under `pipe run-many`. Defaults to a fresh
    self-managed connect() for standalone `pipe run embed.backfill` usage.
    """
    from pipeline.catalog.catalog import connect
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    log.info("embed.backfill: scanning speaker_embeddings for un-backfilled rows...")
    rows = discover_backfill(conn)
    if limit:
        rows = rows[:limit]
    log.info(f"embed.backfill: {len(rows)} embedding(s) to migrate into the catalog column")
    if not rows:
        return {"scanned": 0, "backfilled": 0, "errors": 0}

    run_id = new_run_id("embed.backfill")
    io_workers = min(32, (os.cpu_count() or 4) * 4)

    scanned = 0
    backfilled = 0
    errors = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=io_workers) as pool:
        for batch in _batches(rows, batch_size):
            loaded = list(pool.map(_load_npy, batch))
            update_batch = [
                (arr.astype(np.float32).tolist(), seg_id)
                for seg_id, _ref, arr in loaded if arr is not None
            ]
            failed_ids = [seg_id for seg_id, _ref, arr in loaded if arr is None]
            scanned += len(batch)
            if update_batch:
                conn.executemany(
                    "UPDATE speaker_embeddings SET embedding = ? WHERE id = ?",
                    update_batch,
                )
                backfilled += len(update_batch)
                record_batch(conn, run_id, "embed.backfill",
                              [pair[1] for pair in update_batch], "ok")
            if failed_ids:
                errors += len(failed_ids)
                log.warning(f"embed.backfill: {len(failed_ids)} sidecar(s) failed to load "
                            f"(left for the existing .npy fallback path): {failed_ids[:5]}")
                record_batch(conn, run_id, "embed.backfill", failed_ids,
                              "error", error="npy load failed")
            rate = scanned / (time.time() - t0) if time.time() > t0 else 0.0
            log.info(f"embed.backfill: {scanned}/{len(rows)} ({rate:.1f}/s) -- "
                     f"backfilled={backfilled}, errors={errors}")

    elapsed = time.time() - t0
    log.info(
        f"embed.backfill DONE: {scanned} scanned, {backfilled} backfilled, "
        f"{errors} errors, {elapsed:.0f}s, run_id={run_id}"
    )
    return {"scanned": scanned, "backfilled": backfilled, "errors": errors, "run_id": run_id}


# ===========================================================================
# speaker.turns -- T39 Phase 1 (docs/SPEAKER_RECLUSTER_PLAN.md): recording
# linkage + legacy diarization speaker_tag import
# ===========================================================================

# Step 1: backfill segments.recording_key for every row where NULL. Pure SQL,
# no I/O -- derived entirely from audio_path, so this is 100% coverage and
# safe to re-run every invocation (WHERE recording_key IS NULL is itself the
# anti-join; a fully-backfilled corpus makes this a zero-row no-op).
RECORDING_KEY_BACKFILL_SQL = r"""
    UPDATE segments
    SET recording_key = source || '/' || regexp_replace(
        regexp_extract(audio_path, '[^/]+$'),
        '_seg[0-9]+\.(flac|wav)$', ''
    )
    WHERE recording_key IS NULL
"""

# Step 2: backfill segments.raw_id for every row where NULL, via the
# recording_key's trailing "_{raw_id}" suffix matched via ends_with, scoped to
# the same source (Speaker ID v2 Phase A, 2026-07-27: the original
# regexp_extract(recording_key, '[^_]+$') only grabbed the token after the
# LAST underscore, silently truncating any YouTube video id that itself
# contains an underscore -- measured 640/4,436 youtube raw_ids, 14.4% --
# leaving 704 recordings' segments.raw_id permanently NULL no matter how many
# times this ran. ends_with is unambiguous here: a same-source live-catalog
# check found zero segments with more than one matching raw_files.raw_id).
# raw_id is no longer convenience-only -- Speaker ID v2 Phase A3's diarize
# discovery predicate depends on it to reach a raw_files.wav_path.
RAW_ID_BACKFILL_SQL = r"""
    UPDATE segments
    SET raw_id = sub.raw_id
    FROM (
        SELECT s.id AS seg_id, rf.raw_id,
               ROW_NUMBER() OVER (PARTITION BY s.id ORDER BY length(rf.raw_id) DESC) AS rn
        FROM segments s
        JOIN raw_files rf
          ON s.source = rf.source
         AND ends_with(s.recording_key, '_' || rf.raw_id)
        WHERE s.raw_id IS NULL AND s.recording_key IS NOT NULL
    ) sub
    WHERE segments.id = sub.seg_id AND sub.rn = 1
"""

TURNS_DISCOVER_SQL = """
    SELECT DISTINCT s.recording_key
    FROM segments s
    LEFT JOIN recording_turns_scan rts ON rts.recording_key = s.recording_key
    WHERE s.recording_key IS NOT NULL AND rts.recording_key IS NULL
    ORDER BY 1
"""


def discover_turns(conn) -> list[str]:
    """Return recording_key values not yet scanned by speaker.turns (anti-join
    against recording_turns_scan, which always gets a row regardless of
    outcome -- see run_speaker_turns docstring)."""
    return [row[0] for row in conn.execute(TURNS_DISCOVER_SQL).fetchall()]


def _scan_sidecar(recording_key: str, segments_root: Path) -> dict:
    """I/O task: read the legacy `{segments_root}/{source}/{stem}_segments.jsonl`
    sidecar for *recording_key*, designed to run inside a ThreadPoolExecutor.

    Returns {"recording_key", "sidecar_found", "tags"} where `tags` maps
    seg_path basename -> {"speaker_tag", "start_sec", "end_sec"}, containing
    ONLY real SPEAKER_NN tags -- SPEAKER_UNKNOWN and unset tags are dropped
    here so callers never need to re-check.
    """
    source, stem = recording_key.split("/", 1)
    sidecar = segments_root / source / f"{stem}_segments.jsonl"
    if not sidecar.exists():
        return {"recording_key": recording_key, "sidecar_found": False, "tags": {}}

    tags: dict[str, dict] = {}
    try:
        for line in sidecar.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
            except Exception:
                continue
            tag = d.get("speaker_tag")
            seg_path = d.get("seg_path")
            if not tag or tag == "SPEAKER_UNKNOWN" or not seg_path:
                continue
            tags[Path(seg_path).name] = {
                "speaker_tag": tag,
                "start_sec": d.get("start_sec"),
                "end_sec": d.get("end_sec"),
            }
    except Exception as e:
        log.warning(f"speaker.turns: failed to read sidecar {sidecar}: {e}")
        return {"recording_key": recording_key, "sidecar_found": True, "tags": {}}

    return {"recording_key": recording_key, "sidecar_found": True, "tags": tags}


async def run_speaker_turns(
    *,
    conn=None,
    batch_size: int = 500,
    limit: int | None = None,
) -> dict:
    """Supervisor coroutine for the speaker.turns DAG node (T39 Phase 1).

    Three idempotent steps:
      1. RECORDING_KEY_BACKFILL_SQL -- fills segments.recording_key for every
         NULL row (pure SQL, 100% coverage).
      2. RAW_ID_BACKFILL_SQL -- fills segments.raw_id for every NULL row where
         resolvable via recording_key (pure SQL, convenience only).
      3. For every recording_key not yet in recording_turns_scan (anti-join,
         see discover_turns), read the legacy `_segments.jsonl` sidecar if one
         exists, write segment_turns rows for real SPEAKER_NN tags matched to
         a segments.id by basename, and ALWAYS write a recording_turns_scan
         marker row -- so a recording with no sidecar, or a sidecar that's
         entirely SPEAKER_UNKNOWN, is never re-scanned on the next run.

    conn: optional pre-opened DuckDB connection (or cursor) -- pass one when
    running alongside other nodes under `pipe run-many`. Defaults to a fresh
    self-managed connect() for standalone `pipe run speaker.turns` usage.
    """
    from datetime import datetime, timezone

    from config.storage_layout import path as storage_path
    from pipeline.catalog.catalog import connect, upsert_rows
    from pipeline.orchestrator.journal import new_run_id, record_batch

    conn = conn or connect()
    run_id = new_run_id("speaker.turns")

    conn.execute(RECORDING_KEY_BACKFILL_SQL)
    log.info("speaker.turns: recording_key backfill done")
    conn.execute(RAW_ID_BACKFILL_SQL)
    log.info("speaker.turns: raw_id backfill done")

    recording_keys = discover_turns(conn)
    if limit:
        recording_keys = recording_keys[:limit]
    log.info(f"speaker.turns: {len(recording_keys)} recording(s) not yet scanned")
    if not recording_keys:
        return {"scanned": 0, "with_sidecar": 0, "turns_written": 0, "run_id": run_id}

    segments_root = storage_path("segments_root")
    io_workers = min(32, (os.cpu_count() or 4) * 4)

    scanned = 0
    with_sidecar = 0
    turns_written = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=io_workers) as pool:
        for batch in _batches(recording_keys, batch_size):
            scan_results = list(pool.map(
                lambda rk: _scan_sidecar(rk, segments_root), batch
            ))

            # Resolve basename -> segment id, scoped to recordings in this
            # batch that actually yielded real tags (skip the query entirely
            # otherwise -- the common case for freshly-cut, never-diarized-
            # by-the-legacy-script recordings).
            keys_with_tags = [r["recording_key"] for r in scan_results if r["tags"]]
            basename_to_id: dict[str, str] = {}
            if keys_with_tags:
                placeholders = ",".join("?" for _ in keys_with_tags)
                seg_rows = conn.execute(
                    f"SELECT id, audio_path FROM segments "
                    f"WHERE recording_key IN ({placeholders})",
                    keys_with_tags,
                ).fetchall()
                basename_to_id = {Path(p).name: sid for sid, p in seg_rows}

            turn_rows = []
            scan_marker_rows = []
            now = datetime.now(timezone.utc)
            for r in scan_results:
                rk = r["recording_key"]
                tags = r["tags"]
                n_written = 0
                for basename, info in tags.items():
                    seg_id = basename_to_id.get(basename)
                    if seg_id is None:
                        continue
                    turn_rows.append({
                        "id": seg_id,
                        "recording_key": rk,
                        "speaker_tag": info["speaker_tag"],
                        "start_sec": info["start_sec"],
                        "end_sec": info["end_sec"],
                        "provenance": "legacy_sidecar",
                    })
                    n_written += 1
                scan_marker_rows.append({
                    "recording_key": rk,
                    "sidecar_found": r["sidecar_found"],
                    "n_tagged_segments": n_written,
                    "n_distinct_tags": len({t["speaker_tag"] for t in tags.values()}) if tags else 0,
                    "provenance": (
                        "legacy_sidecar" if n_written > 0
                        else "no_sidecar" if not r["sidecar_found"]
                        else "no_real_tags"
                    ),
                    "scanned_at": now,
                })
                if r["sidecar_found"]:
                    with_sidecar += 1
                scanned += 1

            if turn_rows:
                upsert_rows(conn, "segment_turns", turn_rows, ["id"])
                turns_written += len(turn_rows)
            # Always write the scan marker, even for recordings with zero
            # turn_rows -- this is what makes discover_turns' anti-join
            # terminate instead of re-scanning forever.
            upsert_rows(conn, "recording_turns_scan", scan_marker_rows, ["recording_key"])
            record_batch(
                conn, run_id, "speaker.turns",
                [r["recording_key"] for r in scan_marker_rows], "ok",
            )
            rate = scanned / (time.time() - t0) if time.time() > t0 else 0.0
            log.info(
                f"speaker.turns: {scanned}/{len(recording_keys)} recordings scanned "
                f"({rate:.1f}/s), {with_sidecar} had a sidecar, {turns_written} turn rows written"
            )

    elapsed = time.time() - t0
    log.info(
        f"speaker.turns DONE: {scanned} scanned, {with_sidecar} with sidecar, "
        f"{turns_written} turn rows written, {elapsed:.0f}s, run_id={run_id}"
    )
    return {
        "scanned": scanned,
        "with_sidecar": with_sidecar,
        "turns_written": turns_written,
        "run_id": run_id,
    }


# ---------------------------------------------------------------------------
# Subprocess entry point (speaker.embed GPU worker only;
# speaker.cluster has no subprocess)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    worker_main()

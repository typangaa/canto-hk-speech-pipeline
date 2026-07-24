"""
pipeline/tools/calibrate_server.py
Local browser UI for human text-verification calibration. NOT a DAG node --
this is a long-running interactive server, not an idempotent-discovery batch
step. It reads the sample queue that `pipe run calibrate.sample` writes into
`calibration_review` and lets the owner listen to each segment, compare ASR
candidates, and record a verified/skipped/rejected/flagged decision. See
pipeline/nodes/calibrate.py's module docstring for why this exists (owner
decision 2026-07-10: text_verified/gold was structurally dead in the DAG).
Dedicated one-click language-purity buttons submit a 'rejected' decision with
a fixed flag_reason for segments that surface for text QA but turn out to be
non-HK-Cantonese -- "Mandarin" (2026-07-15, MANDARIN_FLAG_REASON), "English
only" and "Other language" (2026-07-18, ENGLISH_ONLY_FLAG_REASON /
OTHER_LANGUAGE_FLAG_REASON). 'rejected' now also excludes the segment from
the manifest (tiers.tier is set to 'excluded', see record_decision() in
pipeline/nodes/calibrate.py).

Usage:
    .venv/bin/python -m pipeline.tools.calibrate_server [--port 8420] [--batch <sample_batch id>]

Then open http://localhost:8420/ in a browser on the same machine.
`--batch` only pre-selects the batch-jump dropdown's default value -- the
browser UI can switch batch/source/order filters live via query params, it
is not fixed at server startup.

Connection lifetime note (2026-07-10 -- see DECISIONS.md): unlike every other
node, this process does NOT hold a DuckDB connection for its whole lifetime.
DuckDB's write lock is per-process and held for a connection's full life, so
a long-running interactive server that kept one open (the original design)
would block every other `pipe run` node / one-off maintenance script for the
entire review session -- hours at a time. Instead each HTTP request opens
its own short-lived connection (read-only for GETs, read-write for the two
writing endpoints) and closes it before the response is sent, so the write
lock is held for single-digit milliseconds per click, not the whole session.
Concurrent batch jobs can now interleave freely between clicks; the remaining
conflict window is a write landing at the exact moment another process's own
writer connection is open -- fine for a *brief* overlap (retried with a short
backoff below), but not for a long batch node (asr.transcribe, segment.diarize,
etc.) that holds the writer lock for its ENTIRE multi-hour run -- during that
window even connect_ro() is refused, so this per-request design alone doesn't
help; see the offline-mode note below.

Offline-mode note (2026-07-13 -- see DECISIONS.md): while the catalog is
unreachable this server falls back to two on-disk artifacts instead of
blocking or erroring out:
  - Reads (`/api/next`, `/api/item`, `/api/history`, `/api/batches`,
    `/api/sources`, `/api/stats`, `/api/summary`, `/api/audio`) fall back to
    the JSON snapshot written by `pipe calibrate export-snapshot`
    (pipeline/nodes/calibrate.py's SNAPSHOT_PATH) -- a point-in-time dump of
    the pending review queue (candidates, audio paths, everything the UI
    needs) taken while the catalog was free. It's necessarily stale relative
    to the live DB (new calibrate.sample batches queued after the snapshot
    won't appear), which the UI surfaces via each response's `mode` field.
  - Writes ALWAYS go to a local JSONL buffer (append_pending_decision(),
    PENDING_DECISIONS_PATH) rather than calling record_decision() inline --
    not just as an offline fallback, but unconditionally, so a click never
    depends on DB availability at all and the online/offline code paths stay
    the same. `pipe calibrate flush-pending` replays the buffer into the
    catalog once the writer is free (safe to run anytime, safe to re-run).
  - `_local_decisions` (loaded from the buffer at server startup, updated
    live as submissions come in) is overlaid on top of BOTH the live-DB and
    the offline-snapshot read paths: a segment just decided locally still
    reads 'pending' in the DB until the next flush, so every read endpoint
    needs this overlay to avoid re-serving it, and to keep the stats/history
    panels accurate for the reviewer's own session.

Pause QC mode (P4, added 2026-07-22, docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md): the
/api/pause_qc/* endpoints and the browser UI's "Pause QC" tab are a second,
independent review flow for human-listening QC of pause_plan.py's (P2) pause-token
plan -- gold-tier segments only (see pipeline/nodes/calibrate.py's "Pause QC" section
for why). Unlike the flow above, it has NO offline-buffer/snapshot fallback: writes go
straight through record_pause_qc()/record_pause_qc_skip() to the live catalog. This is
deliberate, not an oversight -- Pause QC is a short (~30-segment), one-off interactive
session run while the catalog is free, not a long-running backlog review that needs to
survive a multi-hour batch DAG job holding the writer lock.
"""

import argparse
import asyncio
import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import duckdb

from pipeline.catalog.catalog import CATALOG_PATH, connect, connect_ro
from pipeline.nodes.calibrate import (
    PAUSE_QC_VERDICTS,
    PENDING_DECISIONS_PATH,
    SNAPSHOT_PATH,
    _levenshtein,
    append_pending_decision,
    get_item,
    get_pause_qc_item,
    jyutping_preview,
    list_batches,
    list_history,
    list_sources,
    load_pending_decisions,
    next_pending,
    pause_preview,
    pause_qc_next,
    pause_qc_report,
    queue_stats,
    record_pause_qc,
    record_pause_qc_skip,
    run_calibrate_prune_excluded,
    run_calibrate_sample,
    speaker_ref_segment,
    summary_stats,
)

# Auto-refill: when /api/next finds nothing AND the UI isn't scoped to one
# specific batch (a batch is a deliberate, fixed sample -- silently minting a
# new one under it would be confusing), top up the queue with a small fresh
# sample instead of just reporting "empty". A manual "Refill" button
# (POST /api/refill) is always available regardless of batch scope.
_AUTO_REFILL_N = 100

log = logging.getLogger(__name__)

_AUDIO_CONTENT_TYPES = {
    ".flac": "audio/flac",
    ".wav": "audio/wav",
}

# Serializes this process's own writers across ThreadingHTTPServer's request
# threads (so two browser tabs clicking at once can't race each other's
# connect()/close() cycle) -- it is NOT a substitute for DuckDB's own
# cross-process file lock, which still applies underneath this.
_write_lock = threading.Lock()

# A per-request connection removes the "server blocks everyone else for its
# whole session" problem, but the reverse still holds: DuckDB is
# single-writer, so while a `pipe run` / `pipe run-many` batch job has ITS
# OWN connection open (which can legitimately be minutes to hours for a big
# backlog node), this server's connect()/connect_ro() calls will hit
# duckdb.IOException just like any other process would. Retry with a short
# backoff instead of failing the click outright -- most overlaps are brief.
# Shortened from 30s to 4s (2026-07-13): a long batch node holds the lock for
# its ENTIRE run, so waiting longer just delays falling back to the offline
# snapshot/buffer for no benefit -- see the module docstring's offline-mode note.
_LOCK_RETRY_DELAY_S = 0.5
_LOCK_RETRY_TIMEOUT_S = 4.0


class CatalogBusyError(RuntimeError):
    """The DuckDB write lock stayed held by another process for longer than
    _LOCK_RETRY_TIMEOUT_S. Read paths catch this and fall back to the offline
    snapshot; only a caller with no offline fallback (e.g. calibrate.sample's
    /api/refill, which needs a live DB query to discover genuinely new
    segments) lets it surface to the browser as a 503."""


def _open_with_retry(open_fn):
    deadline = time.monotonic() + _LOCK_RETRY_TIMEOUT_S
    last_err = None
    while time.monotonic() < deadline:
        try:
            return open_fn()
        except duckdb.IOException as exc:
            last_err = exc
            time.sleep(_LOCK_RETRY_DELAY_S)
    raise CatalogBusyError(
        f"catalog locked by another process (a batch pipeline job?) for over "
        f"{_LOCK_RETRY_TIMEOUT_S:.0f}s -- try again shortly"
    ) from last_err


def _read(fn, *args, **kwargs):
    """Open a read-only connection for exactly one query, then close it.
    Read-only connections are safe alongside other processes' own read-only
    connections, but still block a concurrent writer while open -- scoping
    it to a single request (instead of the server's whole lifetime) is what
    lets batch DAG nodes / one-off scripts run in the gaps between clicks."""
    conn = _open_with_retry(lambda: connect_ro(CATALOG_PATH))
    try:
        return fn(conn, *args, **kwargs)
    finally:
        conn.close()


_VALID_QA_TIERS = ("auto_gold", "silver", "bronze")


def _parse_sample_options(payload: dict) -> tuple:
    """Shared tier/min_agreement/code_switch/order_by parsing for /api/refill (JSON
    body) and /api/next's auto-refill (query string, flattened by the caller into the
    same {tier, min_agreement, code_switch, order_by} shape first) -- the browser UI's
    equivalent of `pipe run calibrate.sample --tier/--min-agreement/--code-switch/--order`
    (tier/min_agreement/code_switch added 2026-07-15, order_by added 2026-07-18 T21;
    mirrors calibrate.py's own discover()/run_calibrate_sample() params). Raises
    ValueError on a malformed tier/min_agreement so the caller can 400 instead of
    silently sampling something the reviewer didn't ask for; code_switch/order_by are
    validated downstream by calibrate.discover() itself."""
    tier = (payload.get("tier") or "").strip() or None
    if tier is not None and tier not in _VALID_QA_TIERS:
        raise ValueError(f"tier must be one of {_VALID_QA_TIERS}, got {tier!r}")
    raw_min_agreement = payload.get("min_agreement")
    min_agreement = float(raw_min_agreement) if raw_min_agreement not in (None, "") else None
    code_switch = (payload.get("code_switch") or "").strip() or None
    order_by = (payload.get("order_by") or "").strip() or "random"
    return tier, min_agreement, code_switch, order_by


def _write(fn, *args, **kwargs):
    """Open a read-write connection for exactly one write (plus any reads
    the same handler needs afterward, e.g. refreshed stats), then close it
    immediately. The write lock is held for one request's duration, not the
    whole server session. Only calibrate.sample's /api/refill still uses
    this -- decision writes go through append_pending_decision() instead
    (see module docstring's offline-mode note)."""
    with _write_lock:
        conn = _open_with_retry(lambda: connect(CATALOG_PATH))
        try:
            return fn(conn, *args, **kwargs)
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Offline mode: local decision buffer + JSON snapshot fallback (2026-07-13)
# ---------------------------------------------------------------------------

_local_decisions: dict = load_pending_decisions()
_local_decisions_lock = threading.Lock()
_snapshot: dict | None = None


def _load_snapshot() -> None:
    global _snapshot
    if not SNAPSHOT_PATH.exists():
        _snapshot = None
        return
    try:
        _snapshot = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        log.warning(f"failed to load offline snapshot {SNAPSHOT_PATH}: {exc}")
        _snapshot = None


_load_snapshot()  # best-effort at import time; harmless if the file doesn't exist yet


def _overlay_item(item: dict | None) -> dict | None:
    """Apply a pending-but-not-yet-flushed local decision on top of an item
    fetched from the live DB or the offline snapshot -- both sources still
    read 'pending' for it until the next `pipe calibrate flush-pending`."""
    if item is None:
        return None
    local = _local_decisions.get(item["id"])
    if not local:
        return item
    merged = dict(item)
    merged["decision"] = local["decision"]
    merged["reviewed_text"] = local.get("text")
    merged["flag_reason"] = local.get("flag_reason")
    return merged


def _stats_with_overlay(base_stats: dict, sample_batch: str | None, source: str | None) -> dict:
    stats = dict(base_stats)
    for entry in _local_decisions.values():
        if sample_batch and entry.get("sample_batch") != sample_batch:
            continue
        if source and entry.get("source") != source:
            continue
        # base_stats counted this id as 'pending' (its DB/snapshot state is
        # unchanged until flush) -- move it to its real, locally-decided bucket.
        stats["pending"] = max(0, stats.get("pending", 0) - 1)
        stats[entry["decision"]] = stats.get(entry["decision"], 0) + 1
    stats["total"] = sum(v for k, v in stats.items() if k != "total")
    return stats


def _offline_items(sample_batch: str | None = None, source: str | None = None) -> list[dict]:
    if not _snapshot:
        return []
    items = _snapshot.get("items", [])
    if sample_batch:
        items = [i for i in items if i.get("sample_batch") == sample_batch]
    if source:
        items = [i for i in items if i.get("source") == source]
    return items


def _offline_next_pending(sample_batch, source, order) -> dict | None:
    items = [i for i in _offline_items(sample_batch, source) if i["id"] not in _local_decisions]
    if not items:
        return None
    if order == "agreement_asc":
        items.sort(key=lambda i: (i.get("agreement") is None, i.get("agreement")))
    elif order == "agreement_desc":
        items.sort(key=lambda i: (i.get("agreement") is None, -(i.get("agreement") or 0)))
    else:
        items.sort(key=lambda i: i.get("queued_at") or "")
    return items[0]


def _offline_get_item(seg_id: str) -> dict | None:
    if not _snapshot:
        return None
    for item in _snapshot.get("items", []):
        if item["id"] == seg_id:
            return _overlay_item(item)
    return None


def _offline_list_history(sample_batch: str | None, limit: int) -> list[dict]:
    entries = [
        {
            "id": e["id"], "decision": e["decision"], "reviewed_text": e.get("text"),
            "reviewed_at": e.get("ts"), "source": e.get("source"), "flag_reason": e.get("flag_reason"),
        }
        for e in _local_decisions.values()
        if not sample_batch or e.get("sample_batch") == sample_batch
    ]
    entries.sort(key=lambda e: e.get("reviewed_at") or "", reverse=True)
    return entries[:limit]


def _offline_base_stats(sample_batch: str | None, source: str | None) -> dict:
    n = len(_offline_items(sample_batch, source))
    return {"pending": n, "verified": 0, "skipped": 0, "rejected": 0, "flagged": 0, "total": n}


def _offline_queue_stats(sample_batch: str | None = None, source: str | None = None) -> dict:
    return _stats_with_overlay(_offline_base_stats(sample_batch, source), sample_batch, source)


def _offline_list_batches() -> list[dict]:
    if not _snapshot:
        return []
    batches = sorted({i["sample_batch"] for i in _snapshot.get("items", []) if i.get("sample_batch")})
    return [{"sample_batch": b, **_offline_queue_stats(b, None)} for b in batches]


def _offline_list_sources() -> list[str]:
    if not _snapshot:
        return []
    return sorted({i["source"] for i in _snapshot.get("items", []) if i.get("source")})


def _offline_summary_stats(sample_batch: str | None) -> dict:
    """Necessarily partial vs. the live version: only reflects decisions made
    during THIS offline session (no DB access to past review history)."""
    items_by_id = {i["id"]: i for i in _offline_items(sample_batch, None)}
    by_source: dict[str, dict[str, int]] = {}
    agreements_by_decision: dict[str, list[float]] = {}
    edits = []
    flag_counter: dict[str, int] = {}
    for e in _local_decisions.values():
        if sample_batch and e.get("sample_batch") != sample_batch:
            continue
        item = items_by_id.get(e["id"])
        src = e.get("source") or (item or {}).get("source") or "unknown"
        by_source.setdefault(src, {})[e["decision"]] = by_source.setdefault(src, {}).get(e["decision"], 0) + 1
        if item and item.get("agreement") is not None:
            agreements_by_decision.setdefault(e["decision"], []).append(item["agreement"])
        if e["decision"] == "verified" and item and e.get("text") is not None:
            edits.append(_levenshtein(item.get("best_text") or "", e["text"]))
        # No decision-type restriction (widened 2026-07-23, mirrors summary_stats()
        # in pipeline/nodes/calibrate.py) -- wrong_speaker_id now commonly rides with
        # decision='verified' via the T9 checkbox, not just 'flagged'/'rejected'.
        if e.get("flag_reason"):
            flag_counter[e["flag_reason"]] = flag_counter.get(e["flag_reason"], 0) + 1
    return {
        "decision_counts": _offline_queue_stats(sample_batch, None),
        "by_source": by_source,
        "avg_agreement_by_decision": {
            d: round(sum(vs) / len(vs), 3) for d, vs in agreements_by_decision.items()
        },
        "avg_edit_distance_verified": round(sum(edits) / len(edits), 2) if edits else None,
        "verified_edit_sample_size": len(edits),
        "top_flag_reasons": sorted(
            ({"reason": r, "count": n} for r, n in flag_counter.items()), key=lambda x: -x["count"]
        )[:10],
    }


def _read_or_offline(live_fn, offline_fn):
    """Try a live-DB read; on CatalogBusyError fall back to the offline
    snapshot/buffer instead of surfacing a 503. Returns (result, mode)."""
    try:
        return _read(live_fn), "live"
    except CatalogBusyError:
        return offline_fn(), "offline"


def _merge_history(db_history: list[dict], sample_batch: str | None, limit: int) -> list[dict]:
    """DB history only contains decision != 'pending' rows, so it never
    includes an id that's only been decided locally (still 'pending' in the
    DB until flush) -- merge in the local buffer's own entries so a just-
    submitted decision shows up in the panel immediately."""
    local_entries = _offline_list_history(sample_batch, limit)
    seen = {h["id"] for h in db_history}
    merged = list(db_history) + [e for e in local_entries if e["id"] not in seen]
    merged.sort(key=lambda h: h.get("reviewed_at") or "", reverse=True)
    return merged[:limit]


def _live_list_batches(conn) -> list[dict]:
    out = []
    for b in list_batches(conn):
        sb = b["sample_batch"]
        base = {k: v for k, v in b.items() if k != "sample_batch"}
        out.append({"sample_batch": sb, **_stats_with_overlay(base, sb, None)})
    return out


def _live_summary_stats(conn, sample_batch: str | None) -> dict:
    """Only decision_counts (the progress bar) gets the local-buffer overlay
    here -- by_source/avg_agreement/edit-distance for decisions made since
    the last flush are a nice-to-have this doesn't chase; they self-correct
    once `pipe calibrate flush-pending` lands."""
    summary = summary_stats(conn, sample_batch)
    summary["decision_counts"] = _stats_with_overlay(summary["decision_counts"], sample_batch, None)
    return summary


def _build_app(default_batch: str | None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):  # noqa: A002 - stdlib signature
            log.info("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, payload: dict, status: int = 200) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_audio_file(self, audio_path: Path) -> None:
            content_type = _AUDIO_CONTENT_TYPES.get(
                audio_path.suffix.lower(), "application/octet-stream"
            )
            data = audio_path.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802 - stdlib method name
            try:
                self._do_GET()
            except CatalogBusyError as exc:
                self._send_json({"error": str(exc)}, status=503)

        def _do_GET(self):
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)

            if parsed.path == "/":
                body = _PAGE_HTML.replace(
                    "__DEFAULT_BATCH__", json.dumps(default_batch or "")
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if parsed.path == "/api/next":
                batch = qs.get("batch", [None])[0] or None
                source = qs.get("source", [None])[0] or None
                order = qs.get("order", ["queued"])[0]
                item, mode = _read_or_offline(
                    lambda conn: _overlay_item(next_pending(conn, batch, source, order, exclude_ids=set(_local_decisions))),
                    lambda: _offline_next_pending(batch, source, order),
                )
                refilled = None
                if item is None and not batch and mode == "live":
                    # calibrate.sample needs a live DB query to discover genuinely
                    # new segments -- no offline equivalent, so this step is
                    # simply skipped while offline (the reviewer works through
                    # whatever the snapshot already has).
                    # tier/min_agreement/code_switch (added 2026-07-15): the
                    # reviewer's current sample-options selection, so this
                    # auto top-up stays scoped to what they're actually
                    # reviewing instead of diluting it with an unscoped
                    # random sample -- see _parse_sample_options().
                    try:
                        tier, min_agreement, code_switch, order_by = _parse_sample_options({
                            "tier": qs.get("tier", [None])[0],
                            "min_agreement": qs.get("min_agreement", [None])[0],
                            "code_switch": qs.get("code_switch", [None])[0],
                            "order_by": qs.get("order_by", [None])[0],
                        })
                    except ValueError:
                        tier = min_agreement = code_switch = None
                        order_by = "random"
                    try:
                        result = _write(
                            lambda conn: asyncio.run(run_calibrate_sample(
                                conn=conn, n=_AUTO_REFILL_N, tier=tier,
                                min_agreement=min_agreement, code_switch=code_switch,
                                order_by=order_by,
                            ))
                        )
                        if result["queued"]:
                            refilled = result
                            item = _read(lambda conn: _overlay_item(
                                next_pending(conn, batch, source, order, exclude_ids=set(_local_decisions))
                            ))
                    except CatalogBusyError:
                        pass
                self._send_json({"item": item, "refilled": refilled, "mode": mode})
                return

            if parsed.path == "/api/item":
                seg_id = qs.get("id", [None])[0]
                if not seg_id:
                    self.send_error(400, "missing id")
                    return
                item, mode = _read_or_offline(
                    lambda conn: _overlay_item(get_item(conn, seg_id)),
                    lambda: _offline_get_item(seg_id),
                )
                self._send_json({"item": item, "mode": mode})
                return

            if parsed.path == "/api/history":
                batch = qs.get("batch", [None])[0] or None
                limit = int(qs.get("limit", ["20"])[0])
                items, mode = _read_or_offline(
                    lambda conn: _merge_history(list_history(conn, batch, limit), batch, limit),
                    lambda: _offline_list_history(batch, limit),
                )
                self._send_json({"items": items, "mode": mode})
                return

            if parsed.path == "/api/batches":
                batches, mode = _read_or_offline(
                    lambda conn: _live_list_batches(conn),
                    _offline_list_batches,
                )
                self._send_json({"batches": batches, "mode": mode})
                return

            if parsed.path == "/api/sources":
                sources, mode = _read_or_offline(list_sources, _offline_list_sources)
                self._send_json({"sources": sources, "mode": mode})
                return

            if parsed.path == "/api/stats":
                batch = qs.get("batch", [None])[0] or None
                source = qs.get("source", [None])[0] or None
                stats, mode = _read_or_offline(
                    lambda conn: _stats_with_overlay(queue_stats(conn, batch, source), batch, source),
                    lambda: _offline_queue_stats(batch, source),
                )
                stats["mode"] = mode
                self._send_json(stats)
                return

            if parsed.path == "/api/summary":
                batch = qs.get("batch", [None])[0] or None
                summary, mode = _read_or_offline(
                    lambda conn: _live_summary_stats(conn, batch),
                    lambda: _offline_summary_stats(batch),
                )
                summary["mode"] = mode
                self._send_json(summary)
                return

            if parsed.path == "/api/g2p_preview":
                text = qs.get("text", [""])[0]
                preview = jyutping_preview(text)
                self._send_json(preview)
                return

            # Read-only pause-preview overlay for the NORMAL text-verify card (any
            # tier, not just gold) -- distinct from /api/pause_qc/* below, which is
            # the dedicated gold-only QC recording flow. Returns preview: null when
            # this id has no forced-alignment row yet (P0 hasn't reached it) so the
            # UI can just hide the toggle instead of erroring.
            if parsed.path == "/api/pause_preview":
                seg_id = qs.get("id", [None])[0]
                if not seg_id:
                    self.send_error(400, "missing id")
                    return
                preview = _read(pause_preview, seg_id)
                self._send_json({"preview": preview})
                return

            # ---- Pause QC (P4) -- see calibrate.py's "Pause QC" section for why
            # this is a separate flow from calibration_review above: no offline
            # buffer, no snapshot fallback -- it's a short live-catalog session.
            if parsed.path == "/api/pause_qc/next":
                seg_id = _read(pause_qc_next)
                item = _read(get_pause_qc_item, seg_id) if seg_id else None
                self._send_json({"item": item})
                return

            if parsed.path == "/api/pause_qc/item":
                seg_id = qs.get("id", [None])[0]
                if not seg_id:
                    self.send_error(400, "missing id")
                    return
                item = _read(get_pause_qc_item, seg_id)
                self._send_json({"item": item})
                return

            if parsed.path == "/api/pause_qc/report":
                self._send_json(_read(pause_qc_report))
                return

            if parsed.path == "/api/audio":
                seg_id = qs.get("id", [None])[0]
                if not seg_id:
                    self.send_error(400, "missing id")
                    return
                # Scoped to ids that are legitimately in SOME review context --
                # either the text-verify queue (calibration_review) or a
                # gold-tier Pause QC candidate (tiers.tier='gold') -- not an
                # arbitrary-id audio server. The second query is the fallback
                # for Pause QC items, which never pass through
                # calibration_review (gold segments are already 'verified'
                # there, see get_pause_qc_item()'s module-docstring rationale).
                audio_path_str, _mode = _read_or_offline(
                    lambda conn: conn.execute(
                        "SELECT s.audio_path FROM calibration_review c "
                        "JOIN segments s ON c.id = s.id WHERE c.id = ?",
                        [seg_id],
                    ).fetchone() or conn.execute(
                        "SELECT s.audio_path FROM segments s "
                        "JOIN tiers t ON t.id = s.id AND t.tier = 'gold' WHERE s.id = ?",
                        [seg_id],
                    ).fetchone(),
                    lambda: ((_offline_get_item(seg_id) or {}).get("audio_path"),),
                )
                if not audio_path_str or not audio_path_str[0]:
                    self.send_error(404, "unknown id")
                    return
                audio_path = Path(audio_path_str[0])
                if not audio_path.exists():
                    self.send_error(404, f"file missing on disk: {audio_path}")
                    return
                self._send_audio_file(audio_path)
                return

            # Speaker reference clip (T9 UI gap, 2026-07-23): "Wrong speaker ID" had
            # only an id + cluster size to judge from -- this returns a DIFFERENT
            # segment sharing the same speaker_id so the reviewer can cross-check by
            # ear. `exclude` (comma-separated ids) lets the client cycle through the
            # cluster instead of always getting the same clip back.
            if parsed.path == "/api/speaker_ref":
                speaker_id = qs.get("speaker_id", [None])[0]
                if not speaker_id:
                    self.send_error(400, "missing speaker_id")
                    return
                exclude_ids = [x for x in (qs.get("exclude", [""])[0] or "").split(",") if x]
                ref = _read(speaker_ref_segment, speaker_id, exclude_ids)
                self._send_json({"ref": ref})
                return

            if parsed.path == "/api/speaker_ref_audio":
                seg_id = qs.get("id", [None])[0]
                if not seg_id:
                    self.send_error(400, "missing id")
                    return
                # Scoped to ids present in `speakers` -- a legitimate clustered
                # corpus segment, not an arbitrary-id/path audio server.
                row = _read(
                    lambda conn: conn.execute(
                        "SELECT s.audio_path FROM speakers sp "
                        "JOIN segments s ON s.id = sp.id WHERE sp.id = ?",
                        [seg_id],
                    ).fetchone()
                )
                if not row or not row[0]:
                    self.send_error(404, "unknown id")
                    return
                audio_path = Path(row[0])
                if not audio_path.exists():
                    self.send_error(404, f"file missing on disk: {audio_path}")
                    return
                self._send_audio_file(audio_path)
                return

            self.send_error(404)

        def do_POST(self):  # noqa: N802 - stdlib method name
            try:
                self._do_POST()
            except CatalogBusyError as exc:
                self._send_json({"error": str(exc)}, status=503)

        def _do_POST(self):
            if self.path == "/api/pause_qc/submit":
                length = int(self.headers.get("Content-Length", 0))
                try:
                    payload = json.loads(self.rfile.read(length))
                    seg_id = payload["id"]
                except (KeyError, json.JSONDecodeError):
                    self.send_error(400, "malformed request body")
                    return
                try:
                    if payload.get("skip"):
                        _write(lambda conn: record_pause_qc_skip(conn, seg_id, payload.get("note")))
                    else:
                        events = payload.get("events") or []
                        if not events:
                            self._send_json({"error": "events must be non-empty (or set skip: true)"}, status=400)
                            return
                        _write(lambda conn: record_pause_qc(conn, seg_id, events))
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=400)
                    return
                self._send_json({"ok": True})
                return

            if self.path == "/api/refill":
                length = int(self.headers.get("Content-Length", 0))
                try:
                    payload = json.loads(self.rfile.read(length)) if length else {}
                    n = int(payload.get("n", 200))
                    tier, min_agreement, code_switch, order_by = _parse_sample_options(payload)
                except (json.JSONDecodeError, ValueError) as exc:
                    self._send_json({"error": f"malformed request body: {exc}"}, status=400)
                    return
                try:
                    result = _write(
                        lambda conn: asyncio.run(run_calibrate_sample(
                            conn=conn, n=n, tier=tier, min_agreement=min_agreement,
                            code_switch=code_switch, order_by=order_by,
                        ))
                    )
                except ValueError as exc:
                    self._send_json({"error": str(exc)}, status=400)
                    return
                self._send_json(result)
                return

            if self.path == "/api/prune-excluded":
                # run_calibrate_prune_excluded() flushes the local decision buffer via
                # record_decision() directly, bypassing this server's own /api/submit path
                # -- without also dropping those ids from _local_decisions here, the overlay
                # would keep serving stale 'pending' for them (the same class of bug noted
                # in the module docstring's near-incident writeup, previously only fixed by
                # restarting the server process). Snapshot the buffer's ids before flushing
                # so a full-success flush (the only case run_calibrate_flush_pending archives
                # the file for) can clear exactly those from the in-memory overlay.
                pre_flush_ids = set(load_pending_decisions())
                try:
                    result = _write(lambda conn: asyncio.run(run_calibrate_prune_excluded(conn=conn)))
                except Exception as exc:  # noqa: BLE001 -- surface any DB error to the UI, not a 500 traceback
                    self._send_json({"error": str(exc)}, status=500)
                    return
                if result.get("flushed") and not PENDING_DECISIONS_PATH.exists():
                    with _local_decisions_lock:
                        for seg_id in pre_flush_ids:
                            _local_decisions.pop(seg_id, None)
                self._send_json(result)
                return

            if self.path != "/api/submit":
                self.send_error(404)
                return
            length = int(self.headers.get("Content-Length", 0))
            try:
                payload = json.loads(self.rfile.read(length))
                seg_id = payload["id"]
                decision = payload["decision"]
                text = payload.get("text")
                flag_reason = payload.get("flag_reason")
                sample_batch = payload.get("sample_batch")
                source = payload.get("source")
            except (KeyError, json.JSONDecodeError):
                self.send_error(400, "malformed request body")
                return

            # Always buffer to the local JSONL (2026-07-13) -- never call
            # record_decision() inline here. `pipe calibrate flush-pending`
            # replays it into the catalog whenever the writer is free; see
            # the module docstring's offline-mode note for why this is
            # unconditional rather than a busy-catalog-only fallback.
            try:
                with _local_decisions_lock:
                    entry = append_pending_decision(
                        seg_id, decision, text, flag_reason,
                        sample_batch=sample_batch, source=source,
                    )
                    _local_decisions[seg_id] = entry
            except ValueError as exc:
                self._send_json({"error": str(exc)}, status=400)
                return
            stats, mode = _read_or_offline(
                lambda conn: _stats_with_overlay(queue_stats(conn), None, None),
                lambda: _offline_queue_stats(None, None),
            )
            self._send_json({"ok": True, "stats": stats, "mode": mode})

    return Handler


_PAGE_HTML = r"""<!doctype html>
<html lang="yue">
<head>
<meta charset="utf-8">
<title>Canto Corpus — Text Calibration</title>
<style>
  :root {
    color-scheme: dark;
    --bg: #14161a; --panel: #1c1f25; --panel-2: #20242b; --border: #2b2f37;
    --text: #e8e6e1; --muted: #8b939e; --dim: #5c6470;
    --accent: #6c94ff; --accent-2: #4a7dfc;
    --good: #3d8f5c; --warn: #b98a3a; --bad: #8a3a3a;
    --ins: #2f6b45; --del: #7a3535;
  }
  * { box-sizing: border-box; }
  body { font-family: -apple-system, "Noto Sans HK", "PingFang HK", sans-serif;
         margin: 0; padding: 1.2rem 1.6rem 3rem; background: var(--bg); color: var(--text); }
  h1 { font-size: 1rem; font-weight: 600; color: var(--muted); letter-spacing: 0.03em;
       margin: 0 0 0.9rem; }
  a, button { font-family: inherit; }

  /* ---- top bar: global stats + filters ---- */
  #topbar { display: flex; flex-wrap: wrap; align-items: center; gap: 1rem;
            background: var(--panel); border: 1px solid var(--border); border-radius: 10px;
            padding: 0.8rem 1.1rem; margin-bottom: 1rem; font-size: 0.85rem; }
  #topbar .stat-group { display: flex; gap: 1rem; font-variant-numeric: tabular-nums; color: var(--muted); }
  #topbar .stat-group b { color: var(--text); }
  #topbar .stat-group .verified b { color: var(--good); }
  #topbar .stat-group .rejected b { color: var(--bad); }
  #progress-bar { flex: 1 1 160px; min-width: 120px; height: 6px; border-radius: 3px;
                  background: var(--border); overflow: hidden; display: flex; }
  #progress-bar span { display: block; height: 100%; }
  .filters { display: flex; gap: 0.5rem; margin-left: auto; flex-wrap: wrap; align-items: center; }
  select { background: var(--panel-2); color: var(--text); border: 1px solid var(--border);
           border-radius: 6px; padding: 0.35rem 0.5rem; font-size: 0.82rem; }
  /* ---- sample-options group: what a Refill click queues, distinct from the
     batch/source/order group above which only scopes browsing of the
     already-queued items (added 2026-07-15) ---- */
  .sample-options { display: flex; gap: 0.4rem; align-items: center; padding-left: 0.6rem;
                     border-left: 1px solid var(--border); }
  .sample-options .label { font-size: 0.72rem; color: var(--dim); }
  #minAgreementInput { width: 5.2rem; background: var(--panel-2); color: var(--text);
                        border: 1px solid var(--border); border-radius: 6px;
                        padding: 0.35rem 0.5rem; font-size: 0.82rem; }

  /* ---- main grid: review card (left) + history (right) ---- */
  #layout { display: grid; grid-template-columns: minmax(0, 1fr) 300px; gap: 1rem; align-items: start; }
  @media (max-width: 900px) { #layout { grid-template-columns: 1fr; } }

  .card { background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 1.3rem; }
  .meta { display: flex; gap: 1.1rem; flex-wrap: wrap; color: var(--muted); font-size: 0.82rem;
          margin-bottom: 0.9rem; font-variant-numeric: tabular-nums; }
  .meta .agreement-pill { padding: 0.1rem 0.5rem; border-radius: 999px; border: 1px solid var(--border); }
  .meta .agreement-pill.low { color: var(--warn); border-color: var(--warn); }
  .meta .decision-pill { padding: 0.1rem 0.5rem; border-radius: 999px; font-weight: 600; }
  .meta .decision-pill.verified { background: var(--good); color: white; }
  .meta .decision-pill.skipped { background: var(--panel-2); color: var(--muted); }
  .meta .decision-pill.rejected { background: var(--bad); color: white; }
  .meta .decision-pill.flagged { background: var(--warn); color: #1c1300; }

  /* ---- audio + playback controls ---- */
  .player-row { display: flex; align-items: center; gap: 0.6rem; margin-bottom: 0.6rem; flex-wrap: wrap; }
  audio { flex: 1 1 260px; height: 34px; }
  .pbtn { background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
          border-radius: 6px; padding: 0.3rem 0.55rem; font-size: 0.78rem; cursor: pointer; }
  .pbtn.active { color: var(--accent); border-color: var(--accent); }
  #waveform { width: 100%; height: 56px; display: block; margin-bottom: 1rem; border-radius: 6px;
              background: var(--panel-2); cursor: pointer; }

  /* ---- Cantonese particle quick-insert toolbar ---- */
  #particles { display: flex; flex-wrap: wrap; gap: 0.35rem; margin-bottom: 0.7rem; }
  #particles button { background: var(--panel-2); color: var(--accent); border: 1px solid var(--border);
                       border-radius: 5px; padding: 0.2rem 0.5rem; font-size: 0.88rem; cursor: pointer; }
  #particles button:hover { border-color: var(--accent); }
  #particles .plabel { color: var(--dim); font-size: 0.72rem; align-self: center; margin-right: 0.2rem; }

  /* ---- ASR candidates with diff ---- */
  .candidates { display: flex; flex-direction: column; gap: 0.45rem; margin-bottom: 1rem; }
  .cand { display: flex; align-items: flex-start; gap: 0.7rem; padding: 0.55rem 0.75rem;
          background: var(--panel-2); border: 1px solid var(--border); border-radius: 7px; }
  .cand .model { color: var(--accent); font-size: 0.74rem; min-width: 84px; flex-shrink: 0;
                 padding-top: 0.15rem; }
  .cand .diff { flex: 1; font-size: 0.95rem; line-height: 1.5; }
  .cand .diff ins { text-decoration: none; background: var(--ins); color: #d7f5df; border-radius: 2px; }
  .cand .diff del { text-decoration: none; background: var(--del); color: #f7d7d7; border-radius: 2px; }
  .cand button.insert { flex-shrink: 0; background: transparent; color: var(--accent);
                         border: 1px solid var(--accent); border-radius: 6px; padding: 0.25rem 0.55rem;
                         font-size: 0.76rem; cursor: pointer; }
  .cand button.insert:hover { background: var(--accent); color: #0c1220; }
  .cand kbd { font-size: 0.68rem; color: var(--dim); border: 1px solid var(--border); border-radius: 3px;
              padding: 0 0.3rem; margin-left: 0.4rem; }

  textarea { width: 100%; min-height: 4.5rem; font-size: 1.15rem;
             background: var(--panel-2); color: var(--text); border: 1px solid var(--border); border-radius: 6px;
             padding: 0.7rem; margin-bottom: 0.5rem; resize: vertical; }
  .editor-row { display: flex; justify-content: space-between; align-items: center;
                margin-bottom: 0.9rem; font-size: 0.76rem; color: var(--dim); }
  .editor-row #undoBtn { background: none; border: 1px solid var(--border); color: var(--muted);
                          border-radius: 5px; padding: 0.2rem 0.5rem; cursor: pointer; }
  .editor-row #undoBtn:disabled { opacity: 0.35; cursor: default; }

  /* ---- Jyutping validity preview ---- */
  #jyutping-preview { font-size: 0.78rem; color: var(--dim); margin-bottom: 0.9rem;
                       font-family: ui-monospace, "SF Mono", monospace; line-height: 1.5; }
  #jyutping-preview .frac { font-weight: 600; }
  #jyutping-preview .frac.ok { color: var(--good); }
  #jyutping-preview .frac.warn { color: var(--warn); }
  #jyutping-preview .frac.bad { color: var(--bad); }
  #jyutping-preview .bad-token { color: var(--bad); text-decoration: underline wavy; }
  #jyutping-preview .amb-token { text-decoration: underline dotted; cursor: help; }
  #jyutping-preview .amb-token.tied { color: var(--warn); }
  #jyutping-preview .amb-token.ranked { color: var(--muted); }

  .actions { display: flex; gap: 0.6rem; flex-wrap: wrap; align-items: center; }
  button.action { font-size: 0.95rem; padding: 0.6rem 1.1rem; border-radius: 6px; border: none;
                  cursor: pointer; font-weight: 500; }
  #verify { background: var(--good); color: white; }
  #skip { background: var(--panel-2); color: var(--text); border: 1px solid var(--border) !important; }
  #reject { background: var(--bad); color: white; }
  #mandarin { background: var(--bad); color: white; border: 2px solid #7a0000 !important; }
  #englishOnly { background: var(--bad); color: white; border: 2px solid #7a0000 !important; }
  #otherLanguage { background: var(--bad); color: white; border: 2px solid #7a0000 !important; }
  #multiSpeaker { background: var(--bad); color: white; border: 2px solid #7a0000 !important; }
  #flag { background: var(--warn); color: #1c1300; }
  /* wrong-speaker-id checkbox (T9, 2026-07-23): a NOTE that rides along with
     whatever decision is submitted, not its own terminal action -- unlike the
     reject-style buttons above, ticking this must not force skip/reject on a
     segment whose text is otherwise fine to verify. */
  label.action-check { display: inline-flex; align-items: center; gap: 0.4rem; font-size: 0.9rem;
                        font-weight: 500; padding: 0.5rem 0.9rem; border-radius: 6px; cursor: pointer;
                        background: var(--panel-2); border: 2px solid var(--warn); color: var(--warn); }
  label.action-check input { width: 1.05rem; height: 1.05rem; cursor: pointer; accent-color: var(--warn); }
  .hint { color: var(--dim); font-size: 0.74rem; margin-top: 0.8rem; }
  #done { display: none; color: var(--muted); }
  #done button { margin-top: 0.6rem; }

  /* ---- flag-reason inline box ---- */
  #flag-box { display: none; gap: 0.5rem; align-items: center; margin-top: 0.7rem; }
  #flag-box input { flex: 1; background: var(--panel-2); color: var(--text); border: 1px solid var(--warn);
                     border-radius: 6px; padding: 0.4rem 0.6rem; font-size: 0.85rem; }
  #flag-box button { border-radius: 6px; padding: 0.35rem 0.7rem; font-size: 0.8rem; cursor: pointer; border: none; }
  #flag-confirm { background: var(--warn); color: #1c1300; }
  #flag-cancel { background: var(--panel-2); color: var(--muted); border: 1px solid var(--border) !important; }

  /* ---- refill ---- */
  #refillBtn, #pruneBtn { background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
               border-radius: 6px; padding: 0.35rem 0.6rem; font-size: 0.78rem; cursor: pointer; }
  #refill-toast { font-size: 0.76rem; color: var(--accent); margin-top: 0.5rem; display: none; }

  /* ---- history sidebar ---- */
  #history h2 { font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.04em;
                color: var(--muted); margin: 0 0 0.7rem; }
  #history-list { display: flex; flex-direction: column; gap: 0.4rem; max-height: 70vh; overflow-y: auto; }
  .hist-item { padding: 0.5rem 0.6rem; background: var(--panel-2); border: 1px solid var(--border);
               border-radius: 6px; cursor: pointer; font-size: 0.8rem; }
  .hist-item:hover { border-color: var(--accent); }
  .hist-item .hist-top { display: flex; justify-content: space-between; color: var(--dim); font-size: 0.7rem;
                          margin-bottom: 0.2rem; }
  .hist-item .hist-decision.verified { color: var(--good); }
  .hist-item .hist-decision.skipped { color: var(--muted); }
  .hist-item .hist-decision.rejected { color: var(--bad); }
  .hist-item .hist-decision.flagged { color: var(--warn); }
  .hist-item .hist-text { color: var(--text); overflow: hidden; text-overflow: ellipsis;
                           white-space: nowrap; }
  #backBtn { background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
             border-radius: 6px; padding: 0.3rem 0.6rem; font-size: 0.78rem; cursor: pointer;
             margin-bottom: 0.6rem; }
  #backBtn:disabled { opacity: 0.35; cursor: default; }

  /* ---- summary dashboard ---- */
  #summary { margin-top: 1rem; }
  #summary .summary-head { display: flex; align-items: center; gap: 0.8rem; margin-bottom: 0.8rem; }
  #summary .summary-head h2 { font-size: 0.85rem; color: var(--muted); margin: 0; text-transform: uppercase;
                               letter-spacing: 0.04em; }
  #summaryRefresh { background: var(--panel-2); color: var(--accent); border: 1px solid var(--border);
                     border-radius: 6px; padding: 0.3rem 0.65rem; font-size: 0.78rem; cursor: pointer; }
  #summary-body { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 0.9rem; }
  .stat-card { background: var(--panel-2); border: 1px solid var(--border); border-radius: 8px; padding: 0.9rem; }
  .stat-card h3 { font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.03em; color: var(--dim);
                  margin: 0 0 0.6rem; }
  .stat-card .big-number { font-size: 1.6rem; font-variant-numeric: tabular-nums; color: var(--text); }
  .stat-card .sub { color: var(--dim); font-size: 0.75rem; margin-top: 0.2rem; }
  .bar-row { display: flex; align-items: center; gap: 0.5rem; font-size: 0.78rem; margin-bottom: 0.4rem; }
  .bar-row .bar-label { width: 82px; flex-shrink: 0; color: var(--muted); overflow: hidden;
                         text-overflow: ellipsis; white-space: nowrap; }
  .bar-row .bar-track { flex: 1; height: 8px; background: var(--border); border-radius: 4px; overflow: hidden;
                         display: flex; }
  .bar-row .bar-track span { display: block; height: 100%; }
  .bar-row .bar-value { width: 32px; text-align: right; color: var(--dim); font-variant-numeric: tabular-nums; }
  #summary-empty { color: var(--dim); font-size: 0.82rem; }
  #offline-banner { display: none; background: var(--warn); color: #1c1300; font-size: 0.8rem;
                     font-weight: 600; padding: 0.5rem 0.9rem; border-radius: 8px; margin-bottom: 0.8rem; }

  /* ---- mode tabs (Text Verify / Pause QC, P4) ---- */
  #modeTabs { display: flex; gap: 0.5rem; margin-bottom: 0.8rem; }
  .mode-btn { background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
              border-radius: 7px; padding: 0.4rem 0.9rem; font-size: 0.82rem; cursor: pointer; }
  .mode-btn.active { color: var(--accent); border-color: var(--accent); background: var(--panel); }

  /* ---- pause-preview toggle (text-verify card) + text_pause rendering (both modes) ---- */
  .pause-toggle-row { display: flex; align-items: center; gap: 0.6rem; margin-bottom: 0.5rem; }
  .pause-toggle { font-size: 0.8rem; color: var(--muted); cursor: pointer; display: flex; align-items: center; gap: 0.3rem; }
  .text-pause-view { font-size: 0.95rem; line-height: 1.7; padding: 0.6rem 0.75rem; margin-bottom: 0.8rem;
                      background: var(--panel-2); border: 1px solid var(--border); border-radius: 7px; }
  .pause-tok { display: inline-block; font-size: 0.68rem; font-weight: 600; border-radius: 999px;
               padding: 0.05rem 0.4rem; margin: 0 0.15rem; vertical-align: middle; }
  .pause-tok.short { background: var(--warn); color: #1c1300; }
  .pause-tok.long { background: #c9642a; color: white; }

  /* ---- Pause QC event rows ---- */
  #pauseQcEvents { display: flex; flex-direction: column; gap: 0.45rem; margin-bottom: 1rem; }
  .pause-event { display: flex; align-items: center; gap: 0.6rem; padding: 0.5rem 0.7rem;
                 background: var(--panel-2); border: 1px solid var(--border); border-radius: 7px;
                 font-size: 0.82rem; flex-wrap: wrap; }
  .pause-event.pe-tail { opacity: 0.55; }
  .pe-mark { font-size: 1.1rem; font-weight: 600; min-width: 1.4rem; text-align: center; }
  .pe-delta { color: var(--muted); font-variant-numeric: tabular-nums; }
  .pe-plan-badge { font-size: 0.7rem; padding: 0.1rem 0.5rem; border-radius: 999px; border: 1px solid var(--border); }
  .pe-plan-badge.no_pause { color: var(--dim); }
  .pe-plan-badge.short { color: var(--warn); border-color: var(--warn); }
  .pe-plan-badge.long { color: #e08a4a; border-color: #e08a4a; }
  .pe-seek { background: transparent; color: var(--accent); border: 1px solid var(--accent);
             border-radius: 999px; width: 1.8rem; height: 1.8rem; cursor: pointer; }
  .pe-verdict-group { display: flex; gap: 0.3rem; }
  .pe-verdict { background: var(--panel); color: var(--muted); border: 1px solid var(--border);
                border-radius: 5px; padding: 0.25rem 0.5rem; font-size: 0.76rem; cursor: pointer; }
  .pe-verdict.active { background: var(--accent); color: #0c1220; border-color: var(--accent); font-weight: 600; }
  .pe-pos-ok { display: flex; align-items: center; gap: 0.3rem; color: var(--dim); font-size: 0.76rem;
               margin-left: auto; white-space: nowrap; }
  #pauseQcProgress { margin-top: 0.6rem; }
  #pauseQcDone { display: none; color: var(--muted); }
</style>
</head>
<body>
<h1>CANTO CORPUS &mdash; TEXT CALIBRATION</h1>
<div id="modeTabs">
  <button class="mode-btn active" id="modeVerifyBtn" type="button">Text Verify</button>
  <button class="mode-btn" id="modePauseQcBtn" type="button" title="Human-listen QC for the pause-token plan (P4, gold-tier only)">Pause QC</button>
</div>
<div id="offline-banner"></div>

<div id="topbar">
  <div class="stat-group">
    <span class="verified"><b id="s-verified">0</b> verified</span>
    <span><b id="s-skipped">0</b> skipped</span>
    <span class="rejected"><b id="s-rejected">0</b> rejected</span>
    <span><b id="s-flagged">0</b> flagged</span>
    <span><b id="s-pending">0</b> pending</span>
    <span style="color:var(--dim)">/ <span id="s-total">0</span></span>
  </div>
  <div id="progress-bar">
    <span id="pb-verified" style="background:var(--good)"></span>
    <span id="pb-skipped" style="background:var(--dim)"></span>
    <span id="pb-rejected" style="background:var(--bad)"></span>
    <span id="pb-flagged" style="background:var(--warn)"></span>
  </div>
  <div class="filters">
    <select id="batchSelect"><option value="">All batches</option></select>
    <select id="sourceSelect"><option value="">All sources</option></select>
    <select id="orderSelect">
      <option value="queued">Queued order</option>
      <option value="agreement_asc">Lowest agreement first</option>
      <option value="agreement_desc">Highest agreement first</option>
    </select>
    <span class="sample-options" title="Scopes what the Refill button queues (same as pipe run calibrate.sample --tier/--min-agreement/--code-switch) -- does not filter the items already in the queue.">
      <span class="label">Sample:</span>
      <select id="tierSelect">
        <option value="">any tier</option>
        <option value="auto_gold">auto_gold</option>
        <option value="silver">silver</option>
        <option value="bronze">bronze</option>
      </select>
      <input id="minAgreementInput" type="number" step="0.01" min="0" max="1" placeholder="min agr.">
      <select id="codeSwitchSelect">
        <option value="">any code-switch</option>
        <option value="only">code-switch only</option>
        <option value="exclude">no code-switch</option>
      </select>
      <select id="sampleOrderSelect" title="Which segments WITHIN the scoped tier/min-agreement/code-switch population get picked into the queue -- distinct from the browsing 'Order' dropdown above, which only re-sorts items already queued.">
        <option value="random">random sample</option>
        <option value="agreement_asc">lowest agreement first</option>
      </select>
    </span>
    <button id="refillBtn" title="Queue another sample using the Sample options above">↻ Refill</button>
    <button id="pruneBtn" title="Remove queued-but-pending segments that a later automatic gate has since excluded (tiers.tier='excluded') -- they can never become gold, reviewing them is wasted effort (T25)">🧹 Prune excluded</button>
  </div>
</div>

<div id="layout">
  <div>
    <div class="card" id="review">
      <div class="meta" id="meta"></div>
      <div id="speakerRefRow" style="display:none; align-items:center; gap:0.6rem; margin-bottom:0.6rem;">
        <button class="pbtn" id="speakerRefBtn" type="button" title="Play another segment clustered under the same speaker_id, to cross-check by ear (T9)">🔊 Play another clip from this speaker</button>
        <audio id="speakerRefPlayer" controls style="height:1.8rem;"></audio>
        <span id="speakerRefStatus" style="color:var(--muted);font-size:0.8rem"></span>
      </div>
      <div class="player-row">
        <audio id="player" controls></audio>
        <button class="pbtn" id="loopBtn" title="Loop playback">Loop</button>
        <button class="pbtn" id="autoplayBtn" title="Autoplay next segment">Autoplay</button>
        <button class="pbtn" data-speed="0.75">0.75×</button>
        <button class="pbtn" data-speed="1" style="color:var(--accent);border-color:var(--accent)">1×</button>
        <button class="pbtn" data-speed="1.25">1.25×</button>
        <button class="pbtn" data-speed="1.5">1.5×</button>
      </div>
      <canvas id="waveform" width="760" height="56" title="Click to seek"></canvas>

      <div id="textVerifyPanel">
        <div class="pause-toggle-row">
          <label class="pause-toggle"><input type="checkbox" id="pausePreviewToggle"> Pause preview (P4)</label>
          <span id="pausePreviewNote" style="display:none"></span>
        </div>
        <div id="textPauseView" class="text-pause-view" style="display:none"></div>
        <div class="candidates" id="candidates"></div>
        <div id="particles"><span class="plabel">Particles:</span></div>
        <textarea id="text" autofocus></textarea>
        <div id="jyutping-preview"></div>
        <div class="editor-row">
          <span>Click a candidate's <b>Insert</b> button (or press 1–4) to copy it in — the text box never changes on its own.</span>
          <button id="undoBtn" disabled>↩ Undo insert</button>
        </div>
        <div class="actions">
          <button class="action" id="verify">Verify (Enter)</button>
          <button class="action" id="skip">Skip (S)</button>
          <button class="action" id="reject">Reject (D)</button>
          <button class="action" id="mandarin" title="Not HK Cantonese -- rejects and records the reason">Mandarin (M)</button>
          <button class="action" id="englishOnly" title="Segment is English-only, not Cantonese -- rejects and records the reason">English only (E)</button>
          <button class="action" id="otherLanguage" title="Not HK Cantonese, not Mandarin/English (e.g. another dialect/language) -- rejects and records the reason">Other language (O)</button>
          <button class="action" id="multiSpeaker" title="Audio has more than one speaker -- rejects and records the reason (T9)">Multi-speaker (N)</button>
          <label class="action-check" for="wrongSpeakerIdCheck" title="Audio is single-speaker but filed under the wrong speaker_id -- does NOT decide the segment on its own; tick this THEN press Verify/Skip/Reject as normal. A verified segment stays verified (text_verified=true, tier=gold) with this noted alongside for T9 re-clustering triage (T9)">
            <input type="checkbox" id="wrongSpeakerIdCheck">Speaker ID looks wrong (W)
          </label>
          <button class="action" id="flag">Flag issue (F)</button>
        </div>
        <div id="flag-box">
          <input id="flag-reason" placeholder="What's wrong? (segmentation, wrong language, corrupt audio…)">
          <button id="flag-confirm">Confirm flag</button>
          <button id="flag-cancel">Cancel</button>
        </div>
        <div class="hint">Space replays/pauses audio when the text box isn't focused. Highlighted diff: <ins>green</ins> = candidate adds this, <del>red</del> = candidate removes this (relative to the box's current text). Click the waveform to seek.</div>
      </div>

      <div id="pauseQcPanel" style="display:none">
        <div id="pauseQcTextPause" class="text-pause-view"></div>
        <div id="pauseQcEvents"></div>
        <div class="actions">
          <button class="action" id="pauseQcSubmit" disabled>Submit &amp; Next</button>
          <button class="action" id="pauseQcSkip" style="background:var(--panel-2);color:var(--text);border:1px solid var(--border) !important">Skip segment (unclear audio)</button>
        </div>
        <div class="hint" id="pauseQcProgress"></div>
      </div>
    </div>
    <div id="done">
      Queue empty for this filter — no pending segments left.<br>
      <button id="doneRefillBtn">↻ Queue a new sample</button>
    </div>
    <div id="pauseQcDone">
      No gold-tier segments left to QC (or none eligible yet — pause.plan/align.chars must
      have run first). See <code>pipe calibrate pause-qc-report</code> for the aggregate
      match-rate gate result.
    </div>

    <div id="summary">
      <div class="summary-head">
        <h2>Sample summary</h2>
        <button id="summaryRefresh">↻ Refresh</button>
      </div>
      <div id="summary-body"><span id="summary-empty">Click Refresh to load.</span></div>
    </div>
  </div>

  <div id="history">
    <button id="backBtn" disabled>← Back to previous</button>
    <div id="refill-toast"></div>
    <h2>Recently reviewed</h2>
    <div id="history-list"></div>
  </div>
</div>

<script>
const DEFAULT_BATCH = __DEFAULT_BATCH__;
let current = null;
let undoStack = [];
let visitStack = [];   // ids of items shown this session, for Back navigation
let reviewingFromHistory = false;
let speakerRefShown = [];   // ids already played as a same-speaker reference clip this item (T9)
let audioCtx = null;

// Cantonese particles/fillers ASR commonly drops or mis-renders as a
// Mandarin homophone -- see the chat reference list this toolbar mirrors.
const PARTICLES = [
  '啊', '呀', '喇', '嘅', '㗎', '咩', '呢', '喎', '噃', '咧', '囉', '咯', '嘛', '啦',
  '掛', '添', '喳', '唉', '咦', '嘩', '喂', '吓', '嗯', '噉', '咁', '嗰', '哋', '喺', '畀', '緊', '咗',
];

function currentFilters() {
  return {
    batch: document.getElementById('batchSelect').value,
    source: document.getElementById('sourceSelect').value,
    order: document.getElementById('orderSelect').value,
  };
}

// Scopes what a Refill (manual or auto-on-empty) queues -- distinct from
// currentFilters() above, which only scopes browsing of items already in
// the queue. Mirrors `pipe run calibrate.sample --tier/--min-agreement/
// --code-switch` (2026-07-15).
function currentSampleOptions() {
  return {
    tier: document.getElementById('tierSelect').value,
    min_agreement: document.getElementById('minAgreementInput').value,
    code_switch: document.getElementById('codeSwitchSelect').value,
    order_by: document.getElementById('sampleOrderSelect').value,
  };
}

function qs(params) {
  return Object.entries(params).filter(([, v]) => v).map(([k, v]) => `${k}=${encodeURIComponent(v)}`).join('&');
}

// ---- diff: simple char-level LCS diff (Chinese text has no word boundaries) ----
function charDiff(a, b) {
  const n = a.length, m = b.length;
  const dp = Array.from({ length: n + 1 }, () => new Uint16Array(m + 1));
  for (let i = 1; i <= n; i++) {
    for (let j = 1; j <= m; j++) {
      dp[i][j] = a[i - 1] === b[j - 1] ? dp[i - 1][j - 1] + 1 : Math.max(dp[i - 1][j], dp[i][j - 1]);
    }
  }
  const ops = [];
  let i = n, j = m;
  while (i > 0 && j > 0) {
    if (a[i - 1] === b[j - 1]) { ops.push(['eq', a[i - 1]]); i--; j--; }
    else if (dp[i - 1][j] >= dp[i][j - 1]) { ops.push(['del', a[i - 1]]); i--; }
    else { ops.push(['ins', b[j - 1]]); j--; }
  }
  while (i > 0) { ops.push(['del', a[i - 1]]); i--; }
  while (j > 0) { ops.push(['ins', b[j - 1]]); j--; }
  ops.reverse();
  const merged = [];
  for (const [type, ch] of ops) {
    if (merged.length && merged[merged.length - 1].type === type) merged[merged.length - 1].text += ch;
    else merged.push({ type, text: ch });
  }
  return merged;
}

function escapeHtml(s) {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

// ---- P4: render a text_pause string (literal <pause-short>/<pause-long> tokens,
// see manifest.py's PAUSE_TOKENS) as coloured pills -- escapeHtml() first so any
// other angle bracket in the source text stays inert, THEN replace the exact
// escaped literal token substrings with markup (never the other way round). ----
function renderTextPauseHtml(textPause) {
  return escapeHtml(textPause || '')
    .replace(/&lt;pause-short&gt;/g, '<span class="pause-tok short">⏸ short</span>')
    .replace(/&lt;pause-long&gt;/g, '<span class="pause-tok long">⏸⏸ long</span>');
}

function renderDiffHtml(current, candidate) {
  return charDiff(current, candidate).map(({ type, text }) => {
    const t = escapeHtml(text);
    if (type === 'ins') return `<ins>${t}</ins>`;
    if (type === 'del') return `<del>${t}</del>`;
    return t;
  }).join('');
}

function rerenderCandidateDiffs() {
  if (!current) return;
  const boxText = document.getElementById('text').value;
  document.querySelectorAll('.cand .diff').forEach((el) => {
    el.innerHTML = renderDiffHtml(boxText, el.dataset.candidate);
  });
}

// ---- offline-mode banner: any API response can carry mode:'offline' when
// the catalog is unreachable and we're serving from the last snapshot +
// local decision buffer (see calibrate_server.py's module docstring) ----
function updateOfflineBanner(mode) {
  const el = document.getElementById('offline-banner');
  if (mode === 'offline') {
    el.textContent = '⚠ Catalog busy (a batch pipeline job is running) — showing the last exported snapshot. Your decisions are saved locally and will sync once the catalog frees up (pipe calibrate flush-pending).';
    el.style.display = 'block';
  } else {
    el.style.display = 'none';
  }
}

// ---- stats / progress bar ----
async function refreshStats() {
  const { batch, source } = currentFilters();
  const r = await fetch('/api/stats?' + qs({ batch, source }));
  const s = await r.json();
  updateOfflineBanner(s.mode);
  document.getElementById('s-verified').textContent = s.verified;
  document.getElementById('s-skipped').textContent = s.skipped;
  document.getElementById('s-rejected').textContent = s.rejected;
  document.getElementById('s-flagged').textContent = s.flagged;
  document.getElementById('s-pending').textContent = s.pending;
  document.getElementById('s-total').textContent = s.total;
  const total = Math.max(s.total, 1);
  document.getElementById('pb-verified').style.width = (100 * s.verified / total) + '%';
  document.getElementById('pb-skipped').style.width = (100 * s.skipped / total) + '%';
  document.getElementById('pb-rejected').style.width = (100 * s.rejected / total) + '%';
  document.getElementById('pb-flagged').style.width = (100 * s.flagged / total) + '%';
}

async function refreshHistory() {
  const { batch } = currentFilters();
  const r = await fetch('/api/history?' + qs({ batch, limit: 25 }));
  const { items } = await r.json();
  const list = document.getElementById('history-list');
  list.innerHTML = '';
  for (const it of items) {
    const div = document.createElement('div');
    div.className = 'hist-item';
    const reasonIsPrimary = (it.decision === 'flagged' || (it.decision === 'rejected' && it.flag_reason));
    let bodyText = reasonIsPrimary ? (it.flag_reason || '(no reason given)') : (it.reviewed_text || '(no text)');
    // A flag_reason can now ride with 'verified'/'skipped' too (wrong_speaker_id via
    // the T9 checkbox) -- surface it as a suffix instead of hiding it (2026-07-23).
    if (!reasonIsPrimary && it.flag_reason) {
      bodyText += ` [${it.flag_reason}]`;
    }
    div.innerHTML =
      `<div class="hist-top"><span class="hist-decision ${it.decision}">${it.decision}</span><span>${it.source}</span></div>` +
      `<div class="hist-text">${escapeHtml(bodyText)}</div>`;
    div.onclick = () => openItem(it.id);
    list.appendChild(div);
  }
}

// ---- Cantonese particle quick-insert toolbar ----
function insertAtCursor(str) {
  const box = document.getElementById('text');
  undoStack.push(box.value);
  document.getElementById('undoBtn').disabled = false;
  const start = box.selectionStart ?? box.value.length;
  const end = box.selectionEnd ?? box.value.length;
  box.value = box.value.slice(0, start) + str + box.value.slice(end);
  const pos = start + str.length;
  box.focus();
  box.setSelectionRange(pos, pos);
  rerenderCandidateDiffs();
  refreshJyutpingPreview();
}

function renderParticleToolbar() {
  const bar = document.getElementById('particles');
  for (const p of PARTICLES) {
    const btn = document.createElement('button');
    btn.textContent = p;
    btn.onclick = () => insertAtCursor(p);
    bar.appendChild(btn);
  }
}

// ---- Jyutping validity live preview ----
async function refreshJyutpingPreview() {
  const text = document.getElementById('text').value;
  const el = document.getElementById('jyutping-preview');
  if (!text.trim()) { el.innerHTML = ''; return; }
  const r = await fetch('/api/g2p_preview?' + qs({ text }));
  const p = await r.json();
  const pct = Math.round(p.valid_fraction * 100);
  const cls = p.valid_fraction >= 0.95 ? 'ok' : p.valid_fraction >= 0.80 ? 'warn' : 'bad';
  const badPart = p.bad_tokens.length
    ? ` — invalid: ${p.bad_tokens.map((t) => `<span class="bad-token">${escapeHtml(t)}</span>`).join(' ')}`
    : '';
  const ambiguous = p.ambiguous || [];
  const ambPart = ambiguous.length
    ? ` — ambiguous: ${ambiguous.map((a) => {
        const acls = a.confidence === 'tied' ? 'tied' : 'ranked';
        const title = `${a.confidence} via ${a.source}: ${a.candidates.join(' / ')}`;
        return `<span class="amb-token ${acls}" title="${escapeHtml(title)}">${escapeHtml(a.token)}</span>`;
      }).join(' ')}`
    : '';
  el.innerHTML = `jyutping: ${escapeHtml(p.jyutping) || '(none)'} &nbsp; <span class="frac ${cls}">${pct}% valid</span>${badPart}${ambPart}`;
}

async function refreshFilterOptions() {
  const [{ batches }, { sources }] = await Promise.all([
    fetch('/api/batches').then((r) => r.json()),
    fetch('/api/sources').then((r) => r.json()),
  ]);
  const batchSelect = document.getElementById('batchSelect');
  const keepBatch = batchSelect.value;
  batchSelect.querySelectorAll('option[value]:not([value=""])').forEach((o) => o.remove());
  for (const b of batches) {
    const opt = document.createElement('option');
    opt.value = b.sample_batch;
    opt.textContent = `${b.sample_batch} (${b.pending} pending)`;
    batchSelect.appendChild(opt);
  }
  batchSelect.value = keepBatch || DEFAULT_BATCH || '';

  const sourceSelect = document.getElementById('sourceSelect');
  const keepSource = sourceSelect.value;
  sourceSelect.querySelectorAll('option[value]:not([value=""])').forEach((o) => o.remove());
  for (const s of sources) {
    const opt = document.createElement('option');
    opt.value = s; opt.textContent = s;
    sourceSelect.appendChild(opt);
  }
  sourceSelect.value = keepSource || '';
}

// ---- waveform: decode via Web Audio API, draw peaks, click-to-seek ----
// markers (P4, optional): [{t_start, t_end, verdict}, ...] audio-timeline pause
// events, drawn as translucent colour blocks on top of the peaks -- used by both
// the text-verify "Pause preview" toggle and the Pause QC mode. durationSec lets
// callers pin marker positions to the segment's known duration (segments.duration_sec)
// rather than depending on decodeAudioData succeeding.
const PAUSE_VERDICT_COLORS = {
  no_pause: 'rgba(140,140,140,0.3)', short: 'rgba(185,138,58,0.55)', long: 'rgba(224,138,74,0.6)',
};

async function drawWaveform(url, markers, durationSec) {
  const canvas = document.getElementById('waveform');
  const ctx = canvas.getContext('2d');
  canvas.width = canvas.clientWidth || 760;
  ctx.clearRect(0, 0, canvas.width, canvas.height);
  let decodedDuration = durationSec || null;
  try {
    if (!audioCtx) audioCtx = new (window.AudioContext || window.webkitAudioContext)();
    const buf = await (await fetch(url)).arrayBuffer();
    const audioBuffer = await audioCtx.decodeAudioData(buf);
    decodedDuration = decodedDuration || audioBuffer.duration;
    const data = audioBuffer.getChannelData(0);
    const width = canvas.width, height = canvas.height, amp = height / 2;
    const step = Math.max(1, Math.ceil(data.length / width));
    ctx.fillStyle = 'rgba(108,148,255,0.55)';
    for (let i = 0; i < width; i++) {
      let min = 1.0, max = -1.0;
      const base = i * step;
      for (let j = 0; j < step; j++) {
        const datum = data[base + j] || 0;
        if (datum < min) min = datum;
        if (datum > max) max = datum;
      }
      ctx.fillRect(i, (1 + min) * amp, 1, Math.max(1, (max - min) * amp));
    }
  } catch (err) {
    ctx.fillStyle = 'var(--dim)';
    ctx.font = '12px sans-serif';
    ctx.fillText('(waveform unavailable)', 8, canvas.height / 2);
  }
  if (markers && markers.length && decodedDuration) {
    const width = canvas.width, height = canvas.height;
    for (const m of markers) {
      if (m.t_start == null || m.t_end == null) continue;
      ctx.fillStyle = PAUSE_VERDICT_COLORS[m.verdict] || 'rgba(255,255,255,0.12)';
      const x0 = Math.max(0, (m.t_start / decodedDuration) * width);
      const x1 = Math.min(width, (m.t_end / decodedDuration) * width);
      ctx.fillRect(x0, 0, Math.max(1.5, x1 - x0), height);
    }
  }
}

document.getElementById('waveform').addEventListener('click', (e) => {
  const player = document.getElementById('player');
  if (!player.duration) return;
  const rect = e.target.getBoundingClientRect();
  const frac = (e.clientX - rect.left) / rect.width;
  player.currentTime = frac * player.duration;
  player.play().catch(() => {});
});

// ---- P4: pause-preview toggle for the normal text-verify card -- read-only,
// fetches /api/pause_preview on demand (opt-in, see renderItem()'s reset) and
// overlays timeline markers + the rendered text_pause string. ----
document.getElementById('pausePreviewToggle').onchange = async (e) => {
  const note = document.getElementById('pausePreviewNote');
  const view = document.getElementById('textPauseView');
  if (!e.target.checked || !current) {
    view.style.display = 'none';
    note.style.display = 'none';
    if (current) drawWaveform(document.getElementById('player').src);
    return;
  }
  const r = await fetch('/api/pause_preview?' + qs({ id: current.id }));
  const { preview } = await r.json();
  if (!preview) {
    note.textContent = '(no forced-alignment data for this segment -- align.chars/pause_plan hasn\'t reached it)';
    note.style.display = 'inline';
    view.style.display = 'none';
    e.target.checked = false;
    return;
  }
  note.style.display = 'none';
  view.style.display = 'block';
  view.innerHTML = preview.unalignable
    ? '<span style="color:var(--dim)">(unalignable -- text/alignment fell out of sync, no pause plan for this segment)</span>'
    : renderTextPauseHtml(preview.text_pause);
  drawWaveform(document.getElementById('player').src, preview.plan, current.duration_sec);
};

// ---- rendering a review item (shared by loadNext / openItem) ----
function renderItem(item) {
  current = item;
  undoStack = [];
  document.getElementById('undoBtn').disabled = true;
  document.getElementById('flag-box').style.display = 'none';
  // Pause preview (P4) is opt-in per segment -- reset on every new item rather
  // than auto-fetching /api/pause_preview for segments the reviewer never asks
  // to see it for (most text-verify segments are silver/bronze with no
  // pause_plan row anyway).
  document.getElementById('pausePreviewToggle').checked = false;
  document.getElementById('textPauseView').style.display = 'none';
  document.getElementById('pausePreviewNote').style.display = 'none';

  // Speaker reference clip (T9 UI gap, 2026-07-23): exclude-list resets per
  // item so "another clip" doesn't need to remember stale ids across segments.
  speakerRefShown = [];
  document.getElementById('speakerRefStatus').textContent = '';
  document.getElementById('speakerRefPlayer').removeAttribute('src');
  document.getElementById('speakerRefRow').style.display = item.speaker_id ? 'flex' : 'none';
  // Wrong-speaker-id checkbox (T9, 2026-07-23): a note that rides along with
  // whatever decision gets submitted -- reset per item, but pre-check it when
  // reopening a segment (via history) that was already flagged this way.
  document.getElementById('wrongSpeakerIdCheck').checked = item.flag_reason === 'wrong_speaker_id';

  const agreementCls = item.agreement < 0.65 ? 'low' : '';
  let metaHtml =
    `<span>${item.source}</span><span>${item.program || ''}</span>` +
    `<span>${item.duration_sec?.toFixed(1)}s</span>` +
    `<span class="agreement-pill ${agreementCls}">agreement ${item.agreement?.toFixed(2)}</span>`;
  // speaker_id/speaker_seg_count (T9 UI gap, 2026-07-23): shown so "Wrong speaker ID"
  // is an informed judgment (does this cluster size/id look plausible for this voice?)
  // instead of a blind guess -- the button existed with no context to back it before.
  metaHtml += item.speaker_id
    ? `<span title="speaker.cluster assignment">speaker: ${escapeHtml(item.speaker_id)} (${item.speaker_seg_count ?? '?'} segs)</span>`
    : `<span style="color:var(--dim)">speaker: unclustered</span>`;
  if (item.decision && item.decision !== 'pending') {
    metaHtml += `<span class="decision-pill ${item.decision}">${item.decision}</span>`;
    // No decision-type restriction (widened 2026-07-23) -- flag_reason can now land
    // on 'verified'/'skipped' too (wrong_speaker_id via the T9 checkbox), not just
    // 'flagged'/'rejected'.
    if (item.flag_reason) {
      metaHtml += `<span style="color:var(--warn)">${escapeHtml(item.flag_reason)}</span>`;
    }
  }
  document.getElementById('meta').innerHTML = metaHtml;

  const audioUrl = '/api/audio?id=' + encodeURIComponent(item.id);
  const player = document.getElementById('player');
  player.src = audioUrl;
  player.loop = document.getElementById('loopBtn').classList.contains('active');
  drawWaveform(audioUrl);

  document.getElementById('text').value = item.reviewed_text || item.best_text || '';

  const cbox = document.getElementById('candidates');
  cbox.innerHTML = '';
  item.candidates.forEach((c, idx) => {
    const div = document.createElement('div');
    div.className = 'cand';
    const diffId = `diff-${idx}`;
    div.innerHTML =
      `<span class="model">${c.model}<br><span style="color:var(--dim)">${c.confidence?.toFixed(2) ?? ''}</span></span>` +
      `<span class="diff" id="${diffId}" data-candidate="${escapeHtml(c.text)}"></span>` +
      `<button class="insert" data-idx="${idx}">Insert<kbd>${idx + 1}</kbd></button>`;
    div.querySelector('button.insert').onclick = () => applyCandidate(c.text);
    cbox.appendChild(div);
  });
  rerenderCandidateDiffs();
  refreshJyutpingPreview();

  document.getElementById('review').style.display = '';
  document.getElementById('done').style.display = 'none';

  if (document.getElementById('autoplayBtn').classList.contains('active')) {
    player.play().catch(() => {});
  }
  document.getElementById('text').focus();
}

// ---- explicit, controlled candidate insertion (never auto-applies on click) ----
function applyCandidate(text) {
  const box = document.getElementById('text');
  undoStack.push(box.value);
  box.value = text;
  document.getElementById('undoBtn').disabled = false;
  rerenderCandidateDiffs();
  refreshJyutpingPreview();
}

function undoInsert() {
  if (!undoStack.length) return;
  document.getElementById('text').value = undoStack.pop();
  document.getElementById('undoBtn').disabled = undoStack.length === 0;
  rerenderCandidateDiffs();
  refreshJyutpingPreview();
}

// ---- navigation ----
async function loadNext() {
  const { batch, source, order } = currentFilters();
  const { tier, min_agreement, code_switch, order_by } = currentSampleOptions();
  const r = await fetch('/api/next?' + qs({ batch, source, order, tier, min_agreement, code_switch, order_by }));
  const { item, refilled } = await r.json();
  reviewingFromHistory = false;
  if (refilled) {
    showRefillToast(refilled.queued);
    refreshFilterOptions();
  }
  if (!item) {
    document.getElementById('review').style.display = 'none';
    document.getElementById('done').style.display = 'block';
    current = null;
    return;
  }
  visitStack.push(item.id);
  document.getElementById('backBtn').disabled = visitStack.length < 2;
  renderItem(item);
}

async function openItem(id) {
  // Opened from the history panel -- deliberately does NOT touch visitStack,
  // so Back navigation continues to reflect the forward-review sequence.
  const r = await fetch('/api/item?' + qs({ id }));
  const { item } = await r.json();
  if (!item) return;
  reviewingFromHistory = true;
  renderItem(item);
}

async function goBack() {
  if (visitStack.length < 2) return;
  visitStack.pop();               // drop the current item
  const prevId = visitStack[visitStack.length - 1];
  const r = await fetch('/api/item?' + qs({ id: prevId }));
  const { item } = await r.json();
  reviewingFromHistory = false;
  document.getElementById('backBtn').disabled = visitStack.length < 2;
  if (item) renderItem(item);
}

document.getElementById('backBtn').onclick = goBack;

// ---- decisions ----
async function submit(decision, flagReason) {
  if (!current) return;
  const text = document.getElementById('text').value;
  // wrong-speaker-id checkbox (T9, 2026-07-23): a note that rides along with
  // whichever decision is actually submitted, so a segment can be verified
  // (text_verified=true, tier=gold) AND flagged for re-clustering triage in
  // the same click -- it must NOT force skip/reject. An explicit flagReason
  // (mandarin/english_only/other_language/not_single_speaker) always wins --
  // those buttons are their own terminal call, the checkbox doesn't override it.
  const wrongSpeakerId = document.getElementById('wrongSpeakerIdCheck').checked;
  const effectiveFlagReason = flagReason || (wrongSpeakerId ? 'wrong_speaker_id' : null);
  await fetch('/api/submit', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      id: current.id, decision, text, flag_reason: effectiveFlagReason,
      sample_batch: current.sample_batch || null, source: current.source || null,
    }),
  });
  await Promise.all([refreshStats(), refreshHistory()]);
  if (reviewingFromHistory) {
    // stay on the history item after re-deciding, just refresh its pill
    openItem(current.id);
  } else {
    loadNext();
  }
}

document.getElementById('verify').onclick = () => submit('verified');
document.getElementById('skip').onclick = () => submit('skipped');
document.getElementById('reject').onclick = () => submit('rejected');
// Mandarin flag (added 2026-07-15): one-click reject with a fixed reason --
// must match MANDARIN_FLAG_REASON in pipeline/nodes/calibrate.py. Submits
// decision='rejected' directly (record_decision excludes the segment from
// the manifest for any 'rejected' decision), so this both flags the issue
// (reason recorded for the top_flag_reasons triage leaderboard) and drops
// the segment, in one click -- no free-text box needed.
document.getElementById('mandarin').onclick = () => submit('rejected', 'mandarin');
// "Not HK Cantonese" language-purity buttons (added 2026-07-18, same pattern as
// Mandarin above -- must match ENGLISH_ONLY_FLAG_REASON / OTHER_LANGUAGE_FLAG_REASON
// in pipeline/nodes/calibrate.py). Both submit decision='rejected' directly, excluding
// the segment from the manifest, same as Mandarin -- these are language-purity
// violations (CLAUDE.md Hard Constraint #1), not text-quality issues.
document.getElementById('englishOnly').onclick = () => submit('rejected', 'english_only');
document.getElementById('otherLanguage').onclick = () => submit('rejected', 'other_language');
// T9 speaker-purity controls (multi-speaker button added 2026-07-17, must match
// NOT_SINGLE_SPEAKER_FLAG_REASON in pipeline/nodes/calibrate.py; wrong-speaker-id
// converted from its own button to a checkbox 2026-07-23 -- owner feedback: it's a
// harmless metadata mislabel, NOT a reason to skip/reject a segment whose text is
// otherwise fine, so it must ride along with whatever decision gets submitted
// instead of being its own terminal action. See submit()'s effectiveFlagReason.
// "multi-speaker" stays a real audio defect (excludes, same as Mandarin/reject) --
// unlike wrong-speaker-id, a genuinely multi-speaker clip can never be verified.
document.getElementById('multiSpeaker').onclick = () => submit('rejected', 'not_single_speaker');
document.getElementById('undoBtn').onclick = undoInsert;

// Speaker reference clip (T9 UI gap, 2026-07-23): "Wrong speaker ID" previously had
// only an id + cluster size to go on -- this fetches and plays a DIFFERENT segment
// from the same speaker_id so the reviewer can actually cross-check by ear. Each
// click excludes ids already played this item, cycling through the cluster instead
// of repeating the same clip.
async function playSpeakerRef() {
  if (!current || !current.speaker_id) return;
  const btn = document.getElementById('speakerRefBtn');
  const status = document.getElementById('speakerRefStatus');
  btn.disabled = true;
  status.textContent = 'loading…';
  try {
    const r = await fetch('/api/speaker_ref?' + qs({ speaker_id: current.speaker_id, exclude: speakerRefShown.join(',') }));
    const { ref } = await r.json();
    if (!ref) {
      status.textContent = 'no other clip found for this speaker_id';
      return;
    }
    speakerRefShown.push(ref.id);
    const audio = document.getElementById('speakerRefPlayer');
    audio.src = '/api/speaker_ref_audio?id=' + encodeURIComponent(ref.id);
    audio.play().catch(() => {});
    status.textContent = `${ref.duration_sec?.toFixed(1)}s · ${ref.source}${ref.program ? ' · ' + ref.program : ''}`;
  } finally {
    btn.disabled = false;
  }
}
document.getElementById('speakerRefBtn').onclick = playSpeakerRef;

// ---- flag issue (4th decision, does not touch text_verified/tiers) ----
function openFlagBox() {
  document.getElementById('flag-box').style.display = 'flex';
  document.getElementById('flag-reason').value = '';
  document.getElementById('flag-reason').focus();
}
document.getElementById('flag').onclick = openFlagBox;
document.getElementById('flag-cancel').onclick = () => {
  document.getElementById('flag-box').style.display = 'none';
  document.getElementById('text').focus();
};
document.getElementById('flag-confirm').onclick = () => {
  submit('flagged', document.getElementById('flag-reason').value.trim());
};
document.getElementById('flag-reason').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') { e.preventDefault(); document.getElementById('flag-confirm').click(); }
  else if (e.key === 'Escape') { document.getElementById('flag-cancel').click(); }
});

// ---- queue refill (manual + reacting to auto-refill from /api/next) ----
async function refillQueue(n) {
  const r = await fetch('/api/refill', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ n: n || 200, ...currentSampleOptions() }),
  });
  if (!r.ok) {
    const body = await r.json().catch(() => ({}));
    alert('Refill failed: ' + (body.error || r.statusText));
    return;
  }
  await refreshFilterOptions();
  await Promise.all([refreshStats(), refreshHistory()]);
  loadNext();
}
document.getElementById('refillBtn').onclick = () => refillQueue(200);
document.getElementById('doneRefillBtn').onclick = () => refillQueue(200);

function showRefillToast(n) {
  const el = document.getElementById('refill-toast');
  el.textContent = `Auto-refilled: queued ${n} more segments`;
  el.style.display = 'block';
  clearTimeout(window._toastTimer);
  window._toastTimer = setTimeout(() => { el.style.display = 'none'; }, 4000);
}

// ---- prune stale pending rows an automatic gate has since excluded (T25) ----
async function pruneExcluded() {
  if (!confirm('Remove queued-but-pending segments that a later automatic gate has ' +
               'already excluded? This only removes never-reviewed queue entries -- ' +
               'no verified/rejected/flagged decision is touched.')) {
    return;
  }
  const r = await fetch('/api/prune-excluded', { method: 'POST' });
  if (!r.ok) {
    const body = await r.json().catch(() => ({}));
    alert('Prune failed: ' + (body.error || r.statusText));
    return;
  }
  const result = await r.json();
  const el = document.getElementById('refill-toast');
  el.textContent = `Pruned ${result.removed} stale pending row(s) (flushed ${result.flushed} buffered decision(s) first)`;
  el.style.display = 'block';
  clearTimeout(window._toastTimer);
  window._toastTimer = setTimeout(() => { el.style.display = 'none'; }, 5000);
  await Promise.all([refreshStats(), refreshHistory()]);
  loadNext();
}
document.getElementById('pruneBtn').onclick = pruneExcluded;

// ---- sample summary dashboard (explicit refresh, not auto-polling) ----
function barRow(label, value, total, color) {
  const pct = total > 0 ? (100 * value / total) : 0;
  return `<div class="bar-row"><span class="bar-label">${escapeHtml(label)}</span>` +
         `<span class="bar-track"><span style="width:${pct}%;background:${color}"></span></span>` +
         `<span class="bar-value">${value}</span></div>`;
}

async function refreshSummary() {
  const { batch } = currentFilters();
  const btn = document.getElementById('summaryRefresh');
  btn.disabled = true; btn.textContent = 'Loading…';
  const r = await fetch('/api/summary?' + qs({ batch }));
  const s = await r.json();
  btn.disabled = false; btn.textContent = '↻ Refresh';

  const dc = s.decision_counts;
  const decisionCard = `
    <div class="stat-card"><h3>Decisions (${dc.total} sampled)</h3>
      ${barRow('verified', dc.verified, dc.total, 'var(--good)')}
      ${barRow('skipped', dc.skipped, dc.total, 'var(--dim)')}
      ${barRow('rejected', dc.rejected, dc.total, 'var(--bad)')}
      ${barRow('flagged', dc.flagged, dc.total, 'var(--warn)')}
      ${barRow('pending', dc.pending, dc.total, 'var(--accent)')}
    </div>`;

  const sourceRows = Object.entries(s.by_source).map(([source, counts]) => {
    const total = Object.values(counts).reduce((a, b) => a + b, 0);
    return `<div style="margin-bottom:0.6rem"><div class="bar-row"><span class="bar-label"><b>${escapeHtml(source)}</b></span><span class="bar-value">${total}</span></div>` +
      barRow('verified', counts.verified || 0, total, 'var(--good)') +
      barRow('flagged', counts.flagged || 0, total, 'var(--warn)') + '</div>';
  }).join('') || '<span style="color:var(--dim)">no data</span>';
  const sourceCard = `<div class="stat-card"><h3>By source</h3>${sourceRows}</div>`;

  const agr = s.avg_agreement_by_decision;
  const agreementCard = `
    <div class="stat-card"><h3>Avg ASR agreement by decision</h3>
      ${Object.entries(agr).map(([d, v]) => `<div class="bar-row"><span class="bar-label">${d}</span><span class="bar-value">${v}</span></div>`).join('') || '<span style="color:var(--dim)">no data</span>'}
    </div>`;

  const editCard = `
    <div class="stat-card"><h3>Human correction size (verified)</h3>
      <div class="big-number">${s.avg_edit_distance_verified ?? '—'}</div>
      <div class="sub">avg characters changed vs ASR text, n=${s.verified_edit_sample_size}</div>
    </div>`;

  const flagRows = s.top_flag_reasons.length
    ? s.top_flag_reasons.map((f) => `<div class="bar-row"><span class="bar-label" style="width:auto;flex:1">${escapeHtml(f.reason)}</span><span class="bar-value">${f.count}</span></div>`).join('')
    : '<span style="color:var(--dim)">none yet</span>';
  const flagCard = `<div class="stat-card"><h3>Top flag reasons</h3>${flagRows}</div>`;

  document.getElementById('summary-body').innerHTML =
    decisionCard + sourceCard + agreementCard + editCard + flagCard;
}
document.getElementById('summaryRefresh').onclick = refreshSummary;

// ---- playback controls ----
document.getElementById('loopBtn').onclick = (e) => {
  e.target.classList.toggle('active');
  document.getElementById('player').loop = e.target.classList.contains('active');
};
document.getElementById('autoplayBtn').onclick = (e) => {
  e.target.classList.toggle('active');
  localStorage.setItem('calib_autoplay', e.target.classList.contains('active') ? '1' : '0');
};
if (localStorage.getItem('calib_autoplay') === '1') {
  document.getElementById('autoplayBtn').classList.add('active');
}
document.querySelectorAll('.pbtn[data-speed]').forEach((btn) => {
  btn.onclick = () => {
    document.getElementById('player').playbackRate = parseFloat(btn.dataset.speed);
    document.querySelectorAll('.pbtn[data-speed]').forEach((b) => {
      b.style.color = ''; b.style.borderColor = '';
    });
    btn.style.color = 'var(--accent)'; btn.style.borderColor = 'var(--accent)';
  };
});

// ---- filters ----
['batchSelect', 'sourceSelect', 'orderSelect'].forEach((id) => {
  document.getElementById(id).onchange = () => { refreshStats(); refreshHistory(); loadNext(); };
});

// ---- live diff + Jyutping preview re-render as you type / paste corrections manually ----
document.getElementById('text').addEventListener('input', () => {
  clearTimeout(window._diffTimer);
  window._diffTimer = setTimeout(() => {
    rerenderCandidateDiffs();
    refreshJyutpingPreview();
  }, 150);
});

// ---------------------------------------------------------------------------
// Pause QC (P4, docs/PAUSE_TOKEN_PUNCTUATION_PLAN.md) -- a second, independent
// review flow (gold-tier only) sharing the #review card's meta/player/waveform
// with the text-verify flow above, but with its own controls
// (#pauseQcPanel) and its own catalog endpoints (/api/pause_qc/*, no offline
// buffer -- see calibrate_server.py's module docstring).
// ---------------------------------------------------------------------------

const PAUSE_QC_VERDICTS = ['no_pause', 'short', 'long'];
let mode = 'verify';
let pauseQcItem = null;
let pauseQcJudgments = {};   // offset -> {perceived_verdict, position_ok}

function normalPauseEvents(item) {
  return item.plan.filter((e) => e.kind === 'normal');
}

function updatePauseQcSubmitState() {
  const total = pauseQcItem ? normalPauseEvents(pauseQcItem).length : 0;
  const judged = Object.values(pauseQcJudgments).filter((j) => j.perceived_verdict).length;
  document.getElementById('pauseQcSubmit').disabled = total === 0 || judged < total;
}

function renderPauseQcItem(item) {
  pauseQcItem = item;
  pauseQcJudgments = {};
  document.getElementById('review').style.display = '';
  document.getElementById('pauseQcPanel').style.display = '';
  document.getElementById('pauseQcDone').style.display = 'none';

  document.getElementById('meta').innerHTML =
    `<span>${item.source}</span><span>${item.program || ''}</span>` +
    `<span>${item.duration_sec?.toFixed(1)}s</span>` +
    `<span class="decision-pill verified">gold</span>`;

  const audioUrl = '/api/audio?id=' + encodeURIComponent(item.id);
  const player = document.getElementById('player');
  player.src = audioUrl;
  player.loop = document.getElementById('loopBtn').classList.contains('active');
  drawWaveform(audioUrl, item.plan, item.duration_sec);

  document.getElementById('pauseQcTextPause').innerHTML = renderTextPauseHtml(item.text_pause);

  const box = document.getElementById('pauseQcEvents');
  box.innerHTML = '';
  for (const ev of item.plan) {
    const row = document.createElement('div');
    if (ev.kind !== 'normal') {
      // trailing_tail/leading_tail marks never get a verdict/token (see
      // pause_plan.py's owner_decisions.4) -- shown for context only, nothing
      // to judge here.
      row.className = 'pause-event pe-tail';
      row.innerHTML = `<span class="pe-mark">${escapeHtml(ev.mark)}</span>` +
        `<span class="pe-delta">${ev.kind} (not tokenised)</span>`;
      box.appendChild(row);
      continue;
    }
    row.className = 'pause-event';
    row.innerHTML =
      `<span class="pe-mark">${escapeHtml(ev.mark)}</span>` +
      `<span class="pe-delta">Δt ${ev.delta_t.toFixed(2)}s</span>` +
      `<span class="pe-plan-badge ${ev.verdict}">plan: ${ev.verdict}</span>` +
      `<button class="pe-seek" type="button" title="Play from just before this pause">▶</button>` +
      `<span class="pe-verdict-group">${PAUSE_QC_VERDICTS.map((v) =>
        `<button class="pe-verdict" data-verdict="${v}">${v}</button>`).join('')}</span>` +
      `<label class="pe-pos-ok"><input type="checkbox" checked> position OK</label>`;
    row.querySelector('.pe-seek').onclick = () => {
      player.currentTime = Math.max(0, ev.t_start - 0.3);
      player.play().catch(() => {});
    };
    row.querySelectorAll('.pe-verdict').forEach((btn) => {
      btn.onclick = () => {
        row.querySelectorAll('.pe-verdict').forEach((b) => b.classList.remove('active'));
        btn.classList.add('active');
        const j = pauseQcJudgments[ev.offset] || {};
        j.perceived_verdict = btn.dataset.verdict;
        pauseQcJudgments[ev.offset] = j;
        updatePauseQcSubmitState();
      };
    });
    row.querySelector('.pe-pos-ok input').onchange = (e) => {
      const j = pauseQcJudgments[ev.offset] || {};
      j.position_ok = e.target.checked;
      pauseQcJudgments[ev.offset] = j;
    };
    box.appendChild(row);
  }
  updatePauseQcSubmitState();
  refreshPauseQcProgress();
  if (document.getElementById('autoplayBtn').classList.contains('active')) {
    player.play().catch(() => {});
  }
}

async function loadPauseQcNext() {
  const r = await fetch('/api/pause_qc/next');
  const { item } = await r.json();
  if (!item) {
    pauseQcItem = null;
    document.getElementById('review').style.display = 'none';
    document.getElementById('pauseQcDone').style.display = 'block';
    refreshPauseQcProgress();
    return;
  }
  renderPauseQcItem(item);
}

async function submitPauseQc() {
  if (!pauseQcItem) return;
  const events = normalPauseEvents(pauseQcItem).map((e) => {
    const j = pauseQcJudgments[e.offset] || {};
    return {
      offset: e.offset, mark: e.mark, plan_verdict: e.verdict,
      perceived_verdict: j.perceived_verdict,
      position_ok: j.position_ok !== undefined ? j.position_ok : true,
    };
  });
  await fetch('/api/pause_qc/submit', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ id: pauseQcItem.id, events }),
  });
  loadPauseQcNext();
}
document.getElementById('pauseQcSubmit').onclick = submitPauseQc;

async function skipPauseQc() {
  if (!pauseQcItem) return;
  await fetch('/api/pause_qc/submit', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ id: pauseQcItem.id, skip: true }),
  });
  loadPauseQcNext();
}
document.getElementById('pauseQcSkip').onclick = skipPauseQc;

async function refreshPauseQcProgress() {
  const r = await fetch('/api/pause_qc/report');
  const rep = await r.json();
  const parts = Object.entries(rep.by_plan_verdict).map(
    ([v, s]) => `${v}: match ${Math.round((s.match_rate || 0) * 100)}% / position-ok ${Math.round((s.position_ok_rate || 0) * 100)}% (n=${s.n})`
  );
  document.getElementById('pauseQcProgress').textContent =
    `${rep.n_segments_reviewed} segment(s) reviewed (${rep.n_segments_skipped} skipped) — ` +
    (parts.length ? parts.join(' · ') : 'no events judged yet');
}

function setMode(newMode) {
  if (mode === newMode) return;
  mode = newMode;
  document.getElementById('modeVerifyBtn').classList.toggle('active', mode === 'verify');
  document.getElementById('modePauseQcBtn').classList.toggle('active', mode === 'pause_qc');
  document.getElementById('textVerifyPanel').style.display = mode === 'verify' ? '' : 'none';
  document.getElementById('pauseQcPanel').style.display = 'none';
  document.getElementById('pauseQcDone').style.display = 'none';
  document.getElementById('done').style.display = 'none';
  document.getElementById('review').style.display = '';
  if (mode === 'verify') loadNext(); else loadPauseQcNext();
}
document.getElementById('modeVerifyBtn').onclick = () => setMode('verify');
document.getElementById('modePauseQcBtn').onclick = () => setMode('pause_qc');

// ---- keyboard shortcuts ----
document.addEventListener('keydown', (e) => {
  if (e.key === ' ' && document.activeElement !== document.getElementById('text')) {
    e.preventDefault();
    const p = document.getElementById('player');
    p.paused ? p.play() : p.pause();
    return;
  }
  if (mode !== 'verify') return;   // Pause QC mode has no letter shortcuts -- click-only
  const inBox = document.activeElement === document.getElementById('text');
  const inFlagReason = document.activeElement === document.getElementById('flag-reason');
  const inMinAgreement = document.activeElement === document.getElementById('minAgreementInput');
  if (inFlagReason || inMinAgreement) return;  // these have their own input handling
  if (e.key === 'Enter' && inBox && !e.shiftKey) { e.preventDefault(); submit('verified'); }
  else if (e.key.toLowerCase() === 's' && !inBox) { submit('skipped'); }
  else if (e.key.toLowerCase() === 'd' && !inBox) { submit('rejected'); }
  else if (e.key.toLowerCase() === 'm' && !inBox) { submit('rejected', 'mandarin'); }
  else if (e.key.toLowerCase() === 'e' && !inBox) { submit('rejected', 'english_only'); }
  else if (e.key.toLowerCase() === 'o' && !inBox) { submit('rejected', 'other_language'); }
  else if (e.key.toLowerCase() === 'n' && !inBox) { submit('rejected', 'not_single_speaker'); }
  else if (e.key.toLowerCase() === 'w' && !inBox) {
    // Toggles the checkbox rather than submitting -- wrong-speaker-id is a note,
    // not a terminal decision; press Verify/Skip/Reject afterwards as normal.
    const cb = document.getElementById('wrongSpeakerIdCheck');
    cb.checked = !cb.checked;
  }
  else if (e.key.toLowerCase() === 'f' && !inBox) { openFlagBox(); }
  else if (e.key === 'b' && !inBox) { document.getElementById('backBtn').click(); }
  else if (/^[1-4]$/.test(e.key) && !inBox && current) {
    const idx = parseInt(e.key, 10) - 1;
    if (current.candidates[idx]) applyCandidate(current.candidates[idx].text);
  }
});

(async function init() {
  renderParticleToolbar();
  await refreshFilterOptions();
  await Promise.all([refreshStats(), refreshHistory()]);
  await loadNext();
})();
</script>
</body>
</html>
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8420)
    parser.add_argument("--batch", default=None, help="pre-select this calibrate.sample run_id in the batch dropdown")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    # Fail fast if the catalog doesn't exist yet -- this connection is opened
    # and closed immediately, never held (see module docstring).
    connect_ro(CATALOG_PATH).close()

    handler = _build_app(args.batch)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    log.info(f"calibrate_server: listening on http://127.0.0.1:{args.port}/ (default batch={args.batch or 'all'})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

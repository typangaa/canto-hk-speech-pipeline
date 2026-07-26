"""Re-measure the speaker-clustering operating points against the live catalog.

    .venv/bin/python -m pipeline.tools.speaker_calibration_probe

Read-only (``connect_ro``). This is the tool that produces every number in
``metadata/labels/speaker_calibration.json``'s ``measured`` block, and
``docs/SPEAKER_RECLUSTER_PLAN.md`` §10 requires it to live here rather than be
re-written ad hoc each time the calibration is revisited.

Why two operating points (T40, 2026-07-26)
------------------------------------------
The clustering pipeline compares embeddings in two different spaces:

  Stage 1b  segment  vs segment           (untagged within-recording clustering)
  Stage 2   pooled group centroid vs same (global cross-recording linking)

Pooling ~N segments shrinks within-speaker noise, so the genuine/impostor
score distributions -- and therefore the right threshold -- are NOT the same
in both spaces. Calibration v1 measured only the segment space and applied the
resulting constant to both, which left Stage 2 running at FAR 8.57% when its
stated design intent was ~1%, and Stage 1b at FRR 10.66%. This probe measures
both spaces from one trial set so that can't silently happen again.

Trial sets (label-free -- no human annotation, no GPU)
------------------------------------------------------
genuine  one recording-speaker's segments split into two random halves, each
         pooled + L2-normalized -> two views of the SAME person
impostor two different ``segment_turns.speaker_tag`` values in the SAME
         recording, each fully pooled -> different people, same mic/room

KNOWN BIAS, stated because it bounds every number below: both sides come from
WITHIN one recording. That is conservative for impostors (same-session pairs
are the hardest to tell apart) but OPTIMISTIC for genuine pairs -- real
cross-recording same-speaker scores are lower, so the true FRR at any
threshold is higher than measured here. Closing that gap needs cross-recording
genuine labels, which only ``calibrate serve``'s speaker cross-check can
supply.
"""
from __future__ import annotations

import numpy as np

# Deterministic: the trial set involves a random half-split per group, so a
# fixed seed is what makes two runs of this probe comparable at all.
RNG_SEED = 20260726
MIN_SEGS_PER_GROUP = 4
COHORT_SIZE = 400

LOAD_SQL = """
    SELECT s.recording_key, st.speaker_tag, se.embedding
    FROM segment_turns st
    JOIN segments s ON s.id = st.id
    JOIN speaker_embeddings se ON se.id = st.id
    WHERE st.speaker_tag IS NOT NULL AND se.embedding IS NOT NULL
    ORDER BY s.recording_key, st.speaker_tag
"""


def l2(v: np.ndarray) -> np.ndarray:
    return v / np.maximum(np.linalg.norm(v, axis=-1, keepdims=True), 1e-12)


def eer(genuine, impostor) -> tuple[float, float]:
    """(threshold, EER) -- higher score means more same-speaker."""
    g = np.sort(np.asarray(genuine))
    i = np.sort(np.asarray(impostor))
    best = None
    for t in np.linspace(min(g[0], i[0]), max(g[-1], i[-1]), 4000):
        frr = np.searchsorted(g, t) / len(g)
        far = (len(i) - np.searchsorted(i, t)) / len(i)
        d = abs(frr - far)
        if best is None or d < best[0]:
            best = (d, float(t), (frr + far) / 2)
    return best[1], best[2]


def load_groups(conn) -> dict[tuple[str, str], np.ndarray]:
    rows = conn.execute(LOAD_SQL).fetchall()
    print(f"  {len(rows)} tagged segments with embeddings")
    acc: dict[tuple[str, str], list] = {}
    for rk, tag, emb in rows:
        acc.setdefault((rk, tag), []).append(emb)
    groups = {
        k: l2(np.asarray(v, dtype=np.float64))
        for k, v in acc.items()
        if len(v) >= MIN_SEGS_PER_GROUP
    }
    print(f"  {len(groups)} recording-speaker groups with >= {MIN_SEGS_PER_GROUP} segments")
    return groups


def build_pairs(groups, rng):
    """-> (segment-level, group-level) genuine/impostor score lists."""
    gen_seg, gen_grp = [], []
    for E in groups.values():
        idx = rng.permutation(len(E))
        a, b = E[idx[: len(E) // 2]], E[idx[len(E) // 2:]]
        gen_grp.append(float(l2(a.mean(0)) @ l2(b.mean(0))))
        gen_seg.append(float(a[0] @ b[0]))

    by_rec: dict[str, list] = {}
    for (rk, _tag), E in groups.items():
        by_rec.setdefault(rk, []).append((l2(E.mean(0)), E))
    imp_seg, imp_grp, n_multi = [], [], 0
    for lst in by_rec.values():
        if len(lst) < 2:
            continue
        n_multi += 1
        for i in range(len(lst)):
            for j in range(i + 1, len(lst)):
                imp_grp.append(float(lst[i][0] @ lst[j][0]))
                imp_seg.append(float(lst[i][1][0] @ lst[j][1][0]))
    print(f"  {n_multi} recordings with >=2 usable groups")
    print(f"  genuine pairs: {len(gen_grp)}   impostor pairs: {len(imp_grp)}")
    return (gen_seg, imp_seg), (gen_grp, imp_grp)


def report(label: str, genuine, impostor, frozen: float | None) -> None:
    g, i = np.asarray(genuine), np.asarray(impostor)
    t, e = eer(g, i)
    print(f"\n=== {label} ===")
    print(f"  EER : {e * 100:.2f}%  @ threshold {t:.3f}")
    if frozen is not None:
        print(f"  @{frozen:.3f} (frozen): FRR {(g < frozen).mean() * 100:.2f}%   "
              f"FAR {(i >= frozen).mean() * 100:.2f}%")
    print(f"  genuine  p01/p05/p50/p95 : {np.round(np.quantile(g, [.01, .05, .5, .95]), 3)}")
    print(f"  impostor p05/p50/p95/p99 : {np.round(np.quantile(i, [.05, .5, .95, .99]), 3)}")
    print(f"\n  {'thresh':>8} {'FRR (over-split)':>18} {'FAR (over-merge)':>18}")
    for th in [0.45, 0.50, 0.55, 0.60, 0.66, 0.688, 0.70, 0.75, 0.80]:
        print(f"  {th:>8.3f} {(g < th).mean() * 100:>17.2f}% {(i >= th).mean() * 100:>17.2f}%")
    for target in (0.01, 0.005, 0.001):
        th = float(np.quantile(i, 1 - target))
        print(f"  FAR={target * 100:.1f}% -> threshold {th:.3f}, costs FRR {(g < th).mean() * 100:.2f}%")


def report_asnorm(groups, rng) -> None:
    """Z-norm each score against a cross-recording cohort, then re-measure."""
    keys = list(groups)
    cents = {k: l2(groups[k].mean(0)) for k in keys}
    cohort_keys = [keys[i] for i in rng.permutation(len(keys))[:COHORT_SIZE]]
    cohort = np.stack([cents[k] for k in cohort_keys])
    cohort_rec = np.array([k[0] for k in cohort_keys])

    stats = {}
    for k in keys:
        s = cohort[cohort_rec != k[0]] @ cents[k]
        stats[k] = (s.mean(), s.std() + 1e-9)

    gen = []
    for k, E in groups.items():
        idx = rng.permutation(len(E))
        raw = float(l2(E[idx[: len(E) // 2]].mean(0)) @ l2(E[idx[len(E) // 2:]].mean(0)))
        m, sd = stats[k]
        gen.append((raw - m) / sd)

    by_rec: dict[str, list] = {}
    for k in keys:
        by_rec.setdefault(k[0], []).append(k)
    imp = []
    for lst in by_rec.values():
        for i in range(len(lst)):
            for j in range(i + 1, len(lst)):
                ka, kb = lst[i], lst[j]
                raw = float(cents[ka] @ cents[kb])
                ma, sa = stats[ka]
                mb, sb = stats[kb]
                imp.append(0.5 * ((raw - ma) / sa + (raw - mb) / sb))

    t, e = eer(gen, imp)
    print(f"\n=== AS-Norm (Z-norm, {COHORT_SIZE}-group cross-recording cohort), GROUP level ===")
    print(f"  EER : {e * 100:.2f}%  @ normalized threshold {t:.3f}")


def main() -> int:
    from pipeline.catalog.catalog import connect_ro
    from pipeline.nodes.speaker import STAGE1_SPLIT_COSINE, STAGE2_MERGE_COSINE

    rng = np.random.default_rng(RNG_SEED)
    print("loading tagged segments + embeddings ...")
    groups = load_groups(connect_ro())
    (gen_seg, imp_seg), (gen_grp, imp_grp) = build_pairs(groups, rng)

    report("SEGMENT level -- where Stage 1b decides", gen_seg, imp_seg, STAGE1_SPLIT_COSINE)
    report("GROUP-CENTROID level -- where Stage 2 decides", gen_grp, imp_grp, STAGE2_MERGE_COSINE)
    report_asnorm(groups, rng)
    print("\nNOTE: genuine pairs are same-recording half-splits, so every FRR above is "
          "optimistic for the cross-recording case Stage 2 actually runs on.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

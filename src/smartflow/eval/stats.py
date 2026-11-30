"""Bootstrap CI và Wilcoxon signed-rank exact, thuần Python (ADR-005: scipy không có trong §11)."""

import math
import random
from collections.abc import Sequence


def mean(values: Sequence[float]) -> float:
    return sum(values) / len(values) if values else float("nan")


def bootstrap_ci(
    values: Sequence[float], *, resamples: int, level: float, seed: int
) -> tuple[float, float]:
    """Percentile bootstrap CI của mean."""
    if not values:
        return float("nan"), float("nan")
    if len(values) == 1:
        return values[0], values[0]
    rng = random.Random(seed)
    n = len(values)
    means = sorted(sum(rng.choices(values, k=n)) / n for _ in range(resamples))
    alpha = (1 - level) / 2
    lo = means[max(0, math.floor(alpha * resamples))]
    hi = means[min(resamples - 1, math.ceil((1 - alpha) * resamples) - 1)]
    return lo, hi


def _ranks(abs_values: Sequence[float]) -> list[float]:
    """Rank trung bình cho giá trị bằng nhau, bắt đầu từ 1."""
    order = sorted(range(len(abs_values)), key=lambda i: abs_values[i])
    ranks = [0.0] * len(abs_values)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and abs_values[order[j + 1]] == abs_values[order[i]]:
            j += 1
        for k in range(i, j + 1):
            ranks[order[k]] = (i + j) / 2 + 1
        i = j + 1
    return ranks


def wilcoxon_signed_rank(diffs: Sequence[float]) -> tuple[float, float]:
    """(W+, p two-sided) exact theo phân phối hoán vị dấu. Bỏ diff = 0 (Wilcoxon)."""
    nonzero = [d for d in diffs if d != 0]
    n = len(nonzero)
    if n == 0:
        return 0.0, 1.0
    ranks = _ranks([abs(d) for d in nonzero])
    w_plus = sum(r for r, d in zip(ranks, nonzero, strict=True) if d > 0)
    # Rank có thể là x.5 → nhân 2 để đếm phân phối trên số nguyên.
    doubled = [round(2 * r) for r in ranks]
    total = sum(doubled)
    counts = [0] * (total + 1)
    counts[0] = 1
    for r in doubled:
        for s in range(total, r - 1, -1):
            counts[s] += counts[s - r]
    observed = round(2 * w_plus)
    centre = total / 2
    dev = abs(observed - centre)
    extreme = sum(c for s, c in enumerate(counts) if abs(s - centre) >= dev - 1e-9)
    return w_plus, min(1.0, extreme / 2**n)

"""Deterministic Zipf-skewed payer-provider key generator for healthcare RCM workloads."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
from numpy.typing import NDArray

DEFAULT_NUM_PAYERS = 50
DEFAULT_NUM_PROVIDERS = 50
DEFAULT_ZIPF_ALPHA = 1.35
DEFAULT_MIN_TOP2_SHARE = 0.35
DEFAULT_MAX_TOP2_SHARE = 0.45


@dataclass(frozen=True, slots=True)
class SkewKeyCatalog:
    """Catalog of distinct synthetic (payer_id, provider_id, payer_provider_key) tuples."""

    payer_ids: tuple[str, ...]
    provider_ids: tuple[str, ...]
    payer_provider_keys: tuple[str, ...]

    @property
    def size(self) -> int:
        """Total number of distinct payer-provider combinations."""
        return len(self.payer_provider_keys)


@dataclass(frozen=True, slots=True)
class SkewSampleStats:
    """Observed concentration statistics for a generated claim key sample."""

    distinct_key_count: int
    total_rows: int
    top2_keys: tuple[str, str]
    top2_share: float
    max_key_count: int
    median_key_count: float
    max_to_median_ratio: float


def build_payer_provider_catalog(
    num_payers: int = DEFAULT_NUM_PAYERS,
    num_providers: int = DEFAULT_NUM_PROVIDERS,
) -> SkewKeyCatalog:
    """Build a deterministic catalog of >= 2,500 synthetic payer-provider key pairs.

    Zero-PHI prefixes ``SYN-PAY-`` and ``SYN-PRV-`` are strictly enforced. The first two
    entries pair distinct flagship payers and providers so the top-2 hot keys represent
    two separate major payer-provider contracts.
    """
    if num_payers * num_providers < 2_500:
        msg = (
            f"Catalog must contain at least 2,500 distinct pairs; "
            f"got {num_payers} x {num_providers} = {num_payers * num_providers}."
        )
        raise ValueError(msg)

    ordered_pairs: list[tuple[int, int]] = [(1, 1), (2, 2)]
    seen: set[tuple[int, int]] = set(ordered_pairs)

    for payer_idx in range(1, num_payers + 1):
        for provider_idx in range(1, num_providers + 1):
            pair = (payer_idx, provider_idx)
            if pair not in seen:
                ordered_pairs.append(pair)
                seen.add(pair)

    payer_ids = tuple(f"SYN-PAY-{p:04d}" for p, _ in ordered_pairs)
    provider_ids = tuple(f"SYN-PRV-{r:04d}" for _, r in ordered_pairs)
    keys = tuple(f"{p}|{r}" for p, r in zip(payer_ids, provider_ids, strict=True))

    return SkewKeyCatalog(
        payer_ids=payer_ids,
        provider_ids=provider_ids,
        payer_provider_keys=keys,
    )


def compute_zipf_probabilities(
    num_keys: int,
    alpha: float = DEFAULT_ZIPF_ALPHA,
    min_top2_share: float = DEFAULT_MIN_TOP2_SHARE,
    max_top2_share: float = DEFAULT_MAX_TOP2_SHARE,
) -> NDArray[np.float64]:
    """Compute Zipf(alpha) probabilities calibrated so top-2 share stays inside bounds.

    When natural Zipf(alpha) places the top-2 combined probability outside
    ``[min_top2_share + 0.015, max_top2_share - 0.015]``, the head (ranks 1..2) and tail
    (ranks 3..K) are reweighted while preserving exact Zipf decay within each segment.
    """
    if num_keys < 3:
        msg = f"num_keys must be >= 3, got {num_keys}"
        raise ValueError(msg)
    if alpha <= 1.0:
        msg = f"Zipf alpha must be > 1.0, got {alpha}"
        raise ValueError(msg)
    if not (0.0 < min_top2_share < max_top2_share < 1.0):
        msg = (
            f"Invalid top-2 share bounds: [{min_top2_share}, {max_top2_share}]. "
            "Expected 0 < min_top2_share < max_top2_share < 1."
        )
        raise ValueError(msg)

    ranks = np.arange(1, num_keys + 1, dtype=np.float64)
    raw_weights = np.power(ranks, -alpha)
    probs = raw_weights / float(np.sum(raw_weights))

    natural_top2 = float(probs[0] + probs[1])
    safe_low = min_top2_share + 0.015
    safe_high = max_top2_share - 0.015
    if safe_low > safe_high:
        target_top2 = 0.5 * (min_top2_share + max_top2_share)
    elif natural_top2 < safe_low or natural_top2 > safe_high:
        target_top2 = 0.5 * (min_top2_share + max_top2_share)
    else:
        return probs

    head = raw_weights[:2]
    tail = raw_weights[2:]
    calibrated = np.empty_like(raw_weights)
    calibrated[:2] = (head / float(np.sum(head))) * target_top2
    calibrated[2:] = (tail / float(np.sum(tail))) * (1.0 - target_top2)
    return calibrated


def sample_skewed_key_indices(
    claim_line_count: int,
    catalog: SkewKeyCatalog,
    seed: int = 202701,
    alpha: float = DEFAULT_ZIPF_ALPHA,
    min_top2_share: float = DEFAULT_MIN_TOP2_SHARE,
    max_top2_share: float = DEFAULT_MAX_TOP2_SHARE,
) -> tuple[NDArray[np.int32], SkewSampleStats]:
    """Deterministically sample skewed catalog indices for ``claim_line_count`` rows.

    Uses ``numpy.random.Generator(PCG64(seed))`` with inverse-CDF binary search so output
    is identical across macOS ARM64 and Ubuntu x86_64. Every key in ``catalog`` is seeded
    with one baseline row before sampling the remaining rows, ensuring all ``>= 2,500``
    distinct pairs appear and the median key frequency is strictly positive.
    """
    num_keys = catalog.size
    if claim_line_count < num_keys:
        msg = (
            f"claim_line_count ({claim_line_count}) must be >= catalog size ({num_keys}) "
            "to guarantee full key coverage."
        )
        raise ValueError(msg)

    rng = np.random.Generator(np.random.PCG64(seed))

    # Adjust target share on the Zipf-drawn remainder so total (base + drawn) hits [min, max].
    remainder = claim_line_count - num_keys
    midpoint = 0.5 * (min_top2_share + max_top2_share)
    adjusted_min = min_top2_share
    adjusted_max = max_top2_share
    if remainder > 0:
        # Total top-2 count = 2 + remainder * p_top2 -> p_top2 = (target * N - 2) / remainder.
        target_draw_low = max(0.01, (min_top2_share * claim_line_count - 2.0) / remainder)
        target_draw_high = min(0.99, (max_top2_share * claim_line_count - 2.0) / remainder)
        if target_draw_low < target_draw_high:
            adjusted_min = target_draw_low
            adjusted_max = target_draw_high
        else:
            adjusted_min = max(0.01, midpoint - 0.02)
            adjusted_max = min(0.99, midpoint + 0.02)

    probs = compute_zipf_probabilities(
        num_keys=num_keys,
        alpha=alpha,
        min_top2_share=adjusted_min,
        max_top2_share=adjusted_max,
    )
    cdf = np.cumsum(probs, dtype=np.float64)
    cdf[-1] = 1.0

    base_indices = np.arange(num_keys, dtype=np.int32)
    uniform_draws = rng.random(remainder, dtype=np.float64)
    sampled_indices = np.clip(
        np.searchsorted(cdf, uniform_draws, side="right").astype(np.int32),
        0,
        num_keys - 1,
    )

    combined = np.concatenate((base_indices, sampled_indices))
    permutation = rng.permutation(claim_line_count)
    shuffled = combined[permutation]

    counts = np.bincount(shuffled, minlength=num_keys)
    sorted_idx = np.argsort(counts)[::-1]
    top1_idx = int(sorted_idx[0])
    top2_idx = int(sorted_idx[1])
    top2_total = int(counts[top1_idx]) + int(counts[top2_idx])
    top2_share = top2_total / float(claim_line_count)
    max_count = int(counts[top1_idx])
    median_count = float(np.median(counts))
    ratio = max_count / median_count if median_count > 0.0 else float("inf")

    stats = SkewSampleStats(
        distinct_key_count=int(np.count_nonzero(counts)),
        total_rows=claim_line_count,
        top2_keys=(catalog.payer_provider_keys[top1_idx], catalog.payer_provider_keys[top2_idx]),
        top2_share=top2_share,
        max_key_count=max_count,
        median_key_count=median_count,
        max_to_median_ratio=ratio,
    )
    return shuffled, stats

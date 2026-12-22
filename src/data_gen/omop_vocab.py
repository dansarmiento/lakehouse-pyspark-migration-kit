"""Deterministic 5-level OMOP concept and concept_ancestor DAG generator."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from numpy.typing import NDArray

VOCABULARY_VERSION = "v2027.01-SYN"

# Canonical OMOP standard condition root concepts for the 4 clinical hierarchies.
OMOP_ROOT_CONCEPTS: tuple[tuple[int, str, str], ...] = (
    (201820, "Diabetes mellitus", "Diabetes"),
    (316139, "Heart failure", "Heart Failure"),
    (255573, "Chronic obstructive lung disease", "COPD"),
    (132797, "Sepsis", "Sepsis"),
)

_LEVEL1_QUALIFIERS: tuple[str, ...] = (
    "Acute presentation",
    "Chronic progression",
    "Complicated syndrome",
    "Uncomplicated phenotype",
    "Post-procedural subtype",
    "Refractory course",
    "Secondary etiology",
    "Severe exacerbation",
    "Early-onset variant",
    "High-risk clinical cluster",
)


@dataclass(frozen=True, slots=True)
class _ProfileSizing:
    total_concepts: int
    total_ancestors: int
    n_level0: int
    n_level1: int
    n_level2: int
    n_level3: int
    n_level4: int
    dag_shortcut_edges: int


_PROFILE_SIZING: dict[Literal["ci_mini", "benchmark_1m"], _ProfileSizing] = {
    # Tree closure: 1*4 + 2*40 + 3*2708 + 4*1648 + 5*600 = 17,800; + 200 DAG shortcuts = 18,000.
    "ci_mini": _ProfileSizing(
        total_concepts=5_000,
        total_ancestors=18_000,
        n_level0=4,
        n_level1=40,
        n_level2=2_708,
        n_level3=1_648,
        n_level4=600,
        dag_shortcut_edges=200,
    ),
    # Tree closure: 1*4 + 2*40 + 3*27908 + 4*16048 + 5*6000 = 178,000; + 2,000 shortcuts = 180,000.
    "benchmark_1m": _ProfileSizing(
        total_concepts=50_000,
        total_ancestors=180_000,
        n_level0=4,
        n_level1=40,
        n_level2=27_908,
        n_level3=16_048,
        n_level4=6_000,
        dag_shortcut_edges=2_000,
    ),
}


@dataclass(frozen=True, slots=True)
class OmopVocabBundle:
    """Generated OMOP concept and concept_ancestor PyArrow tables."""

    concepts: pa.Table
    concept_ancestors: pa.Table
    concept_ids: NDArray[np.int64]
    root_concept_ids: tuple[int, ...]
    vocabulary_version: str


def generate_omop_vocab(
    profile: Literal["ci_mini", "benchmark_1m"],
    seed: int = 202701,
) -> OmopVocabBundle:
    """Generate deterministic OMOP ``concept`` and ``concept_ancestor`` DAG tables.

    Produces a 5-level (depth 0..4) multi-parent DAG rooted in Diabetes, Heart Failure,
    COPD, and Sepsis with exact row counts:
    - ``ci_mini``: 5,000 concepts, 18,000 concept_ancestor rows
    - ``benchmark_1m``: 50,000 concepts, 180,000 concept_ancestor rows
    """
    cfg = _PROFILE_SIZING[profile]
    rng = np.random.Generator(np.random.PCG64(seed + 101))

    # 1. Assign deterministic concept IDs for levels 0..4.
    l0_ids = np.array([cid for cid, _, _ in OMOP_ROOT_CONCEPTS], dtype=np.int64)
    n_non_root = cfg.total_concepts - cfg.n_level0
    non_root_ids = np.arange(1_000_000, 1_000_000 + n_non_root, dtype=np.int64)

    off1 = cfg.n_level1
    off2 = off1 + cfg.n_level2
    off3 = off2 + cfg.n_level3

    l1_ids = non_root_ids[:off1]
    l2_ids = non_root_ids[off1:off2]
    l3_ids = non_root_ids[off2:off3]
    l4_ids = non_root_ids[off3:]

    # 2. Build deterministic parent chains across levels 1..4.
    # Level 1 -> Level 0 (10 per root, balanced).
    l1_root_idx = np.repeat(np.arange(cfg.n_level0, dtype=np.int32), cfg.n_level1 // cfg.n_level0)
    l1_p0 = l0_ids[l1_root_idx]

    # Level 2 -> Level 1 (balanced modulo so every L1 node has >= 67 L2 children).
    l2_p1_idx = np.arange(cfg.n_level2, dtype=np.int32) % cfg.n_level1
    l2_root_idx = l1_root_idx[l2_p1_idx]
    l2_p1 = l1_ids[l2_p1_idx]
    l2_p0 = l0_ids[l2_root_idx]

    # Level 3 -> Level 2 (deterministic RNG assignment).
    l3_p2_idx = rng.integers(0, cfg.n_level2, size=cfg.n_level3, dtype=np.int32)
    l3_p1_idx = l2_p1_idx[l3_p2_idx]
    l3_root_idx = l2_root_idx[l3_p2_idx]
    l3_p2 = l2_ids[l3_p2_idx]
    l3_p1 = l1_ids[l3_p1_idx]
    l3_p0 = l0_ids[l3_root_idx]

    # Level 4 -> Level 3 (deterministic RNG assignment).
    l4_p3_idx = rng.integers(0, cfg.n_level3, size=cfg.n_level4, dtype=np.int32)
    l4_p2_idx = l3_p2_idx[l4_p3_idx]
    l4_p1_idx = l3_p1_idx[l4_p3_idx]
    l4_root_idx = l3_root_idx[l4_p3_idx]
    l4_p3 = l3_ids[l4_p3_idx]
    l4_p2 = l2_ids[l4_p2_idx]
    l4_p1 = l1_ids[l4_p1_idx]
    l4_p0 = l0_ids[l4_root_idx]

    # 3. Add secondary DAG parent edges (p2_alt -> l4) within the same L1 branch.
    # Because p2_alt shares p1 and p0 with l4, this creates genuine multi-path DAG closure
    # where min_levels_of_separation < max_levels_of_separation on (p1, l4) and (p0, l4)
    # while adding EXACTLY cfg.dag_shortcut_edges new unique (ancestor, descendant) rows.
    n_short = cfg.dag_shortcut_edges
    short_l4_ids = l4_ids[:n_short]
    # Shift by +cfg.n_level1 wraps within the same L1 parent bucket (index % n_level1 is preserved).
    short_p2_alt_idx = (l4_p2_idx[:n_short] + cfg.n_level1) % cfg.n_level2
    # Guarantee p2_alt != p2 even in corner cases.
    same_mask = short_p2_alt_idx == l4_p2_idx[:n_short]
    if np.any(same_mask):
        short_p2_alt_idx = np.where(
            same_mask,
            (l4_p2_idx[:n_short] + 2 * cfg.n_level1) % cfg.n_level2,
            short_p2_alt_idx,
        )
    short_p2_alt_ids = l2_ids[short_p2_alt_idx]

    # 4. Assemble exact transitive closure arrays for concept_ancestor.
    all_ids = np.concatenate((l0_ids, l1_ids, l2_ids, l3_ids, l4_ids))

    # Min/max separation for L4 -> L1 and L4 -> L0 reflect DAG shortcuts on first n_short nodes.
    l4_p1_min = np.full(cfg.n_level4, 3, dtype=np.int32)
    l4_p1_min[:n_short] = 2
    l4_p1_max = np.full(cfg.n_level4, 3, dtype=np.int32)

    l4_p0_min = np.full(cfg.n_level4, 4, dtype=np.int32)
    l4_p0_min[:n_short] = 3
    l4_p0_max = np.full(cfg.n_level4, 4, dtype=np.int32)

    ancestor_parts: list[NDArray[np.int64]] = [
        all_ids,  # sep 0 (self)
        l1_p0,  # L1 -> L0 (1)
        l2_p1,  # L2 -> L1 (1)
        l2_p0,  # L2 -> L0 (2)
        l3_p2,  # L3 -> L2 (1)
        l3_p1,  # L3 -> L1 (2)
        l3_p0,  # L3 -> L0 (3)
        l4_p3,  # L4 -> L3 (1)
        l4_p2,  # L4 -> L2 (2)
        l4_p1,  # L4 -> L1 (min 2..3, max 3)
        l4_p0,  # L4 -> L0 (min 3..4, max 4)
        short_p2_alt_ids,  # DAG shortcut L4 -> L2_alt (1)
    ]
    descendant_parts: list[NDArray[np.int64]] = [
        all_ids,
        l1_ids,
        l2_ids,
        l2_ids,
        l3_ids,
        l3_ids,
        l3_ids,
        l4_ids,
        l4_ids,
        l4_ids,
        l4_ids,
        short_l4_ids,
    ]
    min_sep_parts: list[NDArray[np.int32]] = [
        np.zeros(cfg.total_concepts, dtype=np.int32),
        np.ones(cfg.n_level1, dtype=np.int32),
        np.ones(cfg.n_level2, dtype=np.int32),
        np.full(cfg.n_level2, 2, dtype=np.int32),
        np.ones(cfg.n_level3, dtype=np.int32),
        np.full(cfg.n_level3, 2, dtype=np.int32),
        np.full(cfg.n_level3, 3, dtype=np.int32),
        np.ones(cfg.n_level4, dtype=np.int32),
        np.full(cfg.n_level4, 2, dtype=np.int32),
        l4_p1_min,
        l4_p0_min,
        np.ones(n_short, dtype=np.int32),
    ]
    max_sep_parts: list[NDArray[np.int32]] = [
        np.zeros(cfg.total_concepts, dtype=np.int32),
        np.ones(cfg.n_level1, dtype=np.int32),
        np.ones(cfg.n_level2, dtype=np.int32),
        np.full(cfg.n_level2, 2, dtype=np.int32),
        np.ones(cfg.n_level3, dtype=np.int32),
        np.full(cfg.n_level3, 2, dtype=np.int32),
        np.full(cfg.n_level3, 3, dtype=np.int32),
        np.ones(cfg.n_level4, dtype=np.int32),
        np.full(cfg.n_level4, 2, dtype=np.int32),
        l4_p1_max,
        l4_p0_max,
        np.ones(n_short, dtype=np.int32),
    ]

    concept_ancestors = pa.table(
        {
            "ancestor_concept_id": pa.array(np.concatenate(ancestor_parts), type=pa.int64()),
            "descendant_concept_id": pa.array(np.concatenate(descendant_parts), type=pa.int64()),
            "min_levels_of_separation": pa.array(np.concatenate(min_sep_parts), type=pa.int32()),
            "max_levels_of_separation": pa.array(np.concatenate(max_sep_parts), type=pa.int32()),
        }
    )

    # 5. Build concept dimension table.
    all_root_idx = np.concatenate(
        (
            np.arange(cfg.n_level0, dtype=np.int32),
            l1_root_idx,
            l2_root_idx,
            l3_root_idx,
            l4_root_idx,
        )
    )
    all_depths = np.concatenate(
        (
            np.zeros(cfg.n_level0, dtype=np.int32),
            np.ones(cfg.n_level1, dtype=np.int32),
            np.full(cfg.n_level2, 2, dtype=np.int32),
            np.full(cfg.n_level3, 3, dtype=np.int32),
            np.full(cfg.n_level4, 4, dtype=np.int32),
        )
    )

    root_labels = [label for _, _, label in OMOP_ROOT_CONCEPTS]
    concept_names: list[str] = [name for _, name, _ in OMOP_ROOT_CONCEPTS]
    for idx in range(cfg.n_level1):
        root_label = root_labels[int(l1_root_idx[idx])]
        qualifier = _LEVEL1_QUALIFIERS[idx % len(_LEVEL1_QUALIFIERS)]
        concept_names.append(f"{root_label} - {qualifier}")

    for level, root_arr in (
        (2, l2_root_idx),
        (3, l3_root_idx),
        (4, l4_root_idx),
    ):
        concept_names.extend(
            f"{root_labels[int(r)]} L{level} phenotype {i:05d}"
            for i, r in enumerate(root_arr, start=1)
        )

    concept_codes = [f"SYN-OMOP-{int(cid):07d}" for cid in all_ids]
    hierarchy_roots = pc.take(
        pa.array(root_labels, type=pa.string()),
        pa.array(all_root_idx, type=pa.int32()),
    )

    concepts = pa.table(
        {
            "concept_id": pa.array(all_ids, type=pa.int64()),
            "concept_name": pa.array(concept_names, type=pa.string()),
            "domain_id": pa.array(["Condition"] * cfg.total_concepts, type=pa.string()),
            "vocabulary_id": pa.array(["SNOMED"] * cfg.total_concepts, type=pa.string()),
            "concept_class_id": pa.array(
                ["Clinical Finding"] * cfg.total_concepts,
                type=pa.string(),
            ),
            "standard_concept": pa.array(["S"] * cfg.total_concepts, type=pa.string()),
            "concept_code": pa.array(concept_codes, type=pa.string()),
            "hierarchy_root": hierarchy_roots,
            "level_depth": pa.array(all_depths, type=pa.int32()),
            "vocabulary_version": pa.array(
                [VOCABULARY_VERSION] * cfg.total_concepts,
                type=pa.string(),
            ),
        }
    )

    return OmopVocabBundle(
        concepts=concepts,
        concept_ancestors=concept_ancestors,
        concept_ids=all_ids,
        root_concept_ids=tuple(cid for cid, _, _ in OMOP_ROOT_CONCEPTS),
        vocabulary_version=VOCABULARY_VERSION,
    )

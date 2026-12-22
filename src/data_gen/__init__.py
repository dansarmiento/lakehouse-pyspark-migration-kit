"""Deterministic synthetic healthcare data generation package."""

from __future__ import annotations

from src.data_gen.generator import DatasetGenerationSummary, build_scale_spec, generate_dataset
from src.data_gen.omop_vocab import (
    OMOP_ROOT_CONCEPTS,
    VOCABULARY_VERSION,
    OmopVocabBundle,
    generate_omop_vocab,
)
from src.data_gen.skew_profile import (
    SkewKeyCatalog,
    SkewSampleStats,
    build_payer_provider_catalog,
    compute_zipf_probabilities,
    sample_skewed_key_indices,
)

__all__ = [
    "OMOP_ROOT_CONCEPTS",
    "VOCABULARY_VERSION",
    "DatasetGenerationSummary",
    "OmopVocabBundle",
    "SkewKeyCatalog",
    "SkewSampleStats",
    "build_payer_provider_catalog",
    "build_scale_spec",
    "compute_zipf_probabilities",
    "generate_dataset",
    "generate_omop_vocab",
    "sample_skewed_key_indices",
]

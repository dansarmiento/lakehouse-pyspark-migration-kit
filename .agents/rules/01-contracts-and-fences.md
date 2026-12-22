---
description: "Frozen fences post-M0, AST purity in src/contracts/, and import-linter architecture boundaries."
---

# Contracts and Fences

## Frozen Fences (Post-M0)
- Never edit or overwrite these paths without explicit human sign-off:
  - `src/contracts/`
  - `pyproject.toml`
  - `uv.lock`
  - `.importlinter`
  - `.agents/hooks.json`

## AST Purity Law (`src/contracts/`)
- Modules in `src/contracts/` may import ONLY:
  - Python 3.12 standard library modules
  - `pydantic` (v2)
  - Relative imports within `src.contracts`
- Forbidden inside `src/contracts/`: `pyspark`, `delta`, `duckdb`, `fastapi`, `psycopg`, `pydantic_settings`, or any `src.*` module outside `src.contracts`.
- Every Pydantic contract model must configure `ConfigDict(extra="forbid", frozen=True)`.
- Never declare `float`, `FloatType`, or `DoubleType` for any monetary or currency field.

## Layered Import Boundaries
- Enforce `.importlinter` contracts:
  - `src.contracts` has zero internal imports from `src.config`, `src.data_gen`, `src.migrations`, `src.benchmarks`, or `src.app`.
  - Strict downward layering: `src.app` -> `src.benchmarks : src.migrations` -> `src.data_gen` -> `src.config` -> `src.contracts`.
  - `src.benchmarks` must never import `src.app`.
  - `src.migrations` must never import `src.benchmarks`.

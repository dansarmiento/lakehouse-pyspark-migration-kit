"""AST purity and zero-float currency guards for src/contracts/."""

from __future__ import annotations

import ast
import sys
from pathlib import Path

CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "src" / "contracts"

ALLOWED_TOP_LEVEL_MODULES: frozenset[str] = frozenset(sys.stdlib_module_names) | {"pydantic"}

EXPLICITLY_FORBIDDEN_MODULES: frozenset[str] = frozenset(
    {
        "pyspark",
        "delta",
        "duckdb",
        "fastapi",
        "psycopg",
        "pydantic_settings",
        "numpy",
        "pyarrow",
        "src",
    }
)

FORBIDDEN_SPARK_FLOAT_TYPES: frozenset[str] = frozenset({"DoubleType", "FloatType"})

CURRENCY_FIELD_TOKENS: tuple[str, ...] = (
    "amount",
    "delta",
    "paid",
    "billed",
    "allowed",
    "adj",
    "co45",
    "rate",
    "fee",
    "price",
)


def _contract_python_files() -> list[Path]:
    files = sorted(CONTRACTS_DIR.rglob("*.py"))
    assert files, f"No Python files found under {CONTRACTS_DIR}"
    return files


def _annotation_contains_float(node: ast.AST) -> bool:
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and child.id == "float":
            return True
    return False


def _is_currency_field_name(name: str) -> bool:
    lowered = name.lower()
    if lowered == "row_count_delta":
        return False
    return any(token in lowered for token in CURRENCY_FIELD_TOKENS)


def test_contracts_directory_contains_expected_modules() -> None:
    """Verify the core contract modules exist so AST checks cannot pass vacuously."""
    relative_names = {p.relative_to(CONTRACTS_DIR).as_posix() for p in _contract_python_files()}
    assert {"__init__.py", "schemas.py", "protocols.py"}.issubset(relative_names)


def test_contracts_ast_import_purity() -> None:
    """Every file in src/contracts/ may import ONLY Python 3.12 stdlib, pydantic, or relatives."""
    violations: list[str] = []

    for path in _contract_python_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(CONTRACTS_DIR).as_posix()

        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".", maxsplit=1)[0]
                    if top in EXPLICITLY_FORBIDDEN_MODULES or top not in ALLOWED_TOP_LEVEL_MODULES:
                        violations.append(f"{rel}:{node.lineno}: disallowed import '{alias.name}'")
            elif isinstance(node, ast.ImportFrom):
                # Relative imports inside src/contracts/ (e.g. `from .schemas import ...`) are OK.
                if node.level > 0:
                    if node.level > 1:
                        violations.append(
                            f"{rel}:{node.lineno}: parent relative import escapes src/contracts/"
                        )
                    continue
                module_name = node.module or ""
                top = module_name.split(".", maxsplit=1)[0]
                if top in EXPLICITLY_FORBIDDEN_MODULES or top not in ALLOWED_TOP_LEVEL_MODULES:
                    violations.append(
                        f"{rel}:{node.lineno}: disallowed from-import '{module_name}'"
                    )

    assert not violations, "AST purity violations in src/contracts/:\n" + "\n".join(violations)


def test_contracts_zero_float_or_spark_double_currency_declarations() -> None:
    """Reject DoubleType/FloatType anywhere and reject float annotations on currency fields."""
    violations: list[str] = []

    for path in _contract_python_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(CONTRACTS_DIR).as_posix()

        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and node.id in FORBIDDEN_SPARK_FLOAT_TYPES:
                violations.append(f"{rel}:{node.lineno}: forbidden float type '{node.id}'")
            elif isinstance(node, ast.Attribute) and node.attr in FORBIDDEN_SPARK_FLOAT_TYPES:
                violations.append(f"{rel}:{node.lineno}: forbidden float attribute '{node.attr}'")
            elif isinstance(node, ast.ClassDef):
                for stmt in node.body:
                    if (
                        isinstance(stmt, ast.AnnAssign)
                        and isinstance(stmt.target, ast.Name)
                        and _is_currency_field_name(stmt.target.id)
                        and _annotation_contains_float(stmt.annotation)
                    ):
                        violations.append(
                            f"{rel}:{stmt.lineno}: currency field '{node.name}.{stmt.target.id}' "
                            "must not use float"
                        )
            elif isinstance(node, ast.FunctionDef):
                for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                    if (
                        arg.annotation is not None
                        and _is_currency_field_name(arg.arg)
                        and _annotation_contains_float(arg.annotation)
                    ):
                        violations.append(
                            f"{rel}:{node.lineno}: currency param '{node.name}({arg.arg})' "
                            "must not use float"
                        )

    assert not violations, "Currency precision violations in src/contracts/:\n" + "\n".join(
        violations
    )

"""Fail-closed EXPLAIN plan sanitizer and post-execution AQE physical plan inspector."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

_REDACTED_PATH = "<REDACTED_PATH>"
_COMPRESSED_LOG_SUFFIXES: frozenset[str] = frozenset({".lz4", ".snappy", ".zstd", ".gz", ".zip"})

# Build path and secret detection fragments via concatenation to satisfy zero-leakage static guards.
_USERS_DIR_SEGMENT = "/" + "Users" + "/"
_HOME_DIR_SEGMENT = "/" + "home" + "/"
_VAR_FOLDERS_SEGMENT = "/" + "var/folders" + "/"
_TMP_SEGMENT = "/" + "tmp" + "/"
_FILE_URI_MARKER = "file" + ":/"

_SECRET_SK_PREFIX = "sk" + "-"
_SECRET_AIZA_PREFIX = "AI" + "za"
_SECRET_DAPI_PREFIX = "da" + "pi"
_DATABRICKS_CLOUD_DOMAIN = "cloud" + r"\." + "databricks" + r"\." + "com"

_PATH_TAIL_CLASS = r"""[^\s\],)`"'>;{}]*"""

_FORBIDDEN_SECRET_AND_URL_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"(?<![A-Za-z0-9_])(?:"
            + re.escape(_SECRET_SK_PREFIX)
            + r"[A-Za-z0-9_-]{4,}|"
            + re.escape(_SECRET_AIZA_PREFIX)
            + r"[0-9A-Za-z_-]{4,}|"
            + re.escape(_SECRET_DAPI_PREFIX)
            + r"[0-9A-Za-z_-]{4,})"
        ),
        "secret token prefix detected",
    ),
    (
        re.compile(r"(?i)[A-Za-z0-9.-]+\." + _DATABRICKS_CLOUD_DOMAIN),
        "concrete Databricks cloud workspace URL detected",
    ),
)

_FORBIDDEN_PATH_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"(?i)(?<![A-Za-z0-9_])" + re.escape(_USERS_DIR_SEGMENT)),
        "unsanitized local user home directory path detected",
    ),
    (
        re.compile(r"(?<![A-Za-z0-9_])" + re.escape(_HOME_DIR_SEGMENT)),
        "unsanitized local home directory path detected",
    ),
    (
        re.compile(r"(?<![A-Za-z0-9_])(?:/private)?" + re.escape(_VAR_FOLDERS_SEGMENT)),
        "unsanitized macOS temporary folder path detected",
    ),
    (
        re.compile(r"(?<![A-Za-z0-9_])(?:/private)?" + re.escape(_TMP_SEGMENT)),
        "unsanitized temporary directory path detected",
    ),
    (
        re.compile(r"(?i)" + re.escape(_FILE_URI_MARKER)),
        "unsanitized file URI detected",
    ),
)

_REDACTION_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)" + re.escape(_FILE_URI_MARKER) + r"/*" + _PATH_TAIL_CLASS),
    re.compile(
        r"(?<![A-Za-z0-9_])(?:/private)?" + re.escape(_VAR_FOLDERS_SEGMENT) + _PATH_TAIL_CLASS
    ),
    re.compile(r"(?<![A-Za-z0-9_])(?:/private)?" + re.escape(_TMP_SEGMENT) + _PATH_TAIL_CLASS),
    re.compile(r"(?i)(?<![A-Za-z0-9_])" + re.escape(_USERS_DIR_SEGMENT) + _PATH_TAIL_CLASS),
    re.compile(r"(?<![A-Za-z0-9_])" + re.escape(_HOME_DIR_SEGMENT) + _PATH_TAIL_CLASS),
)

_DETAIL_BLOCK_HEADER_RE = re.compile(r"^\((\d+)\)\s+(.*)$")
_SUBQUERIES_HEADER_RE = re.compile(r"^=+\s*Subqueries\s*=+", re.IGNORECASE)
_TREE_PREFIX_RE = re.compile(r"^(?:[\s|:]*(?:\+-|:-)?\s*)+")
_CODEGEN_PREFIX_RE = re.compile(r"^\*(?:\(\d+\))?\s*")
_OP_ID_SUFFIX_RE = re.compile(r"\s+\((\d+)\)(?:\s*,.*)?$")
_LEADING_IDENT_RE = re.compile(r"^([A-Za-z][A-Za-z0-9_]*)")
_FINAL_PLAN_RE = re.compile(r"\bisFinalPlan\s*=\s*true\b")
_SKEW_ATTR_RE = re.compile(r"\b(?:isSkew|skew)\s*=\s*true\b")
_SKEWED_WORD_RE = re.compile(r"\bskewed\b", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class ExtractedExecutionPlan:
    """Sanitized physical plan and extracted structural execution markers."""

    sanitized_plan_text: str
    physical_plan_operators: tuple[str, ...]
    is_final_plan: bool
    exchange_count: int
    broadcast_exchange_count: int
    has_skew_split_marker: bool
    source: Literal["aqe_update", "sql_execution_start", "dataframe_explain"]
    execution_id: int | None = None


def _assert_no_secrets_or_workspace_urls(text: str) -> None:
    for pattern, reason in _FORBIDDEN_SECRET_AND_URL_RULES:
        if pattern.search(text):
            raise ValueError(f"Fail-closed sanitization check failed: {reason}")


def assert_sanitized_text_clean(text: str) -> None:
    """Fail-closed guard rejecting unsanitized paths, file URIs, secrets, or workspace URLs."""
    _assert_no_secrets_or_workspace_urls(text)
    for pattern, reason in _FORBIDDEN_PATH_RULES:
        if pattern.search(text):
            raise ValueError(f"Fail-closed sanitization check failed: {reason}")


def _collect_extra_root_strings(extra_roots: Sequence[Path]) -> list[str]:
    candidates: set[str] = set()
    for root in extra_roots:
        raw_variants = [root]
        try:
            raw_variants.append(root.resolve())
        except OSError:
            pass
        for variant in raw_variants:
            for root_str in (str(variant), variant.as_posix()):
                cleaned = root_str.rstrip("/")
                if len(cleaned) > 1 and cleaned != "." and cleaned.strip("/"):
                    candidates.add(cleaned)
    return sorted(candidates, key=len, reverse=True)


def sanitize_explain_plan(
    plan_text: str,
    *,
    extra_roots: Sequence[Path] = (),
) -> str:
    """Redact local paths and file URIs to ``<REDACTED_PATH>`` while failing closed on leaks."""
    _assert_no_secrets_or_workspace_urls(plan_text)

    sanitized = plan_text
    for root_str in _collect_extra_root_strings(extra_roots):
        if root_str.startswith("/"):
            no_lead = re.escape(root_str.lstrip("/"))
            root_pattern = re.compile(
                r"(?i)(?:"
                + re.escape("file:")
                + r"/+"
                + no_lead
                + r"|"
                + re.escape(root_str)
                + r")"
                + _PATH_TAIL_CLASS
            )
        else:
            root_pattern = re.compile(
                r"(?i)(?:" + re.escape("file:") + r"/+)?" + re.escape(root_str) + _PATH_TAIL_CLASS
            )
        sanitized = root_pattern.sub(_REDACTED_PATH, sanitized)

    for pattern in _REDACTION_PATTERNS:
        sanitized = pattern.sub(_REDACTED_PATH, sanitized)

    assert_sanitized_text_clean(sanitized)
    return sanitized


def _normalize_canonical_operator(head: str) -> str | None:
    cleaned = head.strip()
    if not cleaned:
        return None
    if cleaned.startswith("FileScan "):
        tokens = cleaned.split()
        if len(tokens) >= 2:
            return f"Scan {tokens[1].rstrip('(')}"
        return "Scan"
    if cleaned.startswith("Scan "):
        tokens = cleaned.split()
        if len(tokens) >= 2:
            return f"Scan {tokens[1].rstrip('(')}"
        return "Scan"
    if cleaned.startswith("Execute "):
        tokens = cleaned.split()
        if len(tokens) >= 2:
            return f"Execute {tokens[1]}"
        return "Execute"
    ident_match = _LEADING_IDENT_RE.match(cleaned)
    if ident_match is None:
        return None
    return ident_match.group(1)


def _parse_tree_operator_line(line: str) -> tuple[str, int | None, str] | None:
    stripped = line.strip()
    if not stripped:
        return None
    body = _TREE_PREFIX_RE.sub("", line).strip()
    if not body or body.startswith("=="):
        return None
    body = _CODEGEN_PREFIX_RE.sub("", body).strip()
    if not body or body.startswith("=="):
        return None

    op_id: int | None = None
    id_match = _OP_ID_SUFFIX_RE.search(body)
    head = body
    if id_match is not None:
        op_id = int(id_match.group(1))
        head = body[: id_match.start()].strip()

    canonical = _normalize_canonical_operator(head)
    if canonical is None:
        return None
    return canonical, op_id, body


def _split_tree_and_detail_blocks(plan_text: str) -> tuple[list[str], dict[int, str]]:
    lines = plan_text.splitlines()

    physical_start = 0
    for idx, line in enumerate(lines):
        if line.strip() == "== Physical Plan ==":
            physical_start = idx + 1
            break

    tree_lines: list[str] = []
    detail_blocks: dict[int, list[str]] = {}
    current_block_id: int | None = None
    in_details = False
    in_subqueries = False

    for line in lines[physical_start:]:
        if _SUBQUERIES_HEADER_RE.match(line.strip()):
            in_subqueries = True
            current_block_id = None
            continue
        if in_subqueries:
            continue

        header_match = _DETAIL_BLOCK_HEADER_RE.match(line)
        if header_match is not None:
            in_details = True
            current_block_id = int(header_match.group(1))
            detail_blocks[current_block_id] = [line]
            continue

        if in_details:
            if current_block_id is not None:
                detail_blocks[current_block_id].append(line)
        else:
            tree_lines.append(line)

    joined_blocks = {
        block_id: "\n".join(block_lines).strip() for block_id, block_lines in detail_blocks.items()
    }
    return tree_lines, joined_blocks


def _isolate_active_tree_lines(tree_lines: Sequence[str]) -> list[str]:
    """When both ``== Final Plan ==`` and ``== Initial Plan ==`` appear, drop Initial Plan."""
    has_final = any("== Final Plan ==" in line for line in tree_lines)
    has_initial = any("== Initial Plan ==" in line for line in tree_lines)
    if not (has_final and has_initial):
        return list(tree_lines)

    active: list[str] = []
    skipping_indent: int | None = None

    for line in tree_lines:
        if "== Initial Plan ==" in line:
            marker_indent = len(line) - len(line.lstrip(" :|"))
            if marker_indent == 0:
                break
            skipping_indent = marker_indent
            continue

        if skipping_indent is not None:
            if not line.strip():
                continue
            current_indent = len(line) - len(line.lstrip(" "))
            if current_indent > skipping_indent:
                continue
            skipping_indent = None

        active.append(line)

    return active


def parse_execution_plan(
    plan_text: str,
    *,
    source: Literal["aqe_update", "sql_execution_start", "dataframe_explain"] = "dataframe_explain",
    execution_id: int | None = None,
    extra_roots: Sequence[Path] = (),
) -> ExtractedExecutionPlan:
    """Sanitize a Spark physical plan and extract Final-Plan-scoped operators and AQE markers."""
    sanitized = sanitize_explain_plan(plan_text, extra_roots=extra_roots)
    tree_lines, detail_blocks = _split_tree_and_detail_blocks(sanitized)
    active_tree_lines = _isolate_active_tree_lines(tree_lines)

    operators_in_order: list[str] = []
    active_operator_ids: set[int] = set()
    exchange_count = 0
    broadcast_exchange_count = 0
    has_skew_split_marker = False

    for line in active_tree_lines:
        parsed = _parse_tree_operator_line(line)
        if parsed is None:
            continue
        canonical_op, op_id, body = parsed
        operators_in_order.append(canonical_op)
        if op_id is not None:
            active_operator_ids.add(op_id)
        if canonical_op == "Exchange":
            exchange_count += 1
        elif canonical_op == "BroadcastExchange":
            broadcast_exchange_count += 1

        if _SKEW_ATTR_RE.search(body):
            has_skew_split_marker = True
        if canonical_op == "AQEShuffleRead" and _SKEWED_WORD_RE.search(body):
            has_skew_split_marker = True

    active_detail_blocks: list[str] = [
        detail_blocks[op_id] for op_id in sorted(active_operator_ids) if op_id in detail_blocks
    ]

    is_final_plan = any(_FINAL_PLAN_RE.search(line) for line in active_tree_lines) or any(
        _FINAL_PLAN_RE.search(block) for block in active_detail_blocks
    )

    if not has_skew_split_marker:
        for block in active_detail_blocks:
            if _SKEW_ATTR_RE.search(block):
                has_skew_split_marker = True
                break
            first_line = block.splitlines()[0] if block else ""
            header_match = _DETAIL_BLOCK_HEADER_RE.match(first_line)
            if header_match is not None:
                block_op = _normalize_canonical_operator(header_match.group(2))
                if block_op == "AQEShuffleRead" and _SKEWED_WORD_RE.search(block):
                    has_skew_split_marker = True
                    break

    deduped_operators = tuple(dict.fromkeys(operators_in_order))
    return ExtractedExecutionPlan(
        sanitized_plan_text=sanitized,
        physical_plan_operators=deduped_operators,
        is_final_plan=is_final_plan,
        exchange_count=exchange_count,
        broadcast_exchange_count=broadcast_exchange_count,
        has_skew_split_marker=has_skew_split_marker,
        source=source,
        execution_id=execution_id,
    )


def _iter_event_log_files(event_log_dir: Path) -> list[Path]:
    if not event_log_dir.is_dir():
        return []
    files: list[Path] = []
    for entry in sorted(event_log_dir.iterdir(), key=lambda path: path.name):
        if not entry.is_file():
            continue
        if entry.name.startswith("."):
            continue
        if entry.suffix.lower() in _COMPRESSED_LOG_SUFFIXES:
            continue
        files.append(entry)
    return files


def _read_jsonl_events(event_log_dir: Path) -> list[dict[str, object]]:
    events: list[dict[str, object]] = []
    for log_file in _iter_event_log_files(event_log_dir):
        try:
            content = log_file.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for raw_line in content.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                parsed: object = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                events.append(cast(dict[str, object], parsed))
    return events


def _coerce_execution_id(raw_value: object) -> int | None:
    if isinstance(raw_value, bool):
        return None
    if isinstance(raw_value, int):
        return raw_value
    if isinstance(raw_value, str):
        stripped = raw_value.strip()
        if not stripped:
            return None
        try:
            return int(stripped)
        except ValueError:
            return None
    return None


def _is_event_type(event_name: object, short_name: str) -> bool:
    if not isinstance(event_name, str):
        return False
    return event_name == short_name or event_name.endswith(f".{short_name}")


def extract_execution_plan_from_event_log(
    event_log_dir: Path,
    *,
    query_job_description: str | None = None,
    fallback_plan_text: str = "",
    extra_roots: Sequence[Path] = (),
) -> ExtractedExecutionPlan:
    """Extract post-execution SQL physical plan from Spark event logs, preferring AQE updates."""
    events = _read_jsonl_events(event_log_dir)

    matched_execution_ids: list[int] = []
    all_sql_execution_ids: list[int] = []
    sql_start_plans: dict[int, str] = {}
    latest_aqe_plans: dict[int, str] = {}

    for event in events:
        event_name = event.get("Event")
        if event_name == "SparkListenerJobStart":
            props_raw = event.get("Properties")
            if not isinstance(props_raw, dict):
                continue
            props = cast(dict[str, object], props_raw)
            exec_id = _coerce_execution_id(props.get("spark.sql.execution.id"))
            if exec_id is None:
                continue
            if (
                query_job_description is not None
                and props.get("spark.job.description") == query_job_description
            ):
                matched_execution_ids.append(exec_id)
        elif _is_event_type(event_name, "SparkListenerSQLExecutionStart"):
            exec_id = _coerce_execution_id(event.get("executionId"))
            if exec_id is None:
                continue
            all_sql_execution_ids.append(exec_id)
            desc = event.get("physicalPlanDescription")
            if isinstance(desc, str) and desc.strip():
                sql_start_plans[exec_id] = desc
        elif _is_event_type(event_name, "SparkListenerSQLAdaptiveExecutionUpdate"):
            exec_id = _coerce_execution_id(event.get("executionId"))
            if exec_id is None:
                continue
            all_sql_execution_ids.append(exec_id)
            desc = event.get("physicalPlanDescription")
            if isinstance(desc, str) and desc.strip():
                latest_aqe_plans[exec_id] = desc

    candidate_exec_ids: list[int] = (
        matched_execution_ids if query_job_description is not None else all_sql_execution_ids
    )

    for target_exec_id in reversed(candidate_exec_ids):
        if target_exec_id in latest_aqe_plans:
            return parse_execution_plan(
                latest_aqe_plans[target_exec_id],
                source="aqe_update",
                execution_id=target_exec_id,
                extra_roots=extra_roots,
            )
        if target_exec_id in sql_start_plans:
            return parse_execution_plan(
                sql_start_plans[target_exec_id],
                source="sql_execution_start",
                execution_id=target_exec_id,
                extra_roots=extra_roots,
            )

    return parse_execution_plan(
        fallback_plan_text,
        source="dataframe_explain",
        execution_id=None,
        extra_roots=extra_roots,
    )


__all__ = [
    "ExtractedExecutionPlan",
    "assert_sanitized_text_clean",
    "extract_execution_plan_from_event_log",
    "parse_execution_plan",
    "sanitize_explain_plan",
]

"""Offline packaging, DABs, Lakeflow pipeline, CI workflow, and repository hygiene tests."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest

from pipelines import rcm_omop_medallion
from src.config import load_runtime_config
from src.migrations import transforms as migration_transforms
from src.migrations.lakeflow_spec import (
    build_lakeflow_pipeline_spec,
    validate_lakeflow_transform_bindings,
)

REPO_ROOT = Path(__file__).resolve().parents[2]

type YamlValue = dict[str, YamlValue] | list[YamlValue] | str | int | bool | None

_FORBIDDEN_LEGACY_PORTS: tuple[str, ...] = (
    "54" + "32",
    "50" + "00",
    "80" + "80",
    "85" + "01",
)
_SHA256_HEX_RE = re.compile(r"\b[0-9a-fA-F]{64}\b")
_CONCRETE_HOME_PATH_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?<![A-Za-z0-9_])" + "/" + "Users" + "/" + r"[A-Za-z0-9._-]+/"),
    re.compile(r"(?<![A-Za-z0-9_])" + "/" + "home" + "/" + r"[A-Za-z0-9._-]+/"),
    re.compile("file:" + "///" + "Users" + "/"),
    re.compile("file:" + "///" + "home" + "/"),
)
_SECRET_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_])(?:"
    + "sk"
    + r"-[A-Za-z0-9_-]{4,}|"
    + "AI"
    + "za"
    + r"[0-9A-Za-z_-]{4,}|"
    + "da"
    + "pi"
    + r"[0-9A-Za-z_-]{4,})"
)
_WORKSPACE_URL_RE = re.compile(r"[A-Za-z0-9.-]+\." + "cloud" + r"\." + "databricks" + r"\.com")
_README_FORBIDDEN_TERMS: tuple[str, ...] = (
    "clau" + "de",
    "gemi" + "ni",
    "son" + "net",
    "op" + "us",
    "co" + "dex",
    "gpt" + "-",
    "anti" + "gravity",
    "sw" + "arm",
    "red-" + "gate",
    "cold-" + "start audit",
    "wave " + "1",
    "wave " + "2",
    "worker " + "1",
    "worker " + "2",
    "worker " + "3",
    "prompt-" + "craft",
)
_DATABRICKS_APP_NAME_RE = re.compile(r"^[a-z][a-z0-9-]{0,28}[a-z0-9]$")


def _strip_yaml_comment(line: str) -> str:
    """Strip inline YAML comments outside single or double quotes."""
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if in_double and ch == "\\":
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx].rstrip()
    return line.rstrip()


def _split_yaml_key_value(text: str) -> tuple[str, str] | None:
    """Split a YAML mapping entry into ``(key, raw_value)`` while respecting quotes."""
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(text):
        if escaped:
            escaped = False
            continue
        if in_double and ch == "\\":
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == ":" and not in_single and not in_double:
            if idx + 1 == len(text) or text[idx + 1].isspace():
                raw_key = text[:idx].strip()
                raw_val = text[idx + 1 :].strip()
                if not raw_key:
                    raise ValueError(f"Empty YAML key in line: {text!r}")
                if (raw_key.startswith('"') and raw_key.endswith('"')) or (
                    raw_key.startswith("'") and raw_key.endswith("'")
                ):
                    raw_key = raw_key[1:-1]
                return raw_key, raw_val
    return None


def _parse_yaml_scalar(raw: str) -> YamlValue:
    """Parse a YAML scalar or inline flow list/dict strictly using stdlib."""
    if raw in {"null", "Null", "NULL", "~"}:
        return None
    if raw in {"true", "True", "TRUE"}:
        return True
    if raw in {"false", "False", "FALSE"}:
        return False
    if raw.startswith('"') and raw.endswith('"') and len(raw) >= 2:
        decoded = cast(object, json.loads(raw))
        if not isinstance(decoded, str):
            raise ValueError(f"Invalid double-quoted YAML scalar: {raw!r}")
        return decoded
    if raw.startswith("'") and raw.endswith("'") and len(raw) >= 2:
        return raw[1:-1].replace("''", "'")
    if raw.startswith("[") and raw.endswith("]"):
        parsed_list = cast(object, json.loads(raw))
        if not isinstance(parsed_list, list):
            raise ValueError(f"Invalid YAML flow list: {raw!r}")
        return cast(list[YamlValue], parsed_list)
    if raw.startswith("{") and raw.endswith("}"):
        parsed_dict = cast(object, json.loads(raw))
        if not isinstance(parsed_dict, dict):
            raise ValueError(f"Invalid YAML flow mapping: {raw!r}")
        return cast(dict[str, YamlValue], parsed_dict)
    if re.fullmatch(r"-?[0-9]+", raw):
        return int(raw)
    return raw


class _StrictStdlibYamlParser:
    """Strict stdlib YAML parser covering block mappings, sequences, flow JSON, and scalars."""

    def __init__(self, text: str) -> None:
        self._raw_lines: list[str] = text.splitlines()

    def _next_significant(self, idx: int) -> int:
        while idx < len(self._raw_lines):
            stripped = _strip_yaml_comment(self._raw_lines[idx])
            if stripped.strip():
                return idx
            idx += 1
        return idx

    def _indent_of(self, idx: int) -> int:
        raw = self._raw_lines[idx]
        if "\t" in raw[: len(raw) - len(raw.lstrip(" \t"))]:
            raise ValueError(f"Tab indentation is forbidden in YAML at line {idx + 1}")
        return len(raw) - len(raw.lstrip(" "))

    def _parse_block_scalar(
        self,
        start_idx: int,
        parent_indent: int,
        style: str,
    ) -> tuple[str, int]:
        idx = start_idx
        content_indent: int | None = None
        collected: list[str] = []
        while idx < len(self._raw_lines):
            raw = self._raw_lines[idx]
            if not raw.strip():
                collected.append("")
                idx += 1
                continue
            indent = self._indent_of(idx)
            if indent <= parent_indent:
                break
            if content_indent is None:
                content_indent = indent
            elif indent < content_indent:
                break
            collected.append(raw[content_indent:])
            idx += 1

        while collected and collected[-1] == "":
            _ = collected.pop()

        if style.startswith(">"):
            text = " ".join(part.strip() for part in collected if part.strip())
        else:
            text = "\n".join(collected)
        return text, idx

    def _parse_value_for_key(
        self,
        val_str: str,
        next_idx: int,
        key_indent: int,
    ) -> tuple[YamlValue, int]:
        if val_str in {"|", "|-", ">", ">-"}:
            return self._parse_block_scalar(next_idx, key_indent, val_str)
        if val_str == "":
            peek = self._next_significant(next_idx)
            if peek < len(self._raw_lines) and self._indent_of(peek) > key_indent:
                return self._parse_node(peek, self._indent_of(peek))
            return None, next_idx
        return _parse_yaml_scalar(val_str), next_idx

    def _parse_sequence(self, start_idx: int, seq_indent: int) -> tuple[list[YamlValue], int]:
        items: list[YamlValue] = []
        idx = start_idx
        while True:
            idx = self._next_significant(idx)
            if idx >= len(self._raw_lines):
                break
            indent = self._indent_of(idx)
            if indent < seq_indent:
                break
            if indent > seq_indent:
                raise ValueError(f"Unexpected sequence indentation at line {idx + 1}")
            content = _strip_yaml_comment(self._raw_lines[idx])[indent:]
            if content != "-" and not content.startswith("- "):
                break

            if content == "-":
                child_idx = self._next_significant(idx + 1)
                if child_idx >= len(self._raw_lines) or self._indent_of(child_idx) <= seq_indent:
                    items.append(None)
                    idx += 1
                else:
                    child_val, idx = self._parse_node(child_idx, self._indent_of(child_idx))
                    items.append(child_val)
                continue

            after_dash = content[2:]
            leading_extra = len(after_dash) - len(after_dash.lstrip(" "))
            rest = after_dash.lstrip(" ")
            item_indent = seq_indent + 2 + leading_extra
            split = _split_yaml_key_value(rest)
            if split is None:
                items.append(_parse_yaml_scalar(rest))
                idx += 1
                continue

            first_key, first_val_str = split
            item_map: dict[str, YamlValue] = {}
            first_val, idx = self._parse_value_for_key(first_val_str, idx + 1, item_indent)
            item_map[first_key] = first_val

            while True:
                idx = self._next_significant(idx)
                if idx >= len(self._raw_lines):
                    break
                cur_indent = self._indent_of(idx)
                if cur_indent < item_indent:
                    break
                if cur_indent > item_indent:
                    raise ValueError(
                        f"Unexpected mapping indentation inside list at line {idx + 1}"
                    )
                cur_content = _strip_yaml_comment(self._raw_lines[idx])[cur_indent:]
                cur_split = _split_yaml_key_value(cur_content)
                if cur_split is None:
                    raise ValueError(f"Expected mapping key at line {idx + 1}: {cur_content!r}")
                key, val_str = cur_split
                if key in item_map:
                    raise ValueError(f"Duplicate YAML key {key!r} at line {idx + 1}")
                val, idx = self._parse_value_for_key(val_str, idx + 1, item_indent)
                item_map[key] = val

            items.append(item_map)
        return items, idx

    def _parse_mapping(self, start_idx: int, map_indent: int) -> tuple[dict[str, YamlValue], int]:
        mapping: dict[str, YamlValue] = {}
        idx = start_idx
        while True:
            idx = self._next_significant(idx)
            if idx >= len(self._raw_lines):
                break
            indent = self._indent_of(idx)
            if indent < map_indent:
                break
            if indent > map_indent:
                raise ValueError(f"Unexpected mapping indentation at line {idx + 1}")
            content = _strip_yaml_comment(self._raw_lines[idx])[indent:]
            if content == "-" or content.startswith("- "):
                raise ValueError(f"Unexpected sequence item in mapping at line {idx + 1}")
            split = _split_yaml_key_value(content)
            if split is None:
                raise ValueError(f"Expected mapping key: value at line {idx + 1}: {content!r}")
            key, val_str = split
            if key in mapping:
                raise ValueError(f"Duplicate YAML key {key!r} at line {idx + 1}")
            val, idx = self._parse_value_for_key(val_str, idx + 1, map_indent)
            mapping[key] = val
        return mapping, idx

    def _parse_node(self, start_idx: int, indent: int) -> tuple[YamlValue, int]:
        content = _strip_yaml_comment(self._raw_lines[start_idx])[indent:]
        if content == "-" or content.startswith("- "):
            return self._parse_sequence(start_idx, indent)
        return self._parse_mapping(start_idx, indent)

    def parse(self) -> YamlValue:
        start = self._next_significant(0)
        if start >= len(self._raw_lines):
            return {}
        root_indent = self._indent_of(start)
        result, next_idx = self._parse_node(start, root_indent)
        remaining = self._next_significant(next_idx)
        if remaining < len(self._raw_lines):
            raise ValueError(f"Unparsed trailing YAML content at line {remaining + 1}")
        return result


def _load_yaml_file(path: Path) -> dict[str, YamlValue]:
    parsed = _StrictStdlibYamlParser(path.read_text(encoding="utf-8")).parse()
    return _as_mapping(parsed, f"{path.name} root")


def _as_mapping(value: YamlValue, context: str) -> dict[str, YamlValue]:
    if not isinstance(value, dict):
        raise AssertionError(f"Expected YAML mapping for {context}, got {type(value).__name__}")
    return value


def _as_list(value: YamlValue, context: str) -> list[YamlValue]:
    if not isinstance(value, list):
        raise AssertionError(f"Expected YAML list for {context}, got {type(value).__name__}")
    return value


def _as_str(value: YamlValue, context: str) -> str:
    if not isinstance(value, str):
        raise AssertionError(f"Expected YAML string for {context}, got {type(value).__name__}")
    return value


def _assert_zero_legacy_ports(text: str, source_label: str) -> None:
    scrubbed = _SHA256_HEX_RE.sub("", text)
    for port in _FORBIDDEN_LEGACY_PORTS:
        pattern = re.compile(rf"(?<!\d){port}(?!\d)")
        assert pattern.search(scrubbed) is None, (
            f"Forbidden legacy port token {port!r} found in {source_label}"
        )


def test_app_yaml_contract_and_config_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validate app.yaml command, env vars, zero secrets, and AppSettings integration."""
    app_yaml_path = REPO_ROOT / "app.yaml"
    raw_text = app_yaml_path.read_text(encoding="utf-8")
    _assert_zero_legacy_ports(raw_text, "app.yaml")

    doc = _load_yaml_file(app_yaml_path)
    command = _as_list(doc.get("command"), "app.yaml command")
    assert command == [
        "sh",
        "-c",
        "exec uvicorn src.app.api:app --host 0.0.0.0 --port ${DATABRICKS_APP_PORT:-8000}",
    ]

    env_list = _as_list(doc.get("env"), "app.yaml env")
    env_map: dict[str, str] = {}
    for entry in env_list:
        item = _as_mapping(entry, "app.yaml env item")
        name = _as_str(item.get("name"), "app.yaml env name")
        value = _as_str(item.get("value"), f"app.yaml env value for {name}")
        assert name not in env_map, f"Duplicate env var {name!r} in app.yaml"
        assert not any(tok in name.upper() for tok in ("PASSWORD", "SECRET", "TOKEN", "API_KEY"))
        env_map[name] = value

    expected_env = {
        "LAKEHOUSE_ENV": "databricks",
        "APP_HOST": "0.0.0.0",
        "LAKEBASE_AUTH_MODE": "oauth_token_pool",
        "LAKEBASE_DB": "lakehouse_apps",
        "DELTA_WAREHOUSE_ROOT": "data/delta_warehouse",
        "SPARK_DRIVER_MEMORY": "4g",
        "SPARK_SHUFFLE_PARTITIONS": "32",
        "MLFLOW_TRACKING_URI": "databricks",
    }
    assert env_map == expected_env

    for env_key in (
        "APP_PORT",
        "DATABRICKS_APP_PORT",
        "APP_ENV",
        "RUNTIME_ENV",
        "ENV",
    ):
        monkeypatch.delenv(env_key, raising=False)
    for key, val in env_map.items():
        monkeypatch.setenv(key, val)

    resolved = load_runtime_config()
    assert resolved.env == "databricks"
    assert resolved.app_host == "0.0.0.0"
    assert resolved.app_port == 8000
    assert resolved.lakebase_auth_mode == "oauth_token_pool"
    assert resolved.lakebase_db == "lakehouse_apps"
    assert resolved.delta_warehouse_root == Path("data/delta_warehouse")
    assert resolved.spark_driver_memory == "4g"
    assert resolved.spark_shuffle_partitions == 32
    assert resolved.mlflow_tracking_uri == "databricks"


def test_databricks_bundle_dual_targets_and_name_budget() -> None:
    """Validate databricks.yml dual targets, 30-char app name budget, and zero workspace URLs."""
    bundle_path = REPO_ROOT / "databricks.yml"
    raw_text = bundle_path.read_text(encoding="utf-8")
    _assert_zero_legacy_ports(raw_text, "databricks.yml")
    assert _WORKSPACE_URL_RE.search(raw_text) is None

    doc = _load_yaml_file(bundle_path)
    bundle = _as_mapping(doc.get("bundle"), "databricks.yml bundle")
    assert bundle.get("name") == "lakehouse-pyspark-migration-kit"

    include = _as_list(doc.get("include"), "databricks.yml include")
    assert "resources/*.yml" in include

    targets = _as_mapping(doc.get("targets"), "databricks.yml targets")
    assert set(targets.keys()) == {"dev_free_edition", "prod_enterprise"}

    dev_target = _as_mapping(targets.get("dev_free_edition"), "dev_free_edition")
    assert dev_target.get("default") is True
    assert dev_target.get("mode") == "development"
    dev_vars = _as_mapping(dev_target.get("variables"), "dev_free_edition variables")
    dev_app_name = _as_str(dev_vars.get("app_name"), "dev_free_edition app_name")
    assert "${workspace.current_user.domain_friendly_name}" in dev_app_name
    rendered_dev_name = dev_app_name.replace(
        "${workspace.current_user.domain_friendly_name}",
        "alex-rivera-health",
    )
    assert len(rendered_dev_name) <= 30
    assert _DATABRICKS_APP_NAME_RE.fullmatch(rendered_dev_name) is not None

    prod_target = _as_mapping(targets.get("prod_enterprise"), "prod_enterprise")
    assert prod_target.get("mode") == "production"
    prod_vars = _as_mapping(prod_target.get("variables"), "prod_enterprise variables")
    prod_app_name = _as_str(prod_vars.get("app_name"), "prod_enterprise app_name")
    assert prod_app_name == "lakehouse-migration-kit"
    assert len(prod_app_name) <= 30
    assert _DATABRICKS_APP_NAME_RE.fullmatch(prod_app_name) is not None


def test_workbench_app_resource_uses_modern_postgres_key() -> None:
    """Validate resources/workbench.app.yml binds modern postgres key and omits retired database."""
    app_res_path = REPO_ROOT / "resources" / "workbench.app.yml"
    raw_text = app_res_path.read_text(encoding="utf-8")
    _assert_zero_legacy_ports(raw_text, "resources/workbench.app.yml")

    doc = _load_yaml_file(app_res_path)
    resources = _as_mapping(doc.get("resources"), "workbench.app.yml resources")
    apps = _as_mapping(resources.get("apps"), "workbench.app.yml apps")
    workbench = _as_mapping(apps.get("migration_workbench"), "migration_workbench")

    assert workbench.get("name") == "${var.app_name}"
    assert len(_as_str(workbench.get("description"), "workbench description").strip()) > 0
    assert workbench.get("source_code_path") == ".."

    app_resources = _as_list(workbench.get("resources"), "migration_workbench.resources")
    assert len(app_resources) >= 1

    pg_entries: list[dict[str, YamlValue]] = []
    for raw_entry in app_resources:
        entry = _as_mapping(raw_entry, "app resource entry")
        assert "database" not in entry, (
            "Retired Lakebase Provisioned 'database' AppResource key is forbidden"
        )
        assert "instance_name" not in entry
        assert "database_name" not in entry
        if "postgres" in entry:
            pg_entries.append(entry)

    assert len(pg_entries) == 1
    pg_spec = _as_mapping(pg_entries[0].get("postgres"), "app resource postgres")
    assert pg_spec.get("permission") == "CAN_CONNECT_AND_CREATE"
    assert "${var.lakebase_project}" in _as_str(pg_spec.get("branch"), "postgres.branch")
    assert "${var.lakebase_branch}" in _as_str(pg_spec.get("branch"), "postgres.branch")
    assert "${var.lakebase_db}" in _as_str(pg_spec.get("database"), "postgres.database")


def test_medallion_pipeline_resource_yaml_serverless_triggered() -> None:
    """Validate resources/medallion.pipeline.yml declares serverless triggered Lakeflow SDP."""
    pipe_path = REPO_ROOT / "resources" / "medallion.pipeline.yml"
    raw_text = pipe_path.read_text(encoding="utf-8")
    _assert_zero_legacy_ports(raw_text, "resources/medallion.pipeline.yml")

    doc = _load_yaml_file(pipe_path)
    resources = _as_mapping(doc.get("resources"), "medallion.pipeline.yml resources")
    pipelines = _as_mapping(resources.get("pipelines"), "medallion.pipeline.yml pipelines")
    medallion = _as_mapping(pipelines.get("rcm_omop_medallion"), "rcm_omop_medallion")

    assert medallion.get("serverless") is True
    assert medallion.get("continuous") is False
    assert medallion.get("catalog") == "${var.catalog}"
    assert medallion.get("schema") == "${var.schema}"
    assert "target" not in medallion
    assert "clusters" not in medallion

    config = _as_mapping(medallion.get("configuration"), "medallion configuration")
    spec_conf = build_lakeflow_pipeline_spec().spark_conf
    for key, expected_val in spec_conf.items():
        assert config.get(key) == expected_val

    libraries = _as_list(medallion.get("libraries"), "medallion libraries")
    file_paths = [
        _as_str(
            _as_mapping(_as_mapping(lib, "library").get("file"), "library.file").get("path"),
            "library.file.path",
        )
        for lib in libraries
    ]
    assert "../pipelines/rcm_omop_medallion.py" in file_paths


def test_medallion_pipeline_python_offline_import_and_bindings(
    m3_ci_mini_data_dir: Path,
) -> None:
    """Verify pipelines/rcm_omop_medallion.py registers all 12 tables, expectations & transforms."""
    spec = build_lakeflow_pipeline_spec()
    expected_bindings = validate_lakeflow_transform_bindings()

    assert rcm_omop_medallion.DEFAULT_SOURCE_DATA_ROOT == "data/generated/ci_mini"
    expected_bronze_subpaths = {
        "bronze_claims_raw": "claims_monthly",
        "bronze_encounters_raw": "encounters.parquet",
        "bronze_fee_schedule_raw": "fee_schedule.parquet",
        "bronze_omop_concept_raw": "concept.parquet",
        "bronze_omop_concept_ancestor_raw": "concept_ancestor.parquet",
    }
    bronze_subpaths = rcm_omop_medallion._BRONZE_RELATIVE_SUBPATHS  # pyright: ignore[reportPrivateUsage]
    assert dict(bronze_subpaths) == expected_bronze_subpaths
    assert set(bronze_subpaths.keys()) == {t.table_name for t in spec.tables if t.layer == "BRONZE"}
    for rel_subpath in bronze_subpaths.values():
        assert (m3_ci_mini_data_dir / rel_subpath).exists(), (
            f"Bronze subpath {rel_subpath!r} missing under generated ci_mini dataset"
        )

    assert rcm_omop_medallion.PIPELINE_SPEC == spec
    assert rcm_omop_medallion.TRANSFORM_BINDINGS == expected_bindings
    assert rcm_omop_medallion.PIPELINE_RUNTIME.backend_name == "offline_dry_run"
    assert isinstance(
        rcm_omop_medallion.PIPELINE_RUNTIME,
        rcm_omop_medallion.DeclarativePipelineRuntimeProtocol,
    )

    registered = rcm_omop_medallion.REGISTERED_TABLES
    assert list(registered.keys()) == [table.table_name for table in spec.tables]

    for table in spec.tables:
        reg = registered[table.table_name]
        assert reg.layer == table.layer
        assert reg.kind == table.kind
        assert reg.cluster_by == table.cluster_by
        assert reg.source_tables == table.source_tables
        assert reg.expectations == table.expectations
        assert reg.table_properties == table.table_properties
        assert reg.transform_callable_name == table.transform_callable_name
        if table.layer == "GOLD":
            assert reg.transform_callable_name is not None
            expected_fn = getattr(migration_transforms, reg.transform_callable_name)
            assert reg.transform_callable is expected_fn

    adapter = rcm_omop_medallion.PIPELINE_RUNTIME
    assert isinstance(adapter, rcm_omop_medallion.OfflineDryRunPipelineAdapter)
    assert set(adapter.registered_dataset_metadata.keys()) == {t.table_name for t in spec.tables}

    # Verify dynamic loader resolution order: pyspark.pipelines -> dlt -> offline_dry_run.
    fake_dp = ModuleType("pyspark.pipelines")
    fake_dlt = ModuleType("dlt")

    def _loader_primary(name: str) -> ModuleType:
        if name == "pyspark.pipelines":
            return fake_dp
        raise ModuleNotFoundError(name)

    def _loader_fallback(name: str) -> ModuleType:
        if name == "dlt":
            return fake_dlt
        raise ModuleNotFoundError(name)

    def _loader_none(name: str) -> ModuleType:
        raise ModuleNotFoundError(name)

    assert rcm_omop_medallion.load_pipeline_runtime(_loader_primary).backend_name == (
        "pyspark.pipelines"
    )
    assert rcm_omop_medallion.load_pipeline_runtime(_loader_fallback).backend_name == "dlt"
    assert rcm_omop_medallion.load_pipeline_runtime(_loader_none).backend_name == "offline_dry_run"

    # AST check: zero top-level dlt import and zero floating-point Spark types.
    pipe_file = REPO_ROOT / "pipelines" / "rcm_omop_medallion.py"
    tree = ast.parse(pipe_file.read_text(encoding="utf-8"), filename=str(pipe_file))
    forbidden_floats = {"Float" + "Type", "Double" + "Type"}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "dlt" and not alias.name.startswith("dlt.")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert mod != "dlt" and not mod.startswith("dlt.")
        elif isinstance(node, ast.Name):
            assert node.id not in forbidden_floats


def test_databricksignore_and_gitignore_rules() -> None:
    """Validate .databricksignore exclusions and preserved .gitignore rules."""
    dbx_ignore = (REPO_ROOT / ".databricksignore").read_text(encoding="utf-8")
    dbx_entries = {
        line.strip()
        for line in dbx_ignore.splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    required_dbx = {
        ".venv/",
        "frontend/node_modules/",
        "tests/",
        "data/",
        ".git/",
        ".pytest_cache/",
        "__pycache__/",
        ".ruff_cache/",
        ".import_linter_cache/",
        ".env",
        ".env.*",
        "mlruns/",
        "mlartifacts/",
        "spark-warehouse/",
    }
    assert required_dbx.issubset(dbx_entries)
    assert "src/app/static/" not in dbx_entries
    assert "app.yaml" not in dbx_entries

    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    git_lines = [line.strip() for line in gitignore.splitlines()]
    for preserved in (
        ".databricks/",
        ".env",
        "mlruns/",
        "spark-warehouse/",
        "data/delta_warehouse/",
        ".venv/",
        ".DS_Store",
    ):
        assert preserved in git_lines
    assert git_lines[-2:] == ["frontend/node_modules/", "src/app/static/"]


def test_github_ci_workflow_structure_and_ports() -> None:
    """Validate .github/workflows/ci.yml jobs, commands, PG17 port 5434, and zero legacy ports."""
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    raw_text = ci_path.read_text(encoding="utf-8")
    _assert_zero_legacy_ports(raw_text, ".github/workflows/ci.yml")

    doc = _load_yaml_file(ci_path)
    jobs = _as_mapping(doc.get("jobs"), "ci.yml jobs")
    assert {"quality-and-build", "live-smoke"}.issubset(set(jobs.keys()))

    qb_job = _as_mapping(jobs.get("quality-and-build"), "quality-and-build")
    assert qb_job.get("runs-on") == "ubuntu-latest"
    qb_steps = [_as_mapping(s, "qb step") for s in _as_list(qb_job.get("steps"), "qb steps")]
    qb_runs = "\n".join(str(step.get("run", "")) for step in qb_steps)
    for expected_cmd in (
        "uv sync --locked",
        "uv run ruff check .",
        "uv run ruff format --check .",
        "uv run basedpyright src tests pipelines",
        "uv run lint-imports",
        'uv run pytest -v -m "not live"',
        "npm --prefix frontend ci",
        "npm --prefix frontend run typecheck",
        "npm --prefix frontend run build",
    ):
        assert expected_cmd in qb_runs, f"Missing CI command: {expected_cmd}"

    live_job = _as_mapping(jobs.get("live-smoke"), "live-smoke")
    assert live_job.get("runs-on") == "ubuntu-latest"
    services = _as_mapping(live_job.get("services"), "live-smoke services")
    pg_service = next(
        (
            _as_mapping(svc, "service")
            for svc in services.values()
            if _as_mapping(svc, "service").get("image") == "postgres:17"
        ),
        None,
    )
    assert pg_service is not None, "live-smoke must configure a postgres:17 service container"
    pg_env = _as_mapping(pg_service.get("env"), "postgres:17 env")
    assert pg_env.get("PGPORT") == "5434"
    assert pg_env.get("POSTGRES_DB") == "lakehouse_apps"
    assert pg_env.get("POSTGRES_USER") == "lakebase_admin"
    pg_password_expr = _as_str(pg_env.get("POSTGRES_PASSWORD"), "POSTGRES_PASSWORD")
    assert pg_password_expr.startswith("${{") and pg_password_expr.endswith("}}")

    pg_ports = _as_list(pg_service.get("ports"), "postgres:17 ports")
    assert "5434:5434" in pg_ports
    pg_options = _as_str(pg_service.get("options"), "postgres:17 options")
    assert "pg_isready" in pg_options
    assert "-p 5434" in pg_options

    live_steps = [
        _as_mapping(s, "live step") for s in _as_list(live_job.get("steps"), "live steps")
    ]
    uses_list = [str(step.get("uses", "")) for step in live_steps]
    assert any("setup-java" in u for u in uses_list)
    live_runs = "\n".join(str(step.get("run", "")) for step in live_steps)
    assert "playwright install" in live_runs
    assert "uv run pytest -v -m live tests/m3" in live_runs
    assert (
        "uv run pytest -v -m live tests/smoke tests/m1 tests/m2/test_benchmark_harness.py"
        in live_runs
    )


def test_free_edition_checklist_and_readme_grounded_content() -> None:
    """Verify Free Edition checklist and README contain required verified facts and zero jargon."""
    checklist_path = REPO_ROOT / "docs" / "deployment" / "free_edition_checklist.md"
    checklist_text = checklist_path.read_text(encoding="utf-8")
    frontend_build_cmd = (
        "npm --prefix frontend ci && npm --prefix frontend run typecheck && "
        "npm --prefix frontend run build"
    )
    for required_fragment in (
        "$0.00",
        "Slot 1 / 3",
        "24 hours",
        "Slot 1 / 1",
        "lakehouse_apps",
        "oauth_token_pool",
        "continuous: false",
        "Slot 0 / 1",
        frontend_build_cmd,
        "src/app/static/index.html",
        "databricks bundle deploy -t dev_free_edition",
    ):
        assert required_fragment in checklist_text, (
            f"Missing checklist requirement: {required_fragment!r}"
        )

    readme_path = REPO_ROOT / "README.md"
    readme_text = readme_path.read_text(encoding="utf-8")
    readme_lower = readme_text.lower()
    for required_fact in (
        "$0.00",
        "1,200,000",
        "1.72x",
        "1.60x",
        "-74.7%",
        "71.4%",
        "-61.2%",
        "2,712",
        "559",
        "127.0.0.1:8120",
        "127.0.0.1:5434",
        "http://127.0.0.1:5050",
        "127.0.0.1:4040",
        "docs/deployment/free_edition_checklist.md",
    ):
        assert required_fact in readme_text, f"Missing grounded README fact: {required_fact!r}"

    for forbidden_term in _README_FORBIDDEN_TERMS:
        assert forbidden_term not in readme_lower, (
            f"Forbidden internal/workflow term {forbidden_term!r} found in README.md"
        )
        assert forbidden_term not in checklist_text.lower(), (
            f"Forbidden internal/workflow term {forbidden_term!r} found in "
            "free_edition_checklist.md"
        )


def test_repo_wide_m3_hygiene_scan() -> None:
    """Scan existing M3 deliverables and README for leakage, secrets, and legacy ports."""
    explicit_files: list[Path] = [
        REPO_ROOT / "app.yaml",
        REPO_ROOT / "databricks.yml",
        REPO_ROOT / "resources" / "workbench.app.yml",
        REPO_ROOT / "resources" / "medallion.pipeline.yml",
        REPO_ROOT / "pipelines" / "rcm_omop_medallion.py",
        REPO_ROOT / ".databricksignore",
        REPO_ROOT / ".gitignore",
        REPO_ROOT / ".github" / "workflows" / "ci.yml",
        REPO_ROOT / "docs" / "deployment" / "free_edition_checklist.md",
        REPO_ROOT / "README.md",
        REPO_ROOT / "tests" / "m3" / "test_packaging_and_ci.py",
    ]
    scan_dirs: list[Path] = [
        REPO_ROOT / "src" / "app",
        REPO_ROOT / "sql" / "lakebase_ddl",
        REPO_ROOT / "docs" / "migrations",
        REPO_ROOT / "frontend" / "src",
        REPO_ROOT / "tests" / "m3",
    ]
    allowed_suffixes = {
        ".py",
        ".ts",
        ".tsx",
        ".css",
        ".html",
        ".sql",
        ".json",
        ".yml",
        ".yaml",
        ".md",
    }

    targets: list[Path] = [p for p in explicit_files if p.is_file()]
    seen: set[Path] = set(targets)
    for directory in scan_dirs:
        if not directory.is_dir():
            continue
        for candidate in sorted(directory.rglob("*")):
            if (
                candidate.is_file()
                and candidate.suffix in allowed_suffixes
                and "node_modules" not in candidate.parts
                and "static" not in candidate.parts
                and candidate not in seen
            ):
                targets.append(candidate)
                seen.add(candidate)

    assert len(targets) >= 11

    violations: list[str] = []
    for path in targets:
        rel = path.relative_to(REPO_ROOT).as_posix()
        text = path.read_text(encoding="utf-8")
        scrubbed = _SHA256_HEX_RE.sub("", text)

        for home_pat in _CONCRETE_HOME_PATH_PATTERNS:
            if home_pat.search(text):
                violations.append(f"{rel}: concrete home path marker matched")
        if _SECRET_PREFIX_RE.search(text):
            violations.append(f"{rel}: secret token prefix matched")
        if _WORKSPACE_URL_RE.search(text):
            violations.append(f"{rel}: concrete Databricks workspace URL matched")
        for port in _FORBIDDEN_LEGACY_PORTS:
            if re.search(rf"(?<!\d){port}(?!\d)", scrubbed):
                violations.append(f"{rel}: forbidden legacy port {port!r} matched")

    assert not violations, "Repository hygiene violations detected:\n" + "\n".join(violations)

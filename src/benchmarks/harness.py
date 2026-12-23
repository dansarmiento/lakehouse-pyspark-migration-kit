"""PySpark/Delta 4-scenario benchmark harness, session lifecycle, and CLI entrypoint."""
# pyright: reportMissingTypeStubs=false, reportUnknownMemberType=false
# pyright: reportUnknownVariableType=false, reportUnknownArgumentType=false

from __future__ import annotations

import argparse
import importlib
import json
import os
import re
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Protocol, cast

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

from src.benchmarks.metrics_collector import (
    ScenarioExecutionOutput,
    parse_event_log_stage_metrics,
)
from src.benchmarks.plan_inspector import (
    ExtractedExecutionPlan,
    assert_sanitized_text_clean,
    extract_execution_plan_from_event_log,
)
from src.config import load_runtime_config
from src.contracts.schemas import (
    BenchmarkRunReceipt,
    BenchmarkScenarioId,
    BenchmarkScenarioSpec,
    BenchmarkVariant,
    DataProfile,
    RuntimeEnvironmentConfig,
)
from src.data_gen.generator import build_scale_spec, generate_dataset

SCENARIO_VARIANTS: dict[BenchmarkScenarioId, tuple[BenchmarkVariant, ...]] = {
    "S1_JOIN_SKEW": ("baseline", "salted", "aqe_skew"),
    "S2_DIMENSION_BROADCAST": ("baseline", "broadcast"),
    "S3_DELTA_LIQUID_MERGE": ("static_partition", "liquid_merge"),
    "S4_WINDOW_ANALYTICS": ("baseline", "optimized_window"),
}

SCENARIO_BASELINES: dict[BenchmarkScenarioId, BenchmarkVariant] = {
    "S1_JOIN_SKEW": "baseline",
    "S2_DIMENSION_BROADCAST": "baseline",
    "S3_DELTA_LIQUID_MERGE": "static_partition",
    "S4_WINDOW_ANALYTICS": "baseline",
}

SCENARIO_MODULES: dict[BenchmarkScenarioId, str] = {
    "S1_JOIN_SKEW": "src.benchmarks.s1_join_skew",
    "S2_DIMENSION_BROADCAST": "src.benchmarks.s2_dimension_broadcast",
    "S3_DELTA_LIQUID_MERGE": "src.benchmarks.s3_delta_liquid_merge",
    "S4_WINDOW_ANALYTICS": "src.benchmarks.s4_window_analytics",
}

_CANDIDATE_JAVA_HOMES: tuple[Path, ...] = (
    Path("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    Path("/usr/lib/jvm/java-17-openjdk-amd64"),
    Path("/usr/lib/jvm/java-17-openjdk-arm64"),
)

_PARTITION_DIR_RE = re.compile(r"^close_month=([0-9]{4})-(0[1-9]|1[0-2])$")


class _ScenarioModuleProtocol(Protocol):
    def build_spark_conf(self, spec: BenchmarkScenarioSpec) -> dict[str, str]: ...

    def execute_scenario(
        self,
        spark: SparkSession,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
        work_dir: Path,
        query_job_description: str,
    ) -> ScenarioExecutionOutput: ...


def detect_openjdk17_home() -> Path | None:
    """Resolve OpenJDK 17 JAVA_HOME from environment or standard system install paths."""
    env_java_home = os.environ.get("JAVA_HOME", "").strip()
    if env_java_home:
        env_path = Path(env_java_home)
        if (env_path / "bin" / "java").exists():
            return env_path

    for candidate in _CANDIDATE_JAVA_HOMES:
        if (candidate / "bin" / "java").exists():
            return candidate

    return None


def ensure_spark_utc_ansi(spark: SparkSession) -> None:
    """Enforce and verify ANSI SQL mode and UTC session timezone on a SparkSession."""
    spark.conf.set("spark.sql.ansi.enabled", "true")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    ansi_enabled = spark.conf.get("spark.sql.ansi.enabled")
    if ansi_enabled != "true":
        raise RuntimeError(f"Expected spark.sql.ansi.enabled='true', got {ansi_enabled!r}")

    session_tz = spark.conf.get("spark.sql.session.timeZone")
    if session_tz != "UTC":
        raise RuntimeError(f"Expected spark.sql.session.timeZone='UTC', got {session_tz!r}")


def create_benchmark_spark_session(
    app_name: str,
    *,
    work_dir: Path,
    runtime_config: RuntimeEnvironmentConfig | None = None,
    master: str = "local[4]",
    extra_conf: Mapping[str, str] | None = None,
) -> tuple[SparkSession, Path]:
    """Create an isolated PySpark + Delta session with uncompressed event logging enabled."""
    resolved_config = load_runtime_config() if runtime_config is None else runtime_config

    java_home = detect_openjdk17_home()
    if java_home is not None:
        os.environ["JAVA_HOME"] = str(java_home)

    event_log_dir = work_dir / "event_logs"
    warehouse_dir = work_dir / "warehouse"
    derby_dir = work_dir / "derby"
    event_log_dir.mkdir(parents=True, exist_ok=True)
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    derby_dir.mkdir(parents=True, exist_ok=True)

    builder = (
        cast(SparkSession.Builder, SparkSession.builder)
        .master(master)
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", str(event_log_dir))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", resolved_config.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(resolved_config.spark_shuffle_partitions))
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={derby_dir}")
    )

    if extra_conf is not None:
        for key, value in extra_conf.items():
            builder = builder.config(key, value)

    # Re-assert mandatory precision, timezone, UI, and event-log invariants after overrides.
    builder = (
        builder.config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.dir", str(event_log_dir))
    )

    spark: SparkSession = configure_spark_with_delta_pip(builder).getOrCreate()
    ensure_spark_utc_ansi(spark)
    return spark, event_log_dir


def discover_claim_month_partitions(data_dir: Path) -> tuple[tuple[str, Path], ...]:
    """Discover sorted ``close_month=YYYY-MM`` directories under ``data_dir/claims_monthly``."""
    claims_root = data_dir / "claims_monthly"
    if not claims_root.is_dir():
        raise FileNotFoundError(f"Claims monthly directory not found: {claims_root}")

    discovered: list[tuple[str, Path]] = []
    for entry in sorted(claims_root.iterdir(), key=lambda path: path.name):
        if not entry.is_dir():
            continue
        match = _PARTITION_DIR_RE.fullmatch(entry.name)
        if match is None:
            continue
        close_month = f"{match.group(1)}-{match.group(2)}"
        discovered.append((close_month, entry))

    if not discovered:
        raise FileNotFoundError(
            f"No valid close_month=YYYY-MM partitions found under {claims_root}"
        )

    discovered.sort(key=lambda item: item[0])
    return tuple(discovered)


def read_claims_parquet(spark: SparkSession, data_dir: Path) -> DataFrame:
    """Read sorted ``claims_monthly/**/*.parquet`` files using ``recursiveFileLookup=true``."""
    claims_root = data_dir / "claims_monthly"
    parquet_files = (
        sorted(path for path in claims_root.rglob("*.parquet") if path.is_file())
        if claims_root.exists()
        else []
    )
    if not parquet_files:
        raise FileNotFoundError(f"No claims Parquet files found under {claims_root}")
    return spark.read.option("recursiveFileLookup", "true").parquet(
        *[str(path) for path in parquet_files]
    )


def _has_complete_benchmark_dataset(profile: DataProfile, data_dir: Path) -> bool:
    required_files = (
        data_dir / "encounters.parquet",
        data_dir / "fee_schedule.parquet",
        data_dir / "concept.parquet",
        data_dir / "concept_ancestor.parquet",
    )
    if not all(path.is_file() for path in required_files):
        return False

    try:
        partitions = discover_claim_month_partitions(data_dir)
    except FileNotFoundError:
        return False

    expected_months = 3 if profile == "ci_mini" else 9
    if len(partitions) < expected_months:
        return False

    for _, part_dir in partitions:
        if not any(path.is_file() for path in part_dir.rglob("*.parquet")):
            return False
    return True


def ensure_benchmark_dataset(
    profile: DataProfile,
    data_dir: Path,
    *,
    seed: int = 202701,
) -> Path:
    """Ensure required synthetic Parquet files exist for ``profile``, generating if missing."""
    if _has_complete_benchmark_dataset(profile, data_dir):
        return data_dir

    if data_dir.is_absolute():
        spec = build_scale_spec(profile=profile, output_dir=Path(data_dir.name), seed=seed)
        _ = generate_dataset(spec, base_dir=data_dir.parent)
    elif ".." in data_dir.parts:
        resolved = data_dir.resolve()
        spec = build_scale_spec(profile=profile, output_dir=Path(resolved.name), seed=seed)
        _ = generate_dataset(spec, base_dir=resolved.parent)
    else:
        spec = build_scale_spec(profile=profile, output_dir=data_dir, seed=seed)
        _ = generate_dataset(spec)

    return data_dir


def _load_scenario_module(scenario_id: BenchmarkScenarioId) -> _ScenarioModuleProtocol:
    module_name = SCENARIO_MODULES[scenario_id]
    module = importlib.import_module(module_name)
    if not callable(getattr(module, "build_spark_conf", None)):
        raise AttributeError(f"Scenario module {module_name!r} missing callable build_spark_conf")
    if not callable(getattr(module, "execute_scenario", None)):
        raise AttributeError(f"Scenario module {module_name!r} missing callable execute_scenario")
    return cast(_ScenarioModuleProtocol, module)


def _compute_speedup(baseline_seconds: float, variant_seconds: float) -> float | None:
    if variant_seconds > 0.0:
        return round(baseline_seconds / variant_seconds, 4)
    if baseline_seconds == 0.0:
        return 1.0
    return None


class SparkBenchmarkRunner:
    """Benchmark runner implementing ``BenchmarkRunnerProtocol`` with lazy scenario dispatch."""

    def __init__(
        self,
        runtime_config: RuntimeEnvironmentConfig | None = None,
        *,
        master: str = "local[4]",
    ) -> None:
        self._runtime_config = load_runtime_config() if runtime_config is None else runtime_config
        self._master = master

    def run_scenario_with_plan(
        self,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
        *,
        work_dir: Path | None = None,
    ) -> tuple[BenchmarkRunReceipt, ExtractedExecutionPlan]:
        """Run one scenario variant in an isolated SparkSession and return receipt + plan."""
        valid_variants = SCENARIO_VARIANTS[spec.scenario_id]
        if spec.variant not in valid_variants:
            raise ValueError(
                f"Invalid variant {spec.variant!r} for scenario {spec.scenario_id!r}; "
                f"expected one of {valid_variants}"
            )

        scenario_module = _load_scenario_module(spec.scenario_id)
        scenario_conf = dict(scenario_module.build_spark_conf(spec))
        merged_conf = {**scenario_conf, **spec.spark_conf_overrides}
        query_job_description = f"m2_{spec.scenario_id.lower()}_{spec.variant}_{spec.data_profile}"

        created_temp_work_dir = work_dir is None
        active_work_dir = (
            Path(tempfile.mkdtemp(prefix=f"m2_{spec.scenario_id.lower()}_{spec.variant}_"))
            if work_dir is None
            else work_dir
        )
        active_work_dir.mkdir(parents=True, exist_ok=True)

        try:
            spark, event_log_dir = create_benchmark_spark_session(
                app_name=f"m2-{spec.scenario_id.lower()}-{spec.variant}",
                work_dir=active_work_dir,
                runtime_config=self._runtime_config,
                master=self._master,
                extra_conf=merged_conf,
            )
            try:
                execution_output = scenario_module.execute_scenario(
                    spark,
                    spec,
                    data_dir,
                    active_work_dir,
                    query_job_description,
                )
            finally:
                spark.stop()

            effective_job_desc = execution_output.query_job_description or query_job_description
            event_metrics = parse_event_log_stage_metrics(
                event_log_dir,
                query_job_description=effective_job_desc,
            )
            if event_metrics.task_count > 0:
                stage_metrics = event_metrics
            elif execution_output.app_status_delta is not None:
                stage_metrics = execution_output.app_status_delta
            else:
                stage_metrics = event_metrics

            extracted_plan = extract_execution_plan_from_event_log(
                event_log_dir,
                query_job_description=effective_job_desc,
                fallback_plan_text=execution_output.fallback_explain_formatted,
                extra_roots=(data_dir, active_work_dir),
            )

            delta_metrics = execution_output.delta_metrics
            receipt = BenchmarkRunReceipt(
                scenario_id=spec.scenario_id,
                variant=spec.variant,
                data_profile=spec.data_profile,
                wall_clock_seconds=execution_output.wall_clock_seconds,
                shuffle_read_bytes=stage_metrics.shuffle_read_bytes,
                shuffle_write_bytes=stage_metrics.shuffle_write_bytes,
                disk_spill_bytes=stage_metrics.disk_spill_bytes,
                output_row_count=execution_output.output_row_count,
                output_checksum_sha256=execution_output.output_checksum_sha256,
                physical_plan_operators=extracted_plan.physical_plan_operators,
                delta_files_scanned=(
                    delta_metrics.delta_files_scanned if delta_metrics is not None else None
                ),
                delta_files_skipped=(
                    delta_metrics.delta_files_skipped if delta_metrics is not None else None
                ),
                delta_commit_version=(
                    delta_metrics.delta_commit_version if delta_metrics is not None else None
                ),
                speedup_vs_baseline=None,
            )
            return receipt, extracted_plan
        finally:
            if created_temp_work_dir:
                shutil.rmtree(active_work_dir, ignore_errors=True)

    def run_scenario(
        self,
        spec: BenchmarkScenarioSpec,
        data_dir: Path,
    ) -> BenchmarkRunReceipt:
        """Execute a benchmark scenario variant and return its verified ``BenchmarkRunReceipt``."""
        receipt, _ = self.run_scenario_with_plan(spec, data_dir)
        return receipt

    def run_all_scenarios(
        self,
        data_profile: DataProfile,
        data_dir: Path,
        *,
        artifacts_dir: Path | None = None,
        scenarios: Sequence[BenchmarkScenarioId] | None = None,
    ) -> tuple[
        list[BenchmarkRunReceipt],
        dict[tuple[BenchmarkScenarioId, BenchmarkVariant], ExtractedExecutionPlan],
    ]:
        """Run all variants per scenario, enforce checksum parity, compute speedups, write logs."""
        target_scenarios: tuple[BenchmarkScenarioId, ...] = (
            tuple(SCENARIO_VARIANTS.keys()) if scenarios is None else tuple(scenarios)
        )
        for scenario_id in target_scenarios:
            if scenario_id not in SCENARIO_VARIANTS:
                raise ValueError(f"Unknown scenario_id: {scenario_id!r}")

        all_receipts: list[BenchmarkRunReceipt] = []
        all_plans: dict[tuple[BenchmarkScenarioId, BenchmarkVariant], ExtractedExecutionPlan] = {}

        for scenario_id in target_scenarios:
            variants = SCENARIO_VARIANTS[scenario_id]
            baseline_variant = SCENARIO_BASELINES[scenario_id]
            scenario_results: list[tuple[BenchmarkVariant, BenchmarkRunReceipt]] = []

            for variant in variants:
                spec = BenchmarkScenarioSpec(
                    scenario_id=scenario_id,
                    variant=variant,
                    data_profile=data_profile,
                )
                receipt, plan = self.run_scenario_with_plan(spec, data_dir)
                scenario_results.append((variant, receipt))
                all_plans[(scenario_id, variant)] = plan

            baseline_receipt = next(
                receipt for variant, receipt in scenario_results if variant == baseline_variant
            )

            for variant, receipt in scenario_results:
                if receipt.output_row_count != baseline_receipt.output_row_count:
                    raise ValueError(
                        f"Row-count parity mismatch in {scenario_id}: variant {variant!r} "
                        f"produced {receipt.output_row_count} rows vs baseline "
                        f"{baseline_variant!r} ({baseline_receipt.output_row_count} rows)"
                    )
                if receipt.output_checksum_sha256 != baseline_receipt.output_checksum_sha256:
                    raise ValueError(
                        f"SHA-256 parity mismatch in {scenario_id}: variant {variant!r} "
                        f"checksum {receipt.output_checksum_sha256} != baseline "
                        f"{baseline_variant!r} checksum {baseline_receipt.output_checksum_sha256}"
                    )

                speedup = _compute_speedup(
                    baseline_receipt.wall_clock_seconds,
                    receipt.wall_clock_seconds,
                )
                all_receipts.append(receipt.model_copy(update={"speedup_vs_baseline": speedup}))

        if artifacts_dir is not None:
            _write_benchmark_artifacts(
                artifacts_dir=artifacts_dir,
                data_profile=data_profile,
                receipts=all_receipts,
                plans=all_plans,
            )

        return all_receipts, all_plans


def _write_benchmark_artifacts(
    *,
    artifacts_dir: Path,
    data_profile: DataProfile,
    receipts: Sequence[BenchmarkRunReceipt],
    plans: Mapping[tuple[BenchmarkScenarioId, BenchmarkVariant], ExtractedExecutionPlan],
) -> None:
    plans_dir = artifacts_dir / "plans"
    plans_dir.mkdir(parents=True, exist_ok=True)

    for (scenario_id, variant), plan in plans.items():
        plan_content = plan.sanitized_plan_text
        if plan_content and not plan_content.endswith("\n"):
            plan_content = f"{plan_content}\n"
        assert_sanitized_text_clean(plan_content)
        plan_file = plans_dir / f"{scenario_id.lower()}_{variant}.explain.txt"
        _ = plan_file.write_text(plan_content, encoding="utf-8")

    serialized_receipts = (
        json.dumps([receipt.model_dump(mode="json") for receipt in receipts], indent=2) + "\n"
    )
    assert_sanitized_text_clean(serialized_receipts)
    receipts_file = artifacts_dir / f"{data_profile}_receipts.json"
    _ = receipts_file.write_text(serialized_receipts, encoding="utf-8")


def _format_summary_table(receipts: Sequence[BenchmarkRunReceipt]) -> str:
    headers = (
        "Scenario",
        "Variant",
        "Wall(s)",
        "Speedup",
        "ShuffleRead",
        "ShuffleWrite",
        "DiskSpill",
        "Rows",
        "SHA256[:12]",
        "DeltaScan/Skip",
    )
    rows: list[tuple[str, ...]] = []
    for receipt in receipts:
        speedup_str = (
            f"{receipt.speedup_vs_baseline:.4f}x"
            if receipt.speedup_vs_baseline is not None
            else "-"
        )
        delta_str = (
            f"{receipt.delta_files_scanned}/{receipt.delta_files_skipped}"
            if receipt.delta_files_scanned is not None or receipt.delta_files_skipped is not None
            else "-"
        )
        rows.append(
            (
                receipt.scenario_id,
                receipt.variant,
                f"{receipt.wall_clock_seconds:.3f}",
                speedup_str,
                str(receipt.shuffle_read_bytes),
                str(receipt.shuffle_write_bytes),
                str(receipt.disk_spill_bytes),
                str(receipt.output_row_count),
                receipt.output_checksum_sha256[:12],
                delta_str,
            )
        )

    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) if rows else len(headers[col])
        for col in range(len(headers))
    ]
    header_line = " | ".join(headers[i].ljust(widths[i]) for i in range(len(headers)))
    sep_line = "-+-".join("-" * widths[i] for i in range(len(headers)))
    body_lines = [" | ".join(row[i].ljust(widths[i]) for i in range(len(headers))) for row in rows]
    return "\n".join([header_line, sep_line, *body_lines])


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.benchmarks.harness",
        description="Run the 4-scenario PySpark + Delta Lake performance benchmark suite.",
    )
    _ = parser.add_argument(
        "--profile",
        choices=("ci_mini", "benchmark_1m"),
        default="ci_mini",
        help="Synthetic dataset profile (default: ci_mini).",
    )
    _ = parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Input synthetic dataset directory (generated if missing).",
    )
    _ = parser.add_argument(
        "--artifacts-dir",
        type=Path,
        default=None,
        help="Optional directory to write sanitized EXPLAIN plans and receipts JSON.",
    )
    _ = parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=tuple(SCENARIO_VARIANTS.keys()),
        default=None,
        help="Optional subset of scenario IDs to execute.",
    )
    _ = parser.add_argument(
        "--master",
        default="local[4]",
        help="Spark master URL (default: local[4]).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for executing the M2 benchmark lab."""
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    profile = cast(DataProfile, args.profile)
    data_dir = (
        cast(Path, args.data_dir) if args.data_dir is not None else Path("data/synthetic") / profile
    )
    artifacts_dir = cast(Path | None, args.artifacts_dir)
    scenarios = cast(list[BenchmarkScenarioId] | None, args.scenarios)
    master = str(args.master)

    _ = ensure_benchmark_dataset(profile, data_dir)
    runner = SparkBenchmarkRunner(master=master)
    receipts, _ = runner.run_all_scenarios(
        profile,
        data_dir,
        artifacts_dir=artifacts_dir,
        scenarios=scenarios,
    )
    print(_format_summary_table(receipts))
    return 0


__all__ = [
    "SCENARIO_BASELINES",
    "SCENARIO_MODULES",
    "SCENARIO_VARIANTS",
    "SparkBenchmarkRunner",
    "create_benchmark_spark_session",
    "detect_openjdk17_home",
    "discover_claim_month_partitions",
    "ensure_benchmark_dataset",
    "ensure_spark_utc_ansi",
    "main",
    "read_claims_parquet",
]


if __name__ == "__main__":
    raise SystemExit(main())

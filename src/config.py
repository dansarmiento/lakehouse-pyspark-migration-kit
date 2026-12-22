"""Environment-driven runtime settings and in-memory Lakebase credential loading."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from src.contracts.schemas import RuntimeEnvironmentConfig

_DEFAULT_LOCAL_APP_HOST = "127.0.0.1"
_DEFAULT_LOCAL_APP_PORT = 8120
_DEFAULT_DATABRICKS_APP_HOST = "0.0.0.0"
_DEFAULT_DATABRICKS_APP_PORT = 8000
_DEFAULT_LAKEBASE_USER = "lakebase_admin"


class LakebaseCredentials(BaseModel):
    """In-memory Lakebase database credentials with masked secret representation."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    user: str = _DEFAULT_LAKEBASE_USER
    password: SecretStr | None = None


class AppSettings(BaseSettings):
    """Environment-backed application configuration for local and Databricks targets."""

    model_config = SettingsConfigDict(
        extra="ignore",
        case_sensitive=False,
        populate_by_name=True,
    )

    env: Literal["local", "databricks"] = Field(
        default="local",
        validation_alias=AliasChoices("LAKEHOUSE_ENV", "APP_ENV", "RUNTIME_ENV", "ENV", "env"),
    )
    app_host: str | None = Field(
        default=None,
        validation_alias=AliasChoices("APP_HOST", "app_host"),
    )
    app_port: int | None = Field(
        default=None,
        validation_alias=AliasChoices("APP_PORT", "app_port"),
    )
    databricks_app_port: int | None = Field(
        default=None,
        validation_alias=AliasChoices("DATABRICKS_APP_PORT", "databricks_app_port"),
    )
    lakebase_host: str = Field(
        default="127.0.0.1",
        validation_alias=AliasChoices("LAKEBASE_HOST", "lakebase_host"),
    )
    lakebase_port: int = Field(
        default=5434,
        validation_alias=AliasChoices("LAKEBASE_PORT", "lakebase_port"),
    )
    lakebase_db: str = Field(
        default="lakehouse_apps",
        validation_alias=AliasChoices("LAKEBASE_DB", "lakebase_db"),
    )
    lakebase_auth_mode: Literal["password_local", "oauth_token_pool"] | None = Field(
        default=None,
        validation_alias=AliasChoices("LAKEBASE_AUTH_MODE", "lakebase_auth_mode"),
    )
    delta_warehouse_root: Path = Field(
        default=Path("data/delta_warehouse"),
        validation_alias=AliasChoices("DELTA_WAREHOUSE_ROOT", "delta_warehouse_root"),
    )
    spark_driver_memory: str = Field(
        default="8g",
        validation_alias=AliasChoices("SPARK_DRIVER_MEMORY", "spark_driver_memory"),
    )
    spark_shuffle_partitions: int = Field(
        default=32,
        validation_alias=AliasChoices("SPARK_SHUFFLE_PARTITIONS", "spark_shuffle_partitions"),
    )
    mlflow_tracking_uri: str = Field(
        default="http://127.0.0.1:5050",
        validation_alias=AliasChoices("MLFLOW_TRACKING_URI", "mlflow_tracking_uri"),
    )

    def to_runtime_config(self) -> RuntimeEnvironmentConfig:
        """Resolve settings into an immutable RuntimeEnvironmentConfig contract."""
        resolved_auth_mode: Literal["password_local", "oauth_token_pool"]
        if self.env == "databricks":
            resolved_host = self.app_host or _DEFAULT_DATABRICKS_APP_HOST
            if self.databricks_app_port is not None:
                resolved_port = self.databricks_app_port
            elif self.app_port is not None:
                resolved_port = self.app_port
            else:
                resolved_port = _DEFAULT_DATABRICKS_APP_PORT
            resolved_auth_mode = self.lakebase_auth_mode or "oauth_token_pool"
        else:
            resolved_host = self.app_host or _DEFAULT_LOCAL_APP_HOST
            resolved_port = self.app_port if self.app_port is not None else _DEFAULT_LOCAL_APP_PORT
            resolved_auth_mode = self.lakebase_auth_mode or "password_local"

        return RuntimeEnvironmentConfig(
            env=self.env,
            app_host=resolved_host,
            app_port=resolved_port,
            lakebase_host=self.lakebase_host,
            lakebase_port=self.lakebase_port,
            lakebase_db=self.lakebase_db,
            lakebase_auth_mode=resolved_auth_mode,
            delta_warehouse_root=self.delta_warehouse_root,
            spark_driver_memory=self.spark_driver_memory,
            spark_shuffle_partitions=self.spark_shuffle_partitions,
            mlflow_tracking_uri=self.mlflow_tracking_uri,
        )


def load_runtime_config() -> RuntimeEnvironmentConfig:
    """Load RuntimeEnvironmentConfig from the current process environment."""
    return AppSettings().to_runtime_config()


def load_lakebase_credentials() -> LakebaseCredentials:
    """Read Lakebase credentials from environment variables strictly in memory."""
    raw_user = os.environ.get("LAKEBASE_POSTGRES_USER", "").strip()
    user = raw_user if raw_user else _DEFAULT_LAKEBASE_USER
    raw_password = os.environ.get("LAKEBASE_POSTGRES_PASSWORD")
    password = SecretStr(raw_password) if raw_password else None
    return LakebaseCredentials(user=user, password=password)


__all__ = [
    "AppSettings",
    "LakebaseCredentials",
    "load_lakebase_credentials",
    "load_runtime_config",
]

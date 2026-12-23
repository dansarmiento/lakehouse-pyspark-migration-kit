"""Uvicorn server entrypoint bound strictly to registered 00A or Databricks App ports."""

from __future__ import annotations

import uvicorn

from src.config import load_runtime_config


def main() -> None:
    """Start the FastAPI Lakehouse Migration Workbench using resolved runtime config."""
    cfg = load_runtime_config()
    uvicorn.run(
        "src.app.api:app",
        host=cfg.app_host,
        port=cfg.app_port,
        reload=False,
    )


if __name__ == "__main__":
    main()

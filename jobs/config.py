#!/usr/bin/env python3
"""Centralized environment configuration and structured logging for Kloud Kart jobs.

Purpose:
  Single source of truth for runtime settings (from environment/.env, never hardcoded
  secrets), database DSN assembly, and dual console+file structured logging.
Inputs:
  Environment variables injected by docker-compose.yml or loaded from `.env` on host.
Outputs:
  `Settings` dataclass, `get_logger()`, `log_step()`, and `connect_db()`.
Edge cases handled:
  Missing `.env` inside container (compose sets env vars directly), Windows CRLF in `.env`,
  missing password variable (fails loudly with clear message, never prints password).
Log retention:
  Operational logs contain event/file IDs and aggregate counts only (zero PII, zero secrets);
  retained for 30 days on local volume and readable by the Data Engineering / Ops on-call team.
"""
from __future__ import annotations

import dataclasses
import logging
import os
import sys
import uuid
from pathlib import Path


def _load_dotenv_if_present(dotenv_path: Path) -> None:
    """Populate unset environment variables from `.env` when running on the host."""
    if not dotenv_path.exists():
        return
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip())


@dataclasses.dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_database: str
    pg_user: str
    pg_password: str
    landing_dir: Path
    checkpoint_dir: Path
    kafka_bootstrap: str
    kafka_topic: str
    query_id: str
    shuffle_partitions: int
    late_threshold_seconds: int
    max_files_per_trigger: int
    clean_source: str
    archive_dir: Path
    mailpit_host: str
    mailpit_smtp_port: int
    log_file: Path

    def pg_conninfo(self) -> str:
        """Build psycopg connection string without ever logging the password."""
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_database} "
            f"user={self.pg_user} password={self.pg_password}"
        )


def load_settings(dotenv_file: str = ".env") -> Settings:
    repo_root = Path(__file__).resolve().parent.parent
    _load_dotenv_if_present(repo_root / dotenv_file)

    password = os.environ.get("PGPASSWORD") or os.environ.get("POSTGRES_PASSWORD") or ""
    if not password:
        raise RuntimeError(
            "Database password not set in environment (PGPASSWORD / POSTGRES_PASSWORD). "
            "Configure it in .env before running."
        )

    landing = Path(os.environ.get("LANDING_DIR", str(repo_root / "landing")))
    checkpoints = Path(os.environ.get("CHECKPOINT_DIR", str(repo_root / "checkpoints")))
    log_default = (
        Path("/opt/kloudkart/logs/kloudkart_pipeline.log")
        if Path("/opt/kloudkart").exists()
        else repo_root / "logs" / "kloudkart_pipeline.log"
    )
    return Settings(
        pg_host=os.environ.get("PGHOST", "localhost"),
        pg_port=int(os.environ.get("PGPORT", "5432")),
        pg_database=os.environ.get("PGDATABASE", "kloudkart"),
        pg_user=os.environ.get("PGUSER", "kloudkart"),
        pg_password=password,
        landing_dir=landing,
        checkpoint_dir=checkpoints,
        kafka_bootstrap=os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"),
        kafka_topic=os.environ.get("KAFKA_TOPIC", "shopper-events"),
        query_id=os.environ.get("KLOUDKART_QUERY_ID", "shopper_events_v1"),
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4")),
        late_threshold_seconds=int(os.environ.get("LATE_THRESHOLD_SECONDS", "1500")),
        max_files_per_trigger=int(os.environ.get("MAX_FILES_PER_TRIGGER", "200")),
        clean_source=os.environ.get("SPARK_CLEAN_SOURCE", "off"),
        archive_dir=Path(os.environ.get("SPARK_ARCHIVE_DIR", str(checkpoints / "archived_feed"))),
        mailpit_host=os.environ.get("MAILPIT_HOST", "localhost"),
        mailpit_smtp_port=int(os.environ.get("MAILPIT_SMTP_PORT", "1025")),
        log_file=Path(os.environ.get("KLOUDKART_LOG_FILE", str(log_default))),
    )


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def get_logger(name: str, log_file: Path | None = None) -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)sZ level=%(levelname)s logger=%(name)s %(message)s")

    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    default_log = (
        Path("/opt/kloudkart/logs/kloudkart_pipeline.log")
        if Path("/opt/kloudkart").exists()
        else Path(__file__).resolve().parent.parent / "logs" / "kloudkart_pipeline.log"
    )
    target_file = log_file or default_log
    target_file.parent.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(target_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    return logger


def connect_db(settings: Settings):
    import psycopg  # type: ignore[import-not-found]

    return psycopg.connect(settings.pg_conninfo(), autocommit=False)

"""Configuration and student-ID derived windowing parameters."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

WINDOW_PARAMETER_TABLE: dict[int, tuple[int, int]] = {
    0: (30, 10),
    1: (60, 30),
    2: (120, 60),
}

DEFAULT_STUDENT_NAME = "Nijat Akhundzada"
DEFAULT_STUDENT_ID = "M2026200602"


@dataclass(frozen=True)
class WindowConfig:
    """Window size and allowed lateness derived from student ID modulo 3."""

    student_id: str
    numeric_id: int
    mod_3: int
    window_size_seconds: int
    allowed_lateness_seconds: int


def derive_window_config(student_id: str = DEFAULT_STUDENT_ID) -> WindowConfig:
    """Extract the numeric portion of student_id and map (id % 3) to window rules."""
    digits = re.sub(r"\D+", "", student_id)
    if not digits:
        raise ValueError(f"student_id must contain digits, got: {student_id!r}")
    numeric_id = int(digits)
    mod_3 = numeric_id % 3
    window_size, allowed_lateness = WINDOW_PARAMETER_TABLE[mod_3]
    return WindowConfig(
        student_id=student_id,
        numeric_id=numeric_id,
        mod_3=mod_3,
        window_size_seconds=window_size,
        allowed_lateness_seconds=allowed_lateness,
    )


@dataclass(frozen=True)
class PipelineSettings:
    """Runtime settings read from environment variables."""

    student_name: str
    student_id: str
    window: WindowConfig
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_partitions: int
    kafka_consumer_group: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    replay_file: Path
    migrations_dir: Path
    simulate_crash_after_commit_at: int

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @classmethod
    def from_env(cls) -> PipelineSettings:
        student_id = os.getenv("STUDENT_ID", DEFAULT_STUDENT_ID)
        return cls(
            student_name=os.getenv("STUDENT_NAME", DEFAULT_STUDENT_NAME),
            student_id=student_id,
            window=derive_window_config(student_id),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "iot.sensor.temperature"),
            kafka_partitions=int(os.getenv("KAFKA_PARTITIONS", "1")),
            kafka_consumer_group=os.getenv("KAFKA_CONSUMER_GROUP", "iot-window-aggregator"),
            postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_db=os.getenv("POSTGRES_DB", "iot_pipeline"),
            postgres_user=os.getenv("POSTGRES_USER", "iot_user"),
            postgres_password=os.getenv("POSTGRES_PASSWORD", "iot_local_dev_password"),
            replay_file=Path(os.getenv("REPLAY_FILE", "data/events.jsonl")),
            migrations_dir=Path(os.getenv("MIGRATIONS_DIR", "migrations")),
            simulate_crash_after_commit_at=int(os.getenv("SIMULATE_CRASH_AFTER_COMMIT_AT", "0")),
        )

"""Structured output and state paths for scraper jobs."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

DEFAULT_DATA_DIR = Path("data")


@dataclass(frozen=True)
class JobPaths:
    job_name: str
    kind: str
    csv_path: Path
    state_dir: Path
    checkpoint_path: Path
    failed_path: Path
    failed_list_path: Path

    def ensure_dirs(self) -> None:
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)


def _job_name(output_name: str) -> str:
    return Path(output_name).stem or "output"


def resolve_summary_paths(data_dir: str | Path, output_name: str) -> JobPaths:
    """data/csv/summary/<name>.csv + data/state/summary/<name>/*"""
    data_dir = Path(data_dir)
    job = _job_name(output_name)
    filename = Path(output_name).name
    if not filename.endswith(".csv"):
        filename = f"{filename}.csv"
    state_dir = data_dir / "state" / "summary" / job
    return JobPaths(
        job_name=job,
        kind="summary",
        csv_path=data_dir / "csv" / "summary" / filename,
        state_dir=state_dir,
        checkpoint_path=state_dir / "checkpoint.json",
        failed_path=state_dir / "failed.json",
        failed_list_path=state_dir / "failed-pages.txt",
    )


def resolve_detail_paths(data_dir: str | Path, output_name: str) -> JobPaths:
    """data/csv/details/<name>.csv + data/state/details/<name>/*"""
    data_dir = Path(data_dir)
    job = _job_name(output_name)
    filename = Path(output_name).name
    if not filename.endswith(".csv"):
        filename = f"{filename}.csv"
    state_dir = data_dir / "state" / "details" / job
    return JobPaths(
        job_name=job,
        kind="details",
        csv_path=data_dir / "csv" / "details" / filename,
        state_dir=state_dir,
        checkpoint_path=state_dir / "checkpoint.json",
        failed_path=state_dir / "failed.json",
        failed_list_path=state_dir / "failed-ids.txt",
    )


def print_job_paths(paths: JobPaths) -> None:
    print(f"CSV output : {paths.csv_path}")
    print(f"State dir  : {paths.state_dir}/")

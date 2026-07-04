"""Paginated NGO directory scraper with CSV checkpointing."""

from __future__ import annotations

import csv
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

from .client import NgoDarpanClient
from .state import load_checkpoint, load_failures, save_checkpoint, save_failures
from .tor import TorConfig

NGO_FIELDS = [
    "ngoId",
    "darpanId",
    "ngoName",
    "ngoType",
    "registrationNo",
    "districtName",
    "stateName",
    "address",
    "pinCode",
    "subDstName",
    "lastUpdateOn",
    "sectors",
    "migrated",
]


def _clean_row(ngo: dict) -> dict:
    row = {field: ngo.get(field, "") for field in NGO_FIELDS}
    if isinstance(row["ngoName"], str):
        row["ngoName"] = row["ngoName"].strip()
    return row


def _load_page_checkpoint(checkpoint_path: Path, start_page: int) -> tuple[int, int]:
    data = load_checkpoint(checkpoint_path, kind="summary")
    return data.get("next_page", start_page), data.get("total_written", 0)


def _save_page_checkpoint(
    checkpoint_path: Path,
    job: str,
    next_page: int,
    total_written: int,
) -> None:
    save_checkpoint(
        checkpoint_path,
        job=job,
        kind="summary",
        progress={"next_page": next_page, "total_written": total_written},
    )


def _load_failed_log(failed_path: Path) -> list[dict]:
    return load_failures(failed_path)


def _log_failed_page(
    failed_path: Path,
    job: str,
    page: int,
    error: str,
    lock: threading.Lock,
) -> None:
    entry = {
        "page": page,
        "error": error,
        "at": datetime.now(timezone.utc).isoformat(),
    }
    with lock:
        failures = _load_failed_log(failed_path)
        failures.append(entry)
        save_failures(failed_path, job=job, kind="summary", failures=failures)
    print(f"page {page} failed (logged): {error}")


def _fetch_page(
    page: int,
    page_size: int,
    delay_seconds: float,
    tor: TorConfig | None = None,
) -> tuple[int, list[dict], bool]:
    """Fetch one page. Returns (page, ngos, is_last_page)."""
    if delay_seconds > 0:
        time.sleep(delay_seconds)
    client = NgoDarpanClient(tor=tor or TorConfig())
    client.init_session()
    data = client.fetch_page(page, size=page_size)
    ngos = data.get("ngos") or []
    return page, ngos, len(ngos) < page_size


def scrape(
    output_csv: str | Path,
    *,
    start_page: int = 0,
    max_pages: int | None = None,
    page_size: int = 100,
    delay_seconds: float = 1.0,
    workers: int = 1,
    checkpoint_path: str | Path | None = None,
    failed_path: str | Path | None = None,
    job_name: str | None = None,
    tor: TorConfig | None = None,
) -> None:
    tor = tor or TorConfig()
    output_csv = Path(output_csv)
    job = job_name or output_csv.stem
    checkpoint_path = Path(checkpoint_path or output_csv.with_suffix(".checkpoint.json"))
    failed_path = Path(failed_path or output_csv.with_suffix(".failed.json"))
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    failed_path.parent.mkdir(parents=True, exist_ok=True)
    output_csv.parent.mkdir(parents=True, exist_ok=True)

    page, total_written = _load_page_checkpoint(checkpoint_path, start_page)
    end_page = page + max_pages if max_pages is not None else None

    write_header = not output_csv.exists() or output_csv.stat().st_size == 0
    write_lock = threading.Lock()
    assign_lock = threading.Lock()
    state = {"next_assign": page, "total_written": total_written, "finished": False}

    def assign_page() -> int | None:
        with assign_lock:
            if state["finished"]:
                return None
            current = state["next_assign"]
            if end_page is not None and current >= end_page:
                return None
            state["next_assign"] += 1
            return current

    def on_page_done(fetched_page: int, ngos: list[dict], is_last: bool, writer: csv.DictWriter, handle) -> None:
        nonlocal total_written
        with write_lock:
            for ngo in ngos:
                writer.writerow(_clean_row(ngo))
            state["total_written"] += len(ngos)
            total_written = state["total_written"]
            handle.flush()
            _save_page_checkpoint(checkpoint_path, job, state["next_assign"], total_written)
            print(f"page {fetched_page}: wrote {len(ngos)} rows (total {total_written})")
            if is_last or not ngos:
                state["finished"] = True

    with output_csv.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=NGO_FIELDS)
        if write_header:
            writer.writeheader()

        if workers <= 1:
            while not state["finished"]:
                current = assign_page()
                if current is None:
                    break
                try:
                    fetched_page, ngos, is_last = _fetch_page(current, page_size, delay_seconds, tor)
                except Exception as exc:
                    _log_failed_page(failed_path, job, current, str(exc), write_lock)
                    continue
                on_page_done(fetched_page, ngos, is_last, writer, handle)
                if is_last or not ngos:
                    break
            return

        # Per-worker delay is lower when parallel; full delay per page would negate workers.
        worker_delay = min(delay_seconds, 0.3) if workers > 1 else delay_seconds

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures: dict[Future, int] = {}

            def submit_next() -> None:
                if state["finished"]:
                    return
                next_page = assign_page()
                if next_page is None:
                    return
                futures[pool.submit(_fetch_page, next_page, page_size, worker_delay, tor)] = next_page

            for _ in range(workers):
                submit_next()

            while futures:
                for future in as_completed(futures):
                    fetched_page = futures.pop(future)
                    try:
                        _, ngos, is_last = future.result()
                    except Exception as exc:
                        _log_failed_page(failed_path, job, fetched_page, str(exc), write_lock)
                        submit_next()
                        continue

                    on_page_done(fetched_page, ngos, is_last, writer, handle)
                    if not state["finished"]:
                        submit_next()
                    break


def _load_failed_page_list(pages_file: Path) -> list[int]:
    if not pages_file.exists():
        raise FileNotFoundError(f"Failed pages list not found: {pages_file}")
    pages = []
    for line in pages_file.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            pages.append(int(line))
    return pages


def retry_failed(
    output_csv: str | Path,
    *,
    pages_file: str | Path | None = None,
    page_size: int = 100,
    delay_seconds: float = 1.0,
    failed_path: str | Path | None = None,
    job_name: str | None = None,
    tor: TorConfig | None = None,
) -> None:
    """Re-fetch specific pages from failed-pages.txt and append to CSV."""
    tor = tor or TorConfig()
    output_csv = Path(output_csv)
    job = job_name or output_csv.stem
    pages_file = Path(pages_file or output_csv.with_suffix(".failed-pages.txt"))
    failed_path = Path(failed_path or output_csv.with_suffix(".failed.json"))

    pages = _load_failed_page_list(pages_file)
    if not pages:
        print("No failed pages to retry.")
        return

    write_header = not output_csv.exists() or output_csv.stat().st_size == 0
    still_failed: list[int] = []
    total_retried = 0

    with output_csv.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=NGO_FIELDS)
        if write_header:
            writer.writeheader()

        for i, page in enumerate(pages, start=1):
            print(f"[{i}/{len(pages)}] retrying page {page}...")
            try:
                _, ngos, _ = _fetch_page(page, page_size, delay_seconds, tor)
                for ngo in ngos:
                    writer.writerow(_clean_row(ngo))
                handle.flush()
                total_retried += len(ngos)
                print(f"page {page}: recovered {len(ngos)} rows")
            except Exception as exc:
                still_failed.append(page)
                _log_failed_page(failed_path, job, page, str(exc), threading.Lock())
            time.sleep(delay_seconds)

    pages_file.write_text("\n".join(map(str, still_failed)) + ("\n" if still_failed else ""))
    print(f"Done. Recovered {total_retried} rows from {len(pages) - len(still_failed)}/{len(pages)} pages.")
    if still_failed:
        print(f"{len(still_failed)} pages still failed — see {pages_file}")
    else:
        print(f"All pages recovered. Cleared {pages_file}")

"""Fetch per-NGO contact details from ngo-view API."""

from __future__ import annotations

import csv
import itertools
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

from .client import NgoDarpanClient, is_rate_limited, parse_ngo_detail, rate_limit_wait_seconds
from .state import load_checkpoint, load_failures, save_checkpoint, save_failures
from .tor import TorConfig, TorPool, rotate_tor_circuit, should_rotate_ip

_worker_serial = itertools.count()
_worker_tor = threading.local()

DETAIL_FIELDS = [
    "darpanId",
    "ngoName",
    "email",
    "mobile",
    "ngoUrl",
    "registrationDate",
    "registrationNo",
    "ngoType",
    "regAuthrty",
    "actName",
    "stateName",
    "districtName",
    "subDstName",
    "address",
    "pincode",
    "status",
    "submitDate",
    "members",
    "workAreas",
]


def _load_row_checkpoint(path: Path) -> tuple[int, int]:
    data = load_checkpoint(path, kind="details")
    return data.get("next_row", 0), data.get("total_written", 0)


def _save_row_checkpoint(
    path: Path,
    job: str,
    next_row: int,
    succeeded: int,
    failed: int,
    *,
    source_csv: str | None = None,
    total_source_rows: int | None = None,
) -> None:
    meta: dict[str, object] = {}
    if source_csv:
        meta["source_csv"] = source_csv
    if total_source_rows is not None:
        meta["total_source_rows"] = total_source_rows
    save_checkpoint(
        path,
        job=job,
        kind="details",
        progress={
            "next_row": next_row,
            "succeeded": succeeded,
            "failed": failed,
            "total_written": succeeded,
        },
        meta=meta or None,
    )


def _load_completed_ids(output_csv: Path) -> set[str]:
    if not output_csv.exists() or output_csv.stat().st_size == 0:
        return set()
    with output_csv.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        return {(row.get("darpanId") or "").strip() for row in reader if (row.get("darpanId") or "").strip()}


def _load_failed_log(failed_path: Path) -> list[dict]:
    return load_failures(failed_path)


def _load_failed_id_list(failed_ids_path: Path) -> list[str]:
    if not failed_ids_path.exists():
        return []
    seen: set[str] = set()
    ids: list[str] = []
    for line in failed_ids_path.read_text().splitlines():
        darpan_id = line.strip()
        if darpan_id and darpan_id not in seen:
            seen.add(darpan_id)
            ids.append(darpan_id)
    return ids


def _save_failed_id_list(failed_ids_path: Path, ids: list[str]) -> None:
    failed_ids_path.write_text("\n".join(ids) + ("\n" if ids else ""))


def _log_failed_unlocked(
    failed_path: Path,
    failed_ids_path: Path,
    job: str,
    darpan_id: str,
    error: str,
) -> None:
    entry = {
        "darpanId": darpan_id,
        "error": error,
        "at": datetime.now(timezone.utc).isoformat(),
    }
    failures = _load_failed_log(failed_path)
    failures.append(entry)
    save_failures(failed_path, job=job, kind="details", failures=failures)

    pending = _load_failed_id_list(failed_ids_path)
    if darpan_id not in pending:
        pending.append(darpan_id)
        _save_failed_id_list(failed_ids_path, pending)


def _log_failed(
    failed_path: Path,
    failed_ids_path: Path,
    job: str,
    darpan_id: str,
    error: str,
    lock: threading.Lock,
) -> None:
    with lock:
        _log_failed_unlocked(failed_path, failed_ids_path, job, darpan_id, error)
    print(f"{darpan_id} failed (logged): {error}")


def _count_source_rows(source_csv: Path) -> int:
    with source_csv.open(newline="", encoding="utf-8") as handle:
        return sum(
            1
            for row in csv.DictReader(handle)
            if (row.get("darpanId") or "").strip()
        )


def _remove_failed_id_unlocked(failed_ids_path: Path, darpan_id: str) -> None:
    pending = [item for item in _load_failed_id_list(failed_ids_path) if item != darpan_id]
    _save_failed_id_list(failed_ids_path, pending)


def _remove_failed_id(failed_ids_path: Path, darpan_id: str, lock: threading.Lock) -> None:
    with lock:
        _remove_failed_id_unlocked(failed_ids_path, darpan_id)


def _read_pending_rows(
    source_csv: Path,
    *,
    completed_ids: set[str],
    failed_ids_path: Path,
    retry_failed_first: bool,
) -> list[tuple[int | None, str]]:
    """Build work queue: optional failed retries, then source rows not yet in output."""
    pending: list[tuple[int | None, str]] = []
    seen = set(completed_ids)

    if retry_failed_first:
        for darpan_id in _load_failed_id_list(failed_ids_path):
            if darpan_id not in seen:
                pending.append((None, darpan_id))
                seen.add(darpan_id)

    with source_csv.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for index, row in enumerate(reader):
            darpan_id = (row.get("darpanId") or "").strip()
            if darpan_id and darpan_id not in seen:
                pending.append((index, darpan_id))
                seen.add(darpan_id)
    return pending


def _format_progress(
    *,
    session_done: int,
    session_total: int,
    succeeded: int,
    failed: int,
    total_source_rows: int,
) -> str:
    pct = (succeeded / total_source_rows * 100) if total_source_rows else 0.0
    return (
        f"[session {session_done}/{session_total} | "
        f"ok {succeeded} fail {failed} | "
        f"{pct:.2f}% of {total_source_rows}]"
    )


_thread_local = threading.local()


class _DetailFetcher:
    """Reuse one API session per worker thread."""

    def __init__(self, delay_seconds: float, tor: TorConfig) -> None:
        self.delay_seconds = delay_seconds
        self.tor = tor
        self.client = NgoDarpanClient(tor=tor)

    @classmethod
    def for_thread(cls, delay_seconds: float, tor: TorConfig) -> "_DetailFetcher":
        fetcher = getattr(_thread_local, "fetcher", None)
        if (
            fetcher is None
            or fetcher.delay_seconds != delay_seconds
            or fetcher.tor != tor
        ):
            fetcher = cls(delay_seconds, tor)
            _thread_local.fetcher = fetcher
        return fetcher

    def fetch(self, darpan_id: str) -> dict:
        if self.delay_seconds > 0:
            time.sleep(self.delay_seconds)
        if not self.client.sys_id:
            self.client.init_session()
        try:
            return self.client.fetch_ngo_detail(darpan_id)
        except Exception as exc:
            if not should_rotate_ip(exc):
                raise
            if self.client._ensure_tor():
                self.tor = self.client.tor
            if rotate_tor_circuit(self.tor):
                self.client = NgoDarpanClient(tor=self.tor)
                return self.client.fetch_ngo_detail(darpan_id)
            raise


def _init_worker_tor(tor_pool: TorPool) -> None:
    worker_id = next(_worker_serial)
    _worker_tor.config = tor_pool.for_worker(worker_id)


def _worker_tor_config(fallback: TorConfig) -> TorConfig:
    return getattr(_worker_tor, "config", fallback)


def _fetch_detail(darpan_id: str, delay_seconds: float, tor: TorConfig | None = None) -> dict:
    tor_cfg = tor if tor is not None else _worker_tor_config(TorConfig())
    return _DetailFetcher.for_thread(delay_seconds, tor_cfg).fetch(darpan_id)


def _run_workers(
    pending: list[tuple[int | None, str]],
    *,
    job: str,
    source_csv: str,
    output_csv: Path,
    checkpoint_path: Path,
    failed_path: Path,
    failed_ids_path: Path,
    total_source_rows: int,
    initial_succeeded: int,
    initial_failed: int,
    delay_seconds: float,
    workers: int,
    tor_pool: TorPool | None = None,
) -> None:
    tor_pool = tor_pool or TorPool.disabled()
    default_tor = tor_pool.for_worker(0)
    write_header = not output_csv.exists() or output_csv.stat().st_size == 0
    write_lock = threading.Lock()
    checkpoint_data = load_checkpoint(checkpoint_path, kind="details")
    state = {
        "next_row": checkpoint_data.get("next_row", 0),
        "succeeded": initial_succeeded,
        "failed": initial_failed,
        "session_ok": 0,
        "session_fail": 0,
        "session_done": 0,
        "assigned": 0,
    }
    session_total = len(pending)

    def persist_checkpoint() -> None:
        _save_row_checkpoint(
            checkpoint_path,
            job,
            state["next_row"],
            state["succeeded"],
            state["failed"],
            source_csv=source_csv,
            total_source_rows=total_source_rows,
        )

    def progress_prefix() -> str:
        return _format_progress(
            session_done=state["session_done"],
            session_total=session_total,
            succeeded=state["succeeded"],
            failed=state["failed"],
            total_source_rows=total_source_rows,
        )

    def write_detail(row_index: int | None, detail: dict, writer: csv.DictWriter, handle) -> None:
        darpan_id = detail["darpanId"]
        with write_lock:
            writer.writerow({field: detail.get(field, "") for field in DETAIL_FIELDS})
            state["succeeded"] += 1
            state["session_ok"] += 1
            state["session_done"] += 1
            if row_index is not None:
                state["next_row"] = max(state["next_row"], row_index + 1)
            handle.flush()
            _remove_failed_id_unlocked(failed_ids_path, darpan_id)
            persist_checkpoint()
            print(
                f"{progress_prefix()} OK {darpan_id}: "
                f"{detail['email'] or '-'} / {detail['mobile'] or '-'}"
            )

    def on_failure(darpan_id: str, exc: Exception) -> None:
        with write_lock:
            if is_rate_limited(exc) or should_rotate_ip(exc):
                hint = "will retry on --retry-failed"
                if default_tor.enabled:
                    hint = "Tor may rotate IP on retry"
                print(f"{progress_prefix()} RATE-LIMIT {darpan_id} ({hint})")
            _log_failed_unlocked(failed_path, failed_ids_path, job, darpan_id, str(exc))
            state["failed"] = len(_load_failed_id_list(failed_ids_path))
            state["session_fail"] += 1
            state["session_done"] += 1
            persist_checkpoint()
            if not is_rate_limited(exc) and not should_rotate_ip(exc):
                print(f"{progress_prefix()} FAIL {darpan_id}: {exc}")

    with output_csv.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=DETAIL_FIELDS)
        if write_header:
            writer.writeheader()

        if workers <= 1:
            for row_index, darpan_id in pending:
                try:
                    detail = _fetch_detail(darpan_id, delay_seconds, default_tor)
                except Exception as exc:
                    on_failure(darpan_id, exc)
                    continue
                write_detail(row_index, detail, writer, handle)
        else:
            worker_delay = delay_seconds if tor_pool.enabled else min(delay_seconds, 0.2)
            queue = list(pending)

            with ThreadPoolExecutor(
                max_workers=workers,
                initializer=_init_worker_tor,
                initargs=(tor_pool,),
            ) as pool:
                futures: dict[Future, tuple[int | None, str]] = {}

                def submit_next() -> None:
                    if state["assigned"] >= len(queue):
                        return
                    row_index, darpan_id = queue[state["assigned"]]
                    state["assigned"] += 1
                    futures[pool.submit(_fetch_detail, darpan_id, worker_delay)] = (row_index, darpan_id)

                for _ in range(min(workers, len(queue))):
                    submit_next()

                while futures:
                    for future in as_completed(futures):
                        row_index, darpan_id = futures.pop(future)
                        try:
                            detail = future.result()
                        except Exception as exc:
                            on_failure(darpan_id, exc)
                            submit_next()
                            continue
                        write_detail(row_index, detail, writer, handle)
                        submit_next()
                        break

    remaining = total_source_rows - state["succeeded"]
    print()
    print("--- Session complete ---")
    print(
        f"  This run : {state['session_ok']} ok, {state['session_fail']} fail "
        f"({state['session_done']}/{session_total})"
    )
    pct = (state["succeeded"] / total_source_rows * 100) if total_source_rows else 0.0
    print(
        f"  Overall  : {state['succeeded']} ok, {state['failed']} fail "
        f"({pct:.2f}% of {total_source_rows})"
    )
    if remaining > 0:
        print(f"  Remaining: {remaining} NGOs")
    print(f"  Checkpoint: {checkpoint_path}")
    if state["failed"]:
        print(f"  Failed IDs: {failed_ids_path}")


def _print_tor_pool(tor_pool: TorPool, workers: int) -> None:
    if not tor_pool.enabled:
        print("Tor         : disabled (--no-tor)")
        return
    endpoints = len(tor_pool.configs)
    print(f"Tor pool    : {tor_pool.describe()}")
    if endpoints > 1:
        print(f"Tor workers : {workers} threads across {endpoints} instance(s)")
    elif workers > 1:
        print(f"Tor workers : {workers} parallel threads (shared exit IP)")


def scrape_details(
    source_csv: str | Path,
    output_csv: str | Path,
    *,
    start_row: int | None = None,
    max_rows: int | None = None,
    delay_seconds: float = 0.5,
    workers: int = 5,
    checkpoint_path: str | Path | None = None,
    failed_path: str | Path | None = None,
    failed_ids_path: str | Path | None = None,
    job_name: str | None = None,
    tor_pool: TorPool | None = None,
) -> None:
    tor_pool = tor_pool or TorPool.disabled()
    source_csv = Path(source_csv)
    output_csv = Path(output_csv)
    job = job_name or output_csv.stem
    checkpoint_path = Path(checkpoint_path or output_csv.with_suffix(".checkpoint.json"))
    failed_path = Path(failed_path or output_csv.with_suffix(".failed.json"))
    failed_ids_path = Path(failed_ids_path or output_csv.with_suffix(".failed-ids.txt"))
    checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
    failed_path.parent.mkdir(parents=True, exist_ok=True)
    failed_ids_path.parent.mkdir(parents=True, exist_ok=True)
    output_csv.parent.mkdir(parents=True, exist_ok=True)

    row_start, _ = _load_row_checkpoint(checkpoint_path) if start_row is None else (start_row, 0)
    completed_ids = _load_completed_ids(output_csv)
    total_source_rows = _count_source_rows(source_csv)
    initial_succeeded = len(completed_ids)
    initial_failed = len(_load_failed_id_list(failed_ids_path))
    pending = _read_pending_rows(
        source_csv,
        completed_ids=completed_ids,
        failed_ids_path=failed_ids_path,
        retry_failed_first=True,
    )
    if start_row is not None:
        pending = [(i, d) for i, d in pending if i is None or i >= start_row]
    if max_rows is not None:
        pending = pending[:max_rows]

    if not pending:
        print(
            f"Nothing to fetch. Overall: {initial_succeeded} ok, "
            f"{initial_failed} fail / {total_source_rows} source rows."
        )
        return

    retry_count = sum(1 for row_index, _ in pending if row_index is None)
    print(f"Source rows : {total_source_rows}")
    print(f"Already done: {initial_succeeded} ok, {initial_failed} fail")
    if retry_count:
        print(f"Retry queue : {retry_count} previously failed NGO(s)")
    print(f"Queued      : {len(pending)} NGO(s) this run")
    _print_tor_pool(tor_pool, workers)
    print()

    _run_workers(
        pending,
        job=job,
        source_csv=str(source_csv),
        output_csv=output_csv,
        checkpoint_path=checkpoint_path,
        failed_path=failed_path,
        failed_ids_path=failed_ids_path,
        total_source_rows=total_source_rows,
        initial_succeeded=initial_succeeded,
        initial_failed=initial_failed,
        delay_seconds=delay_seconds,
        workers=workers,
        tor_pool=tor_pool,
    )


def retry_failed_details(
    output_csv: str | Path,
    *,
    failed_ids_path: str | Path | None = None,
    failed_path: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    job_name: str | None = None,
    source_csv: str | None = None,
    delay_seconds: float = 0.5,
    workers: int = 5,
    tor_pool: TorPool | None = None,
) -> None:
    """Re-fetch NGOs listed in failed-ids.txt and append successes to CSV."""
    tor_pool = tor_pool or TorPool.disabled()
    output_csv = Path(output_csv)
    job = job_name or output_csv.stem
    failed_ids_path = Path(failed_ids_path or output_csv.with_suffix(".failed-ids.txt"))
    failed_path = Path(failed_path or output_csv.with_suffix(".failed.json"))
    checkpoint_path = Path(checkpoint_path or output_csv.with_suffix(".checkpoint.json"))

    if not failed_ids_path.exists():
        raise FileNotFoundError(f"Failed IDs list not found: {failed_ids_path}")

    completed_ids = _load_completed_ids(output_csv)
    checkpoint_data = load_checkpoint(checkpoint_path, kind="details")
    total_source_rows = checkpoint_data.get("total_source_rows") or 0
    if not total_source_rows and source_csv:
        total_source_rows = _count_source_rows(Path(source_csv))
    initial_succeeded = len(completed_ids)
    initial_failed = len(_load_failed_id_list(failed_ids_path))
    pending = [
        (None, darpan_id)
        for darpan_id in _load_failed_id_list(failed_ids_path)
        if darpan_id not in completed_ids
    ]

    if not pending:
        print("No failed NGOs to retry.")
        return

    print(f"Retrying {len(pending)} failed NGO(s)...")
    _print_tor_pool(tor_pool, workers)
    print()

    _run_workers(
        pending,
        job=job,
        source_csv=source_csv or "",
        output_csv=output_csv,
        checkpoint_path=checkpoint_path,
        failed_path=failed_path,
        failed_ids_path=failed_ids_path,
        total_source_rows=total_source_rows or len(pending),
        initial_succeeded=initial_succeeded,
        initial_failed=initial_failed,
        delay_seconds=delay_seconds,
        workers=workers,
        tor_pool=tor_pool,
    )

    still_failed = _load_failed_id_list(failed_ids_path)
    recovered = len(pending) - len(still_failed)
    print(f"Done. Recovered {recovered}/{len(pending)} NGO(s).")
    if still_failed:
        print(f"{len(still_failed)} still failed — see {failed_ids_path}")
    else:
        print(f"All failures recovered. Cleared {failed_ids_path}")

#!/usr/bin/env python3
"""Fetch decrypted contact details for each NGO in ngos.csv."""

from __future__ import annotations

import argparse

from ngodarpan.detail_scraper import retry_failed_details, scrape_details
from ngodarpan.paths import DEFAULT_DATA_DIR, print_job_paths, resolve_detail_paths
from ngodarpan.tor import add_tor_cli_arguments, tor_pool_from_cli, validate_tor_pool

INPUT_CSV = "ngos_retry.csv"
OUTPUT_CSV = "ngos_details.csv"
WORKERS = 4
DELAY_SECONDS = 0.0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch NGO Darpan contact details (email, mobile, members, etc.)"
    )
    parser.add_argument(
        "-i",
        "--input",
        default=INPUT_CSV,
        help=f"Source CSV with darpanId column (default: {INPUT_CSV})",
    )
    parser.add_argument(
        "-o",
        "--output",
        default=OUTPUT_CSV,
        help=f"Output CSV filename (default: {OUTPUT_CSV})",
    )
    parser.add_argument(
        "--data-dir",
        default=str(DEFAULT_DATA_DIR),
        help="Root data directory for CSV + state files (default: data)",
    )
    parser.add_argument("--start-row", type=int, default=None, help="Skip first N data rows")
    parser.add_argument("--max-rows", type=int, default=None, help="Stop after N NGOs")
    parser.add_argument(
        "--delay",
        type=float,
        default=DELAY_SECONDS,
        help=f"Delay per worker between requests (default: {DELAY_SECONDS})",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=WORKERS,
        help=f"Parallel workers (default: {WORKERS})",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry darpanIds in state failed-ids.txt only",
    )
    parser.add_argument(
        "--failed-ids",
        default=None,
        help="Override failed IDs list path",
    )
    add_tor_cli_arguments(parser)
    args = parser.parse_args()

    tor_pool = tor_pool_from_cli(
        no_tor=args.no_tor,
        socks=args.tor_socks,
        control_port=args.tor_control,
        rotate_wait=args.tor_rotate_wait,
        workers=args.workers,
        auto_discover=args.tor_auto_discover,
    )

    validate_tor_pool(tor_pool)

    paths = resolve_detail_paths(args.data_dir, args.output)
    paths.ensure_dirs()
    print_job_paths(paths)

    failed_ids_path = args.failed_ids or paths.failed_list_path

    if args.retry_failed:
        retry_failed_details(
            paths.csv_path,
            failed_ids_path=failed_ids_path,
            failed_path=paths.failed_path,
            checkpoint_path=paths.checkpoint_path,
            job_name=paths.job_name,
            source_csv=args.input,
            delay_seconds=args.delay,
            workers=args.workers,
            tor_pool=tor_pool,
        )
        return

    scrape_details(
        args.input,
        paths.csv_path,
        start_row=args.start_row,
        max_rows=args.max_rows,
        delay_seconds=args.delay,
        workers=args.workers,
        checkpoint_path=paths.checkpoint_path,
        failed_path=paths.failed_path,
        failed_ids_path=failed_ids_path,
        job_name=paths.job_name,
        tor_pool=tor_pool,
    )


if __name__ == "__main__":
    main()

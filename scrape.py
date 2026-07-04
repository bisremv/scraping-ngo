#!/usr/bin/env python3
"""CLI entry point for the NGO Darpan scraper."""

from __future__ import annotations

import argparse

from ngodarpan.paths import DEFAULT_DATA_DIR, print_job_paths, resolve_summary_paths
from ngodarpan.scraper import retry_failed, scrape
from ngodarpan.tor import add_tor_cli_arguments, tor_pool_from_cli, validate_tor_pool


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape NGO Darpan NPO directory")
    parser.add_argument(
        "-o",
        "--output",
        default="ngos.csv",
        help="Output CSV filename (default: ngos.csv)",
    )
    parser.add_argument(
        "--data-dir",
        default=str(DEFAULT_DATA_DIR),
        help="Root data directory for CSV + state files (default: data)",
    )
    parser.add_argument("--start-page", type=int, default=0, help="Resume from page")
    parser.add_argument("--max-pages", type=int, default=None, help="Stop after N pages")
    parser.add_argument("--page-size", type=int, default=100, help="Records per page")
    parser.add_argument("--delay", type=float, default=1.0, help="Seconds between pages (per worker)")
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=1,
        help="Parallel workers (default: 1, try 5-10)",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry pages listed in state failed-pages.txt",
    )
    parser.add_argument(
        "--failed-pages",
        default=None,
        help="Override failed pages list path",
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
    tor = tor_pool.for_worker(0)

    paths = resolve_summary_paths(args.data_dir, args.output)
    paths.ensure_dirs()
    print_job_paths(paths)

    failed_pages_path = args.failed_pages or paths.failed_list_path

    if args.retry_failed:
        retry_failed(
            paths.csv_path,
            pages_file=failed_pages_path,
            page_size=args.page_size,
            delay_seconds=args.delay,
            failed_path=paths.failed_path,
            job_name=paths.job_name,
            tor=tor,
        )
        return

    scrape(
        paths.csv_path,
        start_page=args.start_page,
        max_pages=args.max_pages,
        page_size=args.page_size,
        delay_seconds=args.delay,
        workers=args.workers,
        checkpoint_path=paths.checkpoint_path,
        failed_path=paths.failed_path,
        job_name=paths.job_name,
        tor=tor,
    )


if __name__ == "__main__":
    main()

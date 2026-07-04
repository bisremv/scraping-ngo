"""Tor SOCKS proxy routing and control-port circuit rotation."""

from __future__ import annotations

import socket
import sys
import threading
import time
from dataclasses import dataclass

_rotate_locks: dict[int, threading.Lock] = {}
_rotate_locks_guard = threading.Lock()


@dataclass(frozen=True)
class TorConfig:
    enabled: bool = False
    socks_host: str = "127.0.0.1"
    socks_port: int = 9050
    control_port: int = 9051
    rotate_wait: float = 3.0

    @property
    def proxy_url(self) -> str:
        return f"socks5h://{self.socks_host}:{self.socks_port}"


@dataclass(frozen=True)
class TorPool:
    """One or more Tor SOCKS/control endpoints for parallel workers."""

    configs: tuple[TorConfig, ...]

    @classmethod
    def disabled(cls) -> TorPool:
        return cls((TorConfig(),))

    def for_worker(self, worker_id: int) -> TorConfig:
        if not self.configs:
            return TorConfig()
        return self.configs[worker_id % len(self.configs)]

    @property
    def enabled(self) -> bool:
        return any(cfg.enabled for cfg in self.configs)

    def describe(self) -> str:
        if not self.enabled:
            return "disabled (--no-tor)"
        endpoints = ", ".join(
            f"{cfg.socks_host}:{cfg.socks_port} (ctrl {cfg.control_port})"
            for cfg in self.configs
            if cfg.enabled
        )
        return endpoints


def tor_dependencies_available() -> bool:
    try:
        import socks  # noqa: F401
        return True
    except ImportError:
        return False


def parse_socks_addr(value: str) -> tuple[str, int]:
    host, _, port_text = value.rpartition(":")
    if not host or not port_text.isdigit():
        raise ValueError(f"Invalid SOCKS address {value!r} (expected host:port)")
    return host, int(port_text)


def parse_socks_list(value: str) -> list[tuple[str, int]]:
    entries = [item.strip() for item in value.split(",") if item.strip()]
    if not entries:
        raise ValueError("No SOCKS addresses provided")
    return [parse_socks_addr(entry) for entry in entries]


def parse_control_ports(value: str, count: int) -> list[int]:
    if not value.strip():
        return [9051 + index * 10 for index in range(count)]
    ports = [int(item.strip()) for item in value.split(",") if item.strip()]
    if len(ports) == 1 and count > 1:
        base = ports[0]
        return [base + index * 10 for index in range(count)]
    if len(ports) != count:
        raise ValueError(
            f"Expected {count} control port(s), got {len(ports)} "
            f"(use one base port or comma-separated list)"
        )
    return ports


def is_tor_socks_available(host: str = "127.0.0.1", port: int = 9050, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def discover_tor_endpoints(
    host: str = "127.0.0.1",
    *,
    socks_start: int = 9050,
    socks_step: int = 10,
    max_instances: int = 8,
) -> list[tuple[str, int]]:
    found: list[tuple[str, int]] = []
    for index in range(max_instances):
        port = socks_start + index * socks_step
        if is_tor_socks_available(host, port):
            found.append((host, port))
    return found


def tor_pool_from_cli(
    *,
    no_tor: bool,
    socks: str,
    control_port: str,
    rotate_wait: float,
    workers: int,
    auto_discover: bool,
) -> TorPool:
    if no_tor:
        return TorPool.disabled()

    if not tor_dependencies_available():
        raise SystemExit(
            "Tor is enabled by default but PySocks is not installed.\n"
            "Run: pip install -r requirements.txt\n"
            "Or pass --no-tor to scrape without Tor."
        )

    if "," in socks:
        socks_entries = parse_socks_list(socks)
    elif auto_discover:
        host, port = parse_socks_addr(socks)
        socks_entries = discover_tor_endpoints(host, socks_start=port)
        if not socks_entries:
            socks_entries = [(host, port)]
    else:
        socks_entries = parse_socks_list(socks)

    control_ports = parse_control_ports(control_port, len(socks_entries))
    configs = tuple(
        TorConfig(
            enabled=True,
            socks_host=host,
            socks_port=port,
            control_port=ctrl,
            rotate_wait=rotate_wait,
        )
        for (host, port), ctrl in zip(socks_entries, control_ports)
    )
    return TorPool(configs=configs)


def validate_tor_pool(pool: TorPool) -> None:
    if not pool.enabled:
        return
    if not tor_dependencies_available():
        raise SystemExit(
            "Tor is enabled but PySocks is not installed.\n"
            "Run: pip install -r requirements.txt"
        )
    missing = [
        f"{cfg.socks_host}:{cfg.socks_port}"
        for cfg in pool.configs
        if cfg.enabled and not is_tor_socks_available(cfg.socks_host, cfg.socks_port)
    ]
    if missing:
        raise SystemExit(
            "Tor is enabled but nothing is listening on: "
            + ", ".join(missing)
            + "\nStart Tor first, or pass --no-tor."
        )


def should_rotate_ip(exc: BaseException) -> bool:
    message = str(exc).lower()
    return (
        "http 429" in message
        or "too many requests" in message
        or "http 401" in message
        or "http 403" in message
        or "cap111" in message
        or "timed out" in message
        or "socket error" in message
        or "connection reset" in message
        or "connection refused" in message
    )


def _rotate_lock_for(control_port: int) -> threading.Lock:
    with _rotate_locks_guard:
        lock = _rotate_locks.get(control_port)
        if lock is None:
            lock = threading.Lock()
            _rotate_locks[control_port] = lock
        return lock


def rotate_tor_circuit(config: TorConfig) -> bool:
    """Request a new Tor exit circuit. Returns True if rotation succeeded."""
    lock = _rotate_lock_for(config.control_port)
    with lock:
        try:
            from stem import Signal
            from stem.control import Controller
        except ImportError:
            print("Tor rotation skipped: install stem (pip install stem)")
            return False
        try:
            with Controller.from_port(port=config.control_port) as controller:
                controller.authenticate()
                controller.signal(Signal.NEWNYM)
        except Exception as exc:  # noqa: BLE001 - log and continue
            print(f"Tor rotation failed (control port {config.control_port}): {exc}")
            return False
        if config.rotate_wait > 0:
            time.sleep(config.rotate_wait)
        print(
            f"Tor circuit rotated "
            f"({config.socks_host}:{config.socks_port}, ctrl {config.control_port})"
        )
        return True


def add_tor_cli_arguments(parser) -> None:
    parser.add_argument(
        "--no-tor",
        action="store_true",
        help="Disable Tor and use a direct connection (Tor is on by default)",
    )
    parser.add_argument(
        "--tor-socks",
        default="127.0.0.1:9050",
        help=(
            "Tor SOCKS host:port, comma-separated for multiple instances "
            "(default: 127.0.0.1:9050)"
        ),
    )
    parser.add_argument(
        "--tor-control",
        default="9051",
        help=(
            "Tor control port(s), comma-separated or one base port with +10 steps "
            "(default: 9051)"
        ),
    )
    parser.add_argument(
        "--tor-rotate-wait",
        type=float,
        default=3.0,
        help="Seconds to wait after NEWNYM before retrying (default: 3)",
    )
    parser.add_argument(
        "--tor-auto-discover",
        action="store_true",
        help="Scan for extra Tor instances on +10 SOCKS ports (9050, 9060, ...)",
    )


# Backward-compatible aliases used by scrape.py
def tor_config_from_cli(
    *,
    no_tor: bool,
    socks: str,
    control_port: int | str = 9051,
    rotate_wait: float,
    workers: int = 1,
    auto_discover: bool = False,
) -> TorPool:
    return tor_pool_from_cli(
        no_tor=no_tor,
        socks=socks,
        control_port=str(control_port),
        rotate_wait=rotate_wait,
        workers=workers,
        auto_discover=auto_discover,
    )


def validate_tor_config(pool: TorPool) -> None:
    validate_tor_pool(pool)

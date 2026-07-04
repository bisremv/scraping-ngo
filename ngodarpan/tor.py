"""Tor SOCKS proxy routing and control-port circuit rotation."""

from __future__ import annotations

import socket
import sys
import threading
import time
from dataclasses import dataclass

_rotate_lock = threading.Lock()


@dataclass(frozen=True)
class TorConfig:
    enabled: bool = False
    socks_host: str = "127.0.0.1"
    socks_port: int = 9050
    control_port: int = 9051
    rotate_wait: float = 8.0

    @property
    def proxy_url(self) -> str:
        return f"socks5h://{self.socks_host}:{self.socks_port}"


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


def is_tor_socks_available(host: str = "127.0.0.1", port: int = 9050, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def tor_config_from_cli(
    *,
    no_tor: bool,
    socks: str,
    control_port: int,
    rotate_wait: float,
) -> TorConfig:
    host, port = parse_socks_addr(socks)
    base = TorConfig(
        socks_host=host,
        socks_port=port,
        control_port=control_port,
        rotate_wait=rotate_wait,
    )
    if no_tor:
        return base
    if not tor_dependencies_available():
        raise SystemExit(
            "Tor is enabled by default but PySocks is not installed.\n"
            "Run: pip install -r requirements.txt\n"
            "Or pass --no-tor to scrape without Tor."
        )
    return TorConfig(
        enabled=True,
        socks_host=host,
        socks_port=port,
        control_port=control_port,
        rotate_wait=rotate_wait,
    )


def validate_tor_config(config: TorConfig) -> None:
    if not config.enabled:
        return
    if not tor_dependencies_available():
        raise SystemExit(
            "Tor is enabled but PySocks is not installed.\n"
            "Run: pip install -r requirements.txt"
        )
    if not is_tor_socks_available(config.socks_host, config.socks_port):
        raise SystemExit(
            f"Tor is enabled but nothing is listening on "
            f"{config.socks_host}:{config.socks_port}.\n"
            "Start Tor first, or pass --no-tor."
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


def rotate_tor_circuit(config: TorConfig) -> bool:
    """Request a new Tor exit circuit. Returns True if rotation succeeded."""
    with _rotate_lock:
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
        print(f"Tor circuit rotated (SOCKS {config.socks_host}:{config.socks_port})")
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
        help="Tor SOCKS address host:port (default: 127.0.0.1:9050)",
    )
    parser.add_argument(
        "--tor-control",
        type=int,
        default=9051,
        help="Tor control port for NEWNYM rotation (default: 9051)",
    )
    parser.add_argument(
        "--tor-rotate-wait",
        type=float,
        default=8.0,
        help="Seconds to wait after NEWNYM before retrying (default: 8)",
    )

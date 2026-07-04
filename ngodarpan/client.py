"""HTTP client for ngodarpan.gov.in APIs."""

from __future__ import annotations

import http.client
import json
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Any

from .crypto import decrypt_field, decrypt_param, gen_requid, get_signature
from .tor import TorConfig

BASE_URL = "https://ngodarpan.gov.in/apis/"
SSL_CONTEXT = ssl.create_default_context()
MAX_RATE_LIMIT_WAITS = 2
MAX_TOR_ROTATIONS = 8
_tor_http_lock = threading.Lock()


class _TorHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS via Tor with remote DNS (like curl --socks5-hostname)."""

    def __init__(self, host: str, tor: TorConfig, port: int = 443, timeout: float = 60) -> None:
        super().__init__(host, port=port, timeout=timeout, context=SSL_CONTEXT)
        self._tor = tor

    def connect(self) -> None:
        import socks

        sock = socks.socksocket()
        sock.set_proxy(
            socks.SOCKS5,
            self._tor.socks_host,
            self._tor.socks_port,
            rdns=True,
        )
        sock.settimeout(self.timeout)
        sock.connect((self.host, self.port))
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


DEFAULT_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "accept-language": "en",
    "channel": "WEB",
    "user-agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36"
    ),
}


class RateLimitError(RuntimeError):
    """HTTP 429 from the API."""

    def __init__(self, message: str, *, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def is_rate_limited(exc: BaseException) -> bool:
    if isinstance(exc, RateLimitError):
        return True
    message = str(exc)
    return "HTTP 429" in message or "Too many requests" in message


def rate_limit_wait_seconds(attempt: int, exc: BaseException | None = None) -> float:
    if isinstance(exc, RateLimitError) and exc.retry_after is not None:
        return max(float(exc.retry_after), 1.0)
    return min(300.0, 15.0 * (2**attempt))


class NgoDarpanClient:
    def __init__(self, tor: TorConfig | None = None) -> None:
        self.tor = tor or TorConfig()
        self.sys_id: str | None = None

    def _ensure_tor(self) -> bool:
        if self.tor.enabled:
            return True
        from .tor import TorConfig as TorConfigClass, is_tor_socks_available, tor_dependencies_available

        if not tor_dependencies_available() or not is_tor_socks_available(
            self.tor.socks_host, self.tor.socks_port
        ):
            return False
        self.tor = TorConfigClass(
            enabled=True,
            socks_host=self.tor.socks_host,
            socks_port=self.tor.socks_port,
            control_port=self.tor.control_port,
            rotate_wait=self.tor.rotate_wait,
        )
        print(f"Tor enabled automatically ({self.tor.proxy_url})")
        return True

    def _headers(self, requid: str, signed: bool) -> dict[str, str]:
        headers = {**DEFAULT_HEADERS, "requid": requid}
        if signed:
            if not self.sys_id:
                raise RuntimeError("Call init_session() before signed requests")
            headers["signature"] = get_signature(self.sys_id, requid)
        else:
            headers["sysid"] = self.sys_id or "-1"
        return headers

    def _get(self, path: str, *, signed: bool) -> dict[str, Any]:
        requid = gen_requid()
        url = f"{BASE_URL}{path}"
        headers = self._headers(requid, signed)
        if self.tor.enabled:
            return self._get_via_tor(url, path, headers)
        return self._get_via_urllib(url, path, headers)

    def _parse_http_error(self, exc: urllib.error.HTTPError, path: str) -> None:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 429:
            retry_after: float | None = None
            raw_retry = exc.headers.get("Retry-After")
            if raw_retry:
                try:
                    retry_after = float(raw_retry)
                except ValueError:
                    retry_after = None
            raise RateLimitError(f"HTTP 429 for {path}: {body}", retry_after=retry_after) from exc
        raise RuntimeError(f"HTTP {exc.code} for {path}: {body}") from exc

    def _get_via_urllib(self, url: str, path: str, headers: dict[str, str]) -> dict[str, Any]:
        request = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=60, context=SSL_CONTEXT) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as exc:
            self._parse_http_error(exc, path)

    def _get_via_tor(self, url: str, path: str, headers: dict[str, str]) -> dict[str, Any]:
        try:
            import socks  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                "Tor requires PySocks. Install with: pip install -r requirements.txt"
            ) from exc

        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or ""
        port = parsed.port or 443
        request_path = parsed.path or "/"
        if parsed.query:
            request_path = f"{request_path}?{parsed.query}"

        with _tor_http_lock:
            conn = _TorHTTPSConnection(host, self.tor, port=port, timeout=60)
            try:
                conn.request("GET", request_path, headers=headers)
                response = conn.getresponse()
                body = response.read().decode("utf-8", errors="replace")
                if response.status == 429:
                    retry_after: float | None = None
                    raw_retry = response.getheader("Retry-After")
                    if raw_retry:
                        try:
                            retry_after = float(raw_retry)
                        except ValueError:
                            retry_after = None
                    raise RateLimitError(f"HTTP 429 for {path}: {body}", retry_after=retry_after)
                if response.status >= 400:
                    raise RuntimeError(f"HTTP {response.status} for {path}: {body}")
                return json.loads(body)
            finally:
                conn.close()

    def _maybe_rotate_tor(self, exc: Exception, tor_rotations: int) -> int:
        if tor_rotations >= MAX_TOR_ROTATIONS:
            return tor_rotations
        from .tor import rotate_tor_circuit, should_rotate_ip

        if not should_rotate_ip(exc):
            return tor_rotations
        self._ensure_tor()
        if not self.tor.enabled:
            return tor_rotations
        if rotate_tor_circuit(self.tor):
            self.sys_id = None
            return tor_rotations + 1
        return tor_rotations

    def init_session(self) -> str:
        last_error: Exception | None = None
        tor_rotations = 0
        for rate_waits in range(MAX_RATE_LIMIT_WAITS):
            try:
                data = self._get("capis/sys-id", signed=False)
                if data.get("statusCode") != "CAP001":
                    raise RuntimeError(f"sys-id failed: {data}")
                self.sys_id = data["sysId"]
                return self.sys_id
            except Exception as exc:  # noqa: BLE001 - retry wrapper
                last_error = exc
                rotated = self._maybe_rotate_tor(exc, tor_rotations)
                if rotated > tor_rotations:
                    tor_rotations = rotated
                    continue
                if is_rate_limited(exc) and rate_waits < MAX_RATE_LIMIT_WAITS - 1:
                    time.sleep(rate_limit_wait_seconds(rate_waits, exc))
                    self.sys_id = None
                    continue
                raise
        raise RuntimeError("sys-id failed after rate-limit retries") from last_error

    def get_captcha(self) -> tuple[str, str]:
        """Return (captcha_text, cap_id)."""
        data = self._get("capis/captcha", signed=True)
        if not str(data.get("statusCode", "")).endswith("001"):
            raise RuntimeError(f"captcha failed: {data}")
        cap_id = data["recordId"]
        captcha_text = decrypt_param(data["param"])
        return captcha_text, cap_id

    def search_ngos(
        self,
        *,
        ngo_type_ids: str = "1,12,13",
        page: int = 0,
        size: int = 100,
        search_type: str = "fs",
        captcha: str,
        cap_id: str,
    ) -> dict[str, Any]:
        query = (
            f"ngoTypeIds={ngo_type_ids}"
            f"&captcha={captcha}"
            f"&capId={cap_id}"
            f"&type={search_type}"
            f"&page={page}"
            f"&size={size}"
        )
        data = self._get(f"regis/ngos-summary?{query}", signed=True)
        if data.get("statusCode") != "RGS001":
            raise RuntimeError(f"search failed: {data}")
        return data

    def fetch_page(
        self,
        page: int,
        *,
        ngo_type_ids: str = "1,12,13",
        size: int = 100,
        retries: int = 3,
    ) -> dict[str, Any]:
        last_error: Exception | None = None
        tor_rotations = 0
        for attempt in range(retries):
            try:
                if not self.sys_id:
                    self.init_session()
                captcha, cap_id = self.get_captcha()
                return self.search_ngos(
                    ngo_type_ids=ngo_type_ids,
                    page=page,
                    size=size,
                    captcha=captcha,
                    cap_id=cap_id,
                )
            except Exception as exc:  # noqa: BLE001 - retry wrapper
                last_error = exc
                tor_rotations = self._maybe_rotate_tor(exc, tor_rotations)
                if attempt < retries - 1:
                    time.sleep(2**attempt)
        raise RuntimeError(f"page {page} failed after {retries} tries") from last_error

    def get_ngo_view(self, darpan_id: str) -> dict[str, Any]:
        encoded = urllib.parse.quote(darpan_id, safe="")
        data = self._get(f"regis/summary/ngo-view?darpanId={encoded}", signed=True)
        if data.get("statusCode") != "RGS001":
            raise RuntimeError(f"ngo-view failed for {darpan_id}: {data}")
        return data

    def fetch_ngo_detail(self, darpan_id: str, *, retries: int | None = None) -> dict[str, Any]:
        if retries is None:
            retries = 6 if self.tor.enabled else 3
        last_error: Exception | None = None
        rate_waits = 0
        tor_rotations = 0
        for attempt in range(retries):
            while True:
                try:
                    if not self.sys_id:
                        self.init_session()
                    return parse_ngo_detail(self.get_ngo_view(darpan_id))
                except Exception as exc:  # noqa: BLE001 - retry wrapper
                    last_error = exc
                    rotated = self._maybe_rotate_tor(exc, tor_rotations)
                    if rotated > tor_rotations:
                        tor_rotations = rotated
                        retries = max(retries, 6)
                        continue
                    if is_rate_limited(exc) and rate_waits < MAX_RATE_LIMIT_WAITS:
                        wait = rate_limit_wait_seconds(rate_waits, exc)
                        rate_waits += 1
                        time.sleep(wait)
                        self.sys_id = None
                        rotated = self._maybe_rotate_tor(exc, tor_rotations)
                        if rotated > tor_rotations:
                            tor_rotations = rotated
                            continue
                        continue
                    break
            if attempt < retries - 1 and not is_rate_limited(last_error):
                time.sleep(2**attempt)
        raise RuntimeError(f"detail for {darpan_id} failed after {retries} tries") from last_error


def _format_members(members: list[dict] | None) -> str:
    if not members:
        return ""
    parts = []
    for m in members:
        name = (m.get("name") or "").strip()
        role = (m.get("designation") or "").strip()
        if name and role:
            parts.append(f"{name} ({role})")
        elif name:
            parts.append(name)
    return "; ".join(parts)


def _format_date(value: str | int | None) -> str:
    """Format API timestamps as DD/MM/YYYY."""
    if value is None or value == "":
        return ""
    raw = str(value).strip()
    for fmt, length in (("%Y-%m-%dT%H:%M:%S", 19), ("%Y-%m-%d", 10)):
        try:
            return datetime.strptime(raw[:length], fmt).strftime("%d/%m/%Y")
        except ValueError:
            continue
    return raw


def _format_work_areas(work_areas: list[dict] | None) -> str:
    """Flatten workAreas JSON to comma-separated sector names."""
    if not work_areas:
        return ""
    sectors: list[str] = []
    seen: set[str] = set()
    for area in work_areas:
        for key in ("primarySectors", "secondarySectors"):
            for sector in area.get(key) or []:
                value = (sector.get("value") or "").strip()
                if value and value not in seen:
                    seen.add(value)
                    sectors.append(value)
    return ", ".join(sectors)


def parse_ngo_detail(data: dict[str, Any]) -> dict[str, Any]:
    """Flatten ngo-view response with decrypted contact fields."""
    return {
        "darpanId": (data.get("darpanId") or "").strip(),
        "ngoName": (data.get("ngoName") or "").strip(),
        "email": decrypt_field(data.get("email")),
        "mobile": decrypt_field(data.get("mobile")),
        "ngoUrl": data.get("ngoUrl") or "",
        "registrationDate": _format_date(data.get("registrationDate")),
        "registrationNo": data.get("registrationNo") or "",
        "ngoType": data.get("ngoType") or "",
        "regAuthrty": data.get("regAuthrty") or "",
        "actName": data.get("actName") or "",
        "stateName": data.get("stateName") or "",
        "districtName": data.get("distrctName") or data.get("districtName") or "",
        "subDstName": data.get("subDstName") or "",
        "address": data.get("address") or "",
        "pincode": data.get("pincode") or "",
        "status": "",
        "submitDate": _format_date(data.get("submitDate")),
        "members": _format_members(data.get("memberInfo")),
        "workAreas": _format_work_areas(data.get("workAreas")),
    }

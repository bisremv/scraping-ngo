"""HTTP client for ngodarpan.gov.in APIs."""

from __future__ import annotations

import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Any

from .crypto import decrypt_field, decrypt_param, gen_requid, get_signature

BASE_URL = "https://ngodarpan.gov.in/apis/"
SSL_CONTEXT = ssl.create_default_context()
MAX_RATE_LIMIT_WAITS = 2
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
    def __init__(self) -> None:
        self.sys_id: str | None = None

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
        request = urllib.request.Request(url, headers=self._headers(requid, signed))
        try:
            with urllib.request.urlopen(request, timeout=60, context=SSL_CONTEXT) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as exc:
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

    def init_session(self) -> str:
        last_error: Exception | None = None
        for rate_waits in range(MAX_RATE_LIMIT_WAITS):
            try:
                data = self._get("capis/sys-id", signed=False)
                if data.get("statusCode") != "CAP001":
                    raise RuntimeError(f"sys-id failed: {data}")
                self.sys_id = data["sysId"]
                return self.sys_id
            except Exception as exc:  # noqa: BLE001 - retry wrapper
                last_error = exc
                if is_rate_limited(exc) and rate_waits < MAX_RATE_LIMIT_WAITS - 1:
                    time.sleep(rate_limit_wait_seconds(rate_waits, exc))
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
                if attempt < retries - 1:
                    time.sleep(2**attempt)
        raise RuntimeError(f"page {page} failed after {retries} tries") from last_error

    def get_ngo_view(self, darpan_id: str) -> dict[str, Any]:
        encoded = urllib.parse.quote(darpan_id, safe="")
        data = self._get(f"regis/summary/ngo-view?darpanId={encoded}", signed=True)
        if data.get("statusCode") != "RGS001":
            raise RuntimeError(f"ngo-view failed for {darpan_id}: {data}")
        return data

    def fetch_ngo_detail(self, darpan_id: str, *, retries: int = 3) -> dict[str, Any]:
        last_error: Exception | None = None
        rate_waits = 0
        for attempt in range(retries):
            while True:
                try:
                    if not self.sys_id:
                        self.init_session()
                    return parse_ngo_detail(self.get_ngo_view(darpan_id))
                except Exception as exc:  # noqa: BLE001 - retry wrapper
                    last_error = exc
                    if is_rate_limited(exc) and rate_waits < MAX_RATE_LIMIT_WAITS:
                        wait = rate_limit_wait_seconds(rate_waits, exc)
                        rate_waits += 1
                        time.sleep(wait)
                        self.sys_id = None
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

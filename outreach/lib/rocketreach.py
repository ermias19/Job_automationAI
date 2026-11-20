"""RocketReach API v2 client (stdlib only).

Every answer is cached in cache/, so a repeated search or lookup is read from
disk and never costs a credit. Lookups consume export credits; search returns
profiles without contact details.
"""

from __future__ import annotations

import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

BASE_URL = "https://api.rocketreach.co/api/v2"
RECRUITER_TITLES = [
    "recruiter",
    "technical recruiter",
    "talent acquisition",
    "talent partner",
    "talent acquisition partner",
    "people partner",
    "hr business partner",
    "engineering manager",
]
_PENDING = {"progress", "searching", "waiting", "not queued"}


class RocketReachError(RuntimeError):
    pass


class RocketReach:
    def __init__(self, api_key: str, cache_dir: Path) -> None:
        if not api_key:
            raise RocketReachError("ROCKETREACH_API_KEY is empty in outreach/.env")
        self.api_key = api_key
        self.cache_dir = cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)

    # -- transport ---------------------------------------------------------
    def _request(self, method: str, path: str, params: dict | None = None, body: dict | None = None):
        url = BASE_URL + path
        if params:
            url += "?" + urllib.parse.urlencode(params, doseq=True)
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Api-Key": self.api_key, "Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        for attempt in range(4):
            request = urllib.request.Request(url, data=data, method=method, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    return json.loads(response.read().decode() or "null")
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode(errors="replace")[:300]
                if exc.code == 429 and attempt < 3:
                    wait = min(int(exc.headers.get("Retry-After") or 10), 120)
                    print(f"  RocketReach rate limit, waiting {wait}s")
                    time.sleep(wait)
                    continue
                if exc.code == 402:
                    raise RocketReachError("No RocketReach lookup credits left (HTTP 402).") from exc
                if exc.code == 401:
                    raise RocketReachError("RocketReach rejected the API key (HTTP 401).") from exc
                raise RocketReachError(f"RocketReach HTTP {exc.code}: {detail}") from exc
            except urllib.error.URLError as exc:
                raise RocketReachError(f"Could not reach RocketReach: {exc.reason}") from exc
        raise RocketReachError("RocketReach kept rate-limiting; try again later.")

    def _cache(self, name: str) -> Path:
        return self.cache_dir / f"{name}.json"

    def _read_cache(self, name: str):
        path = self._cache(name)
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

    def _write_cache(self, name: str, payload) -> None:
        self._cache(name).write_text(json.dumps(payload, indent=2), encoding="utf-8")

    # -- endpoints ---------------------------------------------------------
    def account(self) -> dict:
        return self._request("GET", "/account/")

    def search(self, company: str, location: str = "", titles: list[str] | None = None, page_size: int = 10) -> list[dict]:
        """Recruiter-like profiles at a company. Returns profiles without contacts."""
        query: dict = {"current_employer": [company], "current_title": titles or RECRUITER_TITLES}
        if location:
            query["geo"] = [location]
        key = "search_" + hashlib.sha1(json.dumps(query, sort_keys=True).encode()).hexdigest()[:16]
        cached = self._read_cache(key)
        if cached is not None:
            return cached
        body = {"query": query, "start": 1, "page_size": page_size}
        try:
            payload = self._request("POST", "/person/search", body=body)
        except RocketReachError as exc:
            # The docs disagree on the key name for the current employer.
            if "HTTP 400" not in str(exc):
                raise
            query = dict(query)
            query["employer"] = query.pop("current_employer")
            payload = self._request("POST", "/person/search", body={**body, "query": query})
        profiles = payload.get("profiles", []) if isinstance(payload, dict) else (payload or [])
        self._write_cache(key, profiles)
        return profiles

    def cached_lookup(self, rr_id: int | None = None, name: str = "", company: str = ""):
        return self._read_cache(self._lookup_key(rr_id, name, company))

    @staticmethod
    def _lookup_key(rr_id: int | None, name: str, company: str) -> str:
        if rr_id:
            return f"lookup_{int(rr_id)}"
        digest = hashlib.sha1(f"{name.lower()}|{company.lower()}".encode()).hexdigest()[:16]
        return f"lookup_name_{digest}"

    def lookup(self, rr_id: int | None = None, name: str = "", company: str = "") -> tuple[dict, bool]:
        """Contact details for one person. Returns (profile, used_credit)."""
        key = self._lookup_key(rr_id, name, company)
        cached = self._read_cache(key)
        if cached is not None:
            return cached, False
        pending = self._read_cache(key + "_pending")
        used_credit = False
        if pending is not None:
            # Bought on an earlier run but not finished then: only check status.
            profile = pending
        else:
            params: dict = {"lookup_type": "standard"}
            if rr_id:
                params["id"] = int(rr_id)
            elif name and company:
                params["name"] = name
                params["current_employer"] = company
            else:
                raise RocketReachError("A lookup needs a RocketReach id, or a name and a company.")
            profile = self._request("GET", "/person/lookup", params=params) or {}
            used_credit = True
        deadline = time.time() + 90
        while str(profile.get("status", "")).lower() in _PENDING and profile.get("id") and time.time() < deadline:
            time.sleep(5)
            statuses = self._request("GET", "/person/checkStatus", params={"ids": [profile["id"]]}) or []
            if statuses:
                profile = {**profile, **statuses[0]}
        if str(profile.get("status", "")).lower() in _PENDING:
            self._write_cache(key + "_pending", profile)
            return profile, used_credit
        self._cache(key + "_pending").unlink(missing_ok=True)
        self._write_cache(key, profile)
        if profile.get("id") and not rr_id:
            self._write_cache(self._lookup_key(profile["id"], "", ""), profile)
        return profile, used_credit


def best_work_email(profile: dict) -> str:
    """The best professional email. Personal addresses are never used."""
    emails = [item for item in profile.get("emails") or [] if item.get("email")]
    professional = [item for item in emails if (item.get("type") or "").lower() == "professional"]
    for wanted in ("valid", "accept-all", "unknown"):
        for item in professional:
            if (item.get("smtp_valid") or "").lower() == wanted:
                return item["email"]
    return profile.get("recommended_professional_email") or profile.get("current_work_email") or ""

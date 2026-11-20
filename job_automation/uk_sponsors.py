"""UK Home Office register of licensed visa sponsors.

UK listings almost never say whether they sponsor, but every employer that can
sponsor a Skilled Worker visa is on a public register. A UK job whose listing
is silent counts as a known sponsor when its company is on that register.

The register (about 120k employers) is downloaded from gov.uk, cached for a
week, and matched by normalised company name. LinkedIn shows trading names
("Wise") and the register shows legal names ("Wise Payments Limited"), so a
name also matches the start of a register name, but only when it has two or
more words: a one-word prefix ("BlackRock" -> "BlackRock Construction") is too
often a different company.
"""

from __future__ import annotations

import bisect
import csv
import logging
import re
import time
from pathlib import Path
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)

REGISTER_PAGE = "https://www.gov.uk/government/publications/register-of-licensed-sponsors-workers"
CACHE_MAX_AGE_SECONDS = 7 * 24 * 3600
SKILLED_WORKER_ROUTE = "Skilled Worker"

_SUFFIXES = re.compile(
    r"\b(ltd|limited|plc|llp|llc|inc|uk|u k|group|holdings|gmbh|corporation|corp|company|co|the|europe|international|global)\b"
)


def normalize_company(name: str) -> str:
    text = (name or "").lower().replace("&", "and")
    text = re.sub(r"\(.*?\)", " ", text)
    text = re.sub(r"\bt/a\b.*", "", text)
    text = re.sub(r"[^a-z0-9 ]", " ", text)
    text = _SUFFIXES.sub(" ", text)
    return " ".join(text.split())


class UkSponsorRegister:
    def __init__(self, names: dict[str, str]) -> None:
        # normalised name -> legal name as written on the register
        self._exact = names
        self._sorted = sorted(names)
        self._compact = {name.replace(" ", ""): name for name in names}

    def __len__(self) -> int:
        return len(self._exact)

    def legal_name(self, company_name: str) -> str:
        """The register's legal name for this company, or "" when it is not on it."""
        name = normalize_company(company_name)
        if not name:
            return ""
        if name in self._exact:
            return self._exact[name]
        compact = self._compact.get(name.replace(" ", ""))
        if compact:
            return self._exact[compact]
        if len(name.split()) < 2:
            return ""
        index = bisect.bisect_left(self._sorted, name + " ")
        if index < len(self._sorted) and self._sorted[index].startswith(name + " "):
            return self._exact[self._sorted[index]]
        return ""

    def is_sponsor(self, company_name: str) -> bool:
        return bool(self.legal_name(company_name))


def _download(cache_path: Path) -> None:
    headers = {"User-Agent": "job-automation/1.0"}
    with urlopen(Request(REGISTER_PAGE, headers=headers), timeout=30) as response:
        page = response.read().decode("utf-8", "replace")
    match = re.search(r"https://assets\.publishing\.service\.gov\.uk/[^\"']+\.csv", page)
    if not match:
        raise RuntimeError("no CSV link on the register page")
    with urlopen(Request(match.group(0), headers=headers), timeout=120) as response:
        data = response.read()
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = cache_path.with_suffix(".tmp")
    tmp.write_bytes(data)
    tmp.replace(cache_path)


def _read(cache_path: Path) -> dict[str, str]:
    names: dict[str, str] = {}
    with cache_path.open(encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            if SKILLED_WORKER_ROUTE in (row.get("Route") or ""):
                legal = " ".join((row.get("Organisation Name") or "").split())
                name = normalize_company(legal)
                if name:
                    names.setdefault(name, legal)
    return names


_cached: dict[Path, UkSponsorRegister] = {}


def load_register(cache_path: Path) -> UkSponsorRegister:
    """The register, refreshed when the cache is older than a week.

    A failed download falls back to the old cache, and with no cache at all to
    an empty register, so the run continues with listing text alone.
    """
    if cache_path in _cached:
        return _cached[cache_path]
    stale = not cache_path.exists() or time.time() - cache_path.stat().st_mtime > CACHE_MAX_AGE_SECONDS
    if stale:
        try:
            _download(cache_path)
            logger.info("Downloaded UK sponsor register to %s", cache_path)
        except Exception as exc:  # network, gov.uk layout change
            logger.warning("Could not download UK sponsor register: %s", exc)
    names: dict[str, str] = {}
    if cache_path.exists():
        try:
            names = _read(cache_path)
        except Exception as exc:
            logger.warning("Could not read UK sponsor register %s: %s", cache_path, exc)
    register = UkSponsorRegister(names)
    logger.info("UK sponsor register: %s Skilled Worker sponsors", len(register))
    _cached[cache_path] = register
    return register

"""Keep only jobs at companies that operate in more than one country.

A company is classified from three signals, cheapest first:

1. LinkedIn home country. Company page URLs carry the country the company is
   registered in (``sg.linkedin.com/company/quest-global``). When that differs
   from the country the job is in, the company is based abroad and has a
   presence here.
2. Postings in several countries within the same scrape.
3. The AI model, for everything else (a company hiring in its home country can
   still be a multinational, e.g. Siemens in Germany).
"""

from __future__ import annotations

from dataclasses import dataclass, field
import logging
import re
from urllib.parse import urlparse

from job_automation.config import Settings
from job_automation.defaults import COUNTRIES
from job_automation.models import JobListing

logger = logging.getLogger(__name__)

INTERNATIONAL = "international"
LOCAL = "local"
UNKNOWN = "unknown"
VALID_SCOPES = {INTERNATIONAL, LOCAL, UNKNOWN}

SOURCE_LINKEDIN_HOME = "linkedin_home_country"
SOURCE_MULTI_COUNTRY = "postings_in_several_countries"
SOURCE_AI = "ai"

# LinkedIn uses "uk" for the United Kingdom; everything else is the ISO code.
_LINKEDIN_PREFIX_TO_CODE = {"uk": "GB"}

_COUNTRY_NAME_TO_CODE = {
    "austria": "AT",
    "belgium": "BE",
    "bulgaria": "BG",
    "croatia": "HR",
    "cyprus": "CY",
    "czechia": "CZ",
    "czech republic": "CZ",
    "denmark": "DK",
    "estonia": "EE",
    "finland": "FI",
    "france": "FR",
    "germany": "DE",
    "greece": "GR",
    "hungary": "HU",
    "iceland": "IS",
    "ireland": "IE",
    "italy": "IT",
    "latvia": "LV",
    "lithuania": "LT",
    "luxembourg": "LU",
    "malta": "MT",
    "netherlands": "NL",
    "norway": "NO",
    "poland": "PL",
    "portugal": "PT",
    "romania": "RO",
    "serbia": "RS",
    "slovakia": "SK",
    "slovenia": "SI",
    "spain": "ES",
    "sweden": "SE",
    "switzerland": "CH",
    "turkey": "TR",
    "ukraine": "UA",
    "united kingdom": "GB",
    "uk": "GB",
    "england": "GB",
    "scotland": "GB",
    "wales": "GB",
    "northern ireland": "GB",
    "united states": "US",
    "usa": "US",
    "canada": "CA",
    "india": "IN",
    "singapore": "SG",
    "australia": "AU",
    "united arab emirates": "AE",
    "israel": "IL",
}
_COUNTRY_NAME_TO_CODE.update({item["full"].lower(): item["code"].upper() for item in COUNTRIES})
# Longest names first so "northern ireland" wins over "ireland".
_COUNTRY_NAMES_BY_LENGTH = sorted(_COUNTRY_NAME_TO_CODE, key=len, reverse=True)


@dataclass
class CompanyScope:
    company_name: str
    scope: str = UNKNOWN
    source: str = ""
    reason: str = ""
    home_country: str = ""
    job_countries: list[str] = field(default_factory=list)
    job_count: int = 0
    kept: bool = False


def company_key(company_name: str) -> str:
    return re.sub(r"\s+", " ", (company_name or "").strip().lower())


def linkedin_home_country(company_url: str) -> str:
    """Country code from a LinkedIn company URL, or "" when it carries none.

    ``www.linkedin.com`` is used for US companies but also for pages with no
    country set, so it is treated as "no information".
    """
    host = (urlparse((company_url or "").strip()).hostname or "").lower()
    if not host.endswith(".linkedin.com"):
        return ""
    prefix = host[: -len(".linkedin.com")]
    if not re.fullmatch(r"[a-z]{2}", prefix):
        return ""
    return _LINKEDIN_PREFIX_TO_CODE.get(prefix, prefix.upper())


def location_country(job_location: str) -> str:
    """Country code named in a "City, Region, Country" location, or ""."""
    segment = (job_location or "").rsplit(",", 1)[-1].strip().lower()
    if not segment:
        return ""
    if segment in _COUNTRY_NAME_TO_CODE:
        return _COUNTRY_NAME_TO_CODE[segment]
    for name in _COUNTRY_NAMES_BY_LENGTH:
        if re.search(rf"\b{re.escape(name)}\b", segment):
            return _COUNTRY_NAME_TO_CODE[name]
    return ""


class CompanyScopeFilter:
    def __init__(self, settings: Settings, engine=None) -> None:
        self.settings = settings
        self.engine = engine

    def apply(self, jobs: list[JobListing]) -> tuple[list[JobListing], list[CompanyScope]]:
        """Return the jobs at international companies plus the per-company verdicts."""
        scopes = self.classify(jobs)
        allowed = {INTERNATIONAL}
        if self.settings.keep_unknown_company_scope:
            allowed.add(UNKNOWN)

        for scope in scopes.values():
            scope.kept = scope.scope in allowed
        for job in jobs:
            scope = scopes[company_key(job.company_name)]
            job.company_scope = scope.scope
            job.company_scope_reason = scope.reason
        kept = [job for job in jobs if scopes[company_key(job.company_name)].kept]

        counts = {name: 0 for name in VALID_SCOPES}
        for scope in scopes.values():
            counts[scope.scope] += 1
        logger.info(
            "International-company filter kept %s/%s jobs "
            "(%s international, %s local, %s unknown companies; unknown %s)",
            len(kept),
            len(jobs),
            counts[INTERNATIONAL],
            counts[LOCAL],
            counts[UNKNOWN],
            "kept" if self.settings.keep_unknown_company_scope else "dropped",
        )
        report = sorted(scopes.values(), key=lambda item: (item.scope, item.company_name.lower()))
        return kept, report

    def classify(self, jobs: list[JobListing]) -> dict[str, CompanyScope]:
        scopes: dict[str, CompanyScope] = {}
        # Countries a job location names outright. Remote listings often have no
        # location, so the searched country stands in for them only when
        # comparing against the company's home country, never as proof of a
        # second office.
        stated_countries: dict[str, set[str]] = {}
        hiring_countries: dict[str, set[str]] = {}

        for job in jobs:
            key = company_key(job.company_name)
            scope = scopes.setdefault(key, CompanyScope(company_name=job.company_name.strip()))
            scope.job_count += 1
            if not scope.home_country:
                scope.home_country = linkedin_home_country(job.company_url)

            stated = location_country(job.job_location)
            if stated:
                stated_countries.setdefault(key, set()).add(stated)
            hiring = stated or (job.search_country or "").strip().upper()
            if hiring:
                hiring_countries.setdefault(key, set()).add(hiring)

        needs_ai: list[str] = []
        for key, scope in scopes.items():
            scope.job_countries = sorted(hiring_countries.get(key, set()))
            if not key:
                scope.reason = "Listing has no company name."
                continue

            abroad = sorted(
                country for country in scope.job_countries if country != scope.home_country
            )
            if scope.home_country and abroad:
                scope.scope = INTERNATIONAL
                scope.source = SOURCE_LINKEDIN_HOME
                scope.reason = (
                    f"LinkedIn lists the company under {scope.home_country}, "
                    f"and it is hiring in {', '.join(abroad)}."
                )
                continue

            stated = sorted(stated_countries.get(key, set()))
            if len(stated) > 1:
                scope.scope = INTERNATIONAL
                scope.source = SOURCE_MULTI_COUNTRY
                scope.reason = f"Has job postings located in {', '.join(stated)}."
                continue

            needs_ai.append(key)

        self._classify_with_ai(needs_ai, scopes)
        return scopes

    def _classify_with_ai(self, keys: list[str], scopes: dict[str, CompanyScope]) -> None:
        if not keys:
            return
        if self.engine is None or not self.settings.openai_api_key:
            for key in keys:
                scopes[key].reason = (
                    "No evidence of offices abroad in the listing data, and AI "
                    "classification is off."
                )
            return

        logger.info("Asking the AI model about %s companies with no listing evidence", len(keys))
        answers = self.engine.classify_company_scopes(
            [
                {
                    "company_key": key,
                    "company_name": scopes[key].company_name,
                    "linkedin_home_country": scopes[key].home_country,
                    "hiring_in": scopes[key].job_countries,
                }
                for key in keys
            ]
        )
        for key in keys:
            answer = answers.get(key)
            if not answer:
                scopes[key].reason = "AI classification returned no answer for this company."
                continue
            scopes[key].scope = answer["scope"]
            scopes[key].source = SOURCE_AI
            scopes[key].reason = answer["reason"]

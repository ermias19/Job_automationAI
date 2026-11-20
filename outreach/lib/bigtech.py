"""Outreach only goes to big tech companies (the job-automation FAANG list).

The list lives in ../job_automation/faang.py, or FAANG_COMPANIES in the repo
.env. Set BIG_TECH_ONLY=false in outreach/.env to contact any company.
"""

from __future__ import annotations

import sys

from lib.config import ROOT, load_env

REPO_ROOT = ROOT.parent
_companies: list[str] | None = None


def _company_list() -> list[str]:
    global _companies
    if _companies is None:
        if str(REPO_ROOT) not in sys.path:
            sys.path.insert(0, str(REPO_ROOT))
        from job_automation.faang import DEFAULT_FAANG_COMPANIES

        override = load_env(REPO_ROOT / ".env").get("FAANG_COMPANIES", "")
        names = [item.strip() for item in override.split(",") if item.strip()]
        _companies = names or list(DEFAULT_FAANG_COMPANIES)
    return _companies


def is_big_tech(company: str) -> bool:
    from job_automation.faang import is_faang

    return is_faang(company, _company_list())

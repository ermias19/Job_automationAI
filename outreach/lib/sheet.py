"""Read job rows from the job-automation Google Sheet.

Uses the parent repo's settings (.env, service account) and gspread, so run it
with the repo's virtualenv: ../.venv/bin/python outreach.py import-sheet
"""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
ACTIVE_STATUSES = {"applied", "interview"}


def _row_date(row: dict) -> date | None:
    """Applied Date if filled in, else the date the run found the job."""
    for key in ("Applied Date", "Searched At"):
        text = (row.get(key) or "").strip()
        if not text:
            continue
        for parse in (lambda v: datetime.fromisoformat(v).date(),
                      lambda v: datetime.strptime(v, "%d/%m/%Y").date(),
                      lambda v: datetime.strptime(v, "%m/%d/%Y").date()):
            try:
                return parse(text[:10] if "T" in text or len(text) > 10 else text)
            except ValueError:
                continue
    return None


def read_job_rows(include_not_applied: bool = False, min_fit: int = 0, since_days: int = 21) -> list[dict]:
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    try:
        import gspread
    except ImportError as exc:
        raise RuntimeError(
            "import-sheet needs the job-automation virtualenv: ../.venv/bin/python outreach.py import-sheet"
        ) from exc
    from job_automation.config import load_settings  # loads the repo .env itself

    settings = load_settings()
    if not (settings.google_service_account_json and settings.google_sheets_spreadsheet_id):
        raise RuntimeError("GOOGLE_SERVICE_ACCOUNT_JSON / GOOGLE_SHEETS_SPREADSHEET_ID are not set in the repo .env")
    client = gspread.service_account(filename=str(settings.google_service_account_json))
    spreadsheet = client.open_by_key(settings.google_sheets_spreadsheet_id)
    names = [
        settings.google_sheets_worksheet,
        settings.google_sheets_remote_jobs_worksheet,
        settings.google_sheets_faang_jobs_worksheet,
    ]
    rows: list[dict] = []
    for name in names:
        try:
            worksheet = spreadsheet.worksheet(name)
        except gspread.WorksheetNotFound:
            continue
        values = worksheet.get_all_values()
        if not values:
            continue
        headers = values[0]
        for raw in values[1:]:
            row = dict(zip(headers, raw + [""] * (len(headers) - len(raw))))
            company = row.get("Company", "").strip()
            title = row.get("Job Title", "").strip()
            if not company or title.upper().startswith("PHASE"):
                continue
            status = row.get("Application Status", "").strip().lower()
            if status in {"rejected", "accepted"}:
                continue
            if status not in ACTIVE_STATUSES and not include_not_applied:
                continue
            try:
                fit = int(float(row.get("Fit Score") or 0))
            except ValueError:
                fit = 0
            if fit < min_fit:
                continue
            row_date = _row_date(row)
            if since_days and (row_date is None or row_date < date.today() - timedelta(days=since_days)):
                continue
            rows.append(
                {
                    "company": company,
                    "role": title,
                    "job_url": row.get("Apply Link", "").strip(),
                    "location": row.get("Location", "").strip(),
                    "applied": 1 if status in ACTIVE_STATUSES else 0,
                    "sponsorship": row.get("Visa Sponsorship", "").strip(),
                    "priority": fit,
                    "origin": f"sheet:{name}",
                }
            )
    return rows

"""The outreach log: targets (one recruiter for one role), messages, and a blocklist."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS targets (
    id INTEGER PRIMARY KEY,
    company TEXT NOT NULL,
    role TEXT DEFAULT '',
    job_url TEXT DEFAULT '',
    location TEXT DEFAULT '',
    applied INTEGER DEFAULT 0,
    sponsorship TEXT DEFAULT '',
    priority INTEGER DEFAULT 0,
    recruiter_name TEXT DEFAULT '',
    recruiter_title TEXT DEFAULT '',
    email TEXT DEFAULT '',
    email_source TEXT DEFAULT '',
    linkedin TEXT DEFAULT '',
    phone TEXT DEFAULT '',
    phone_published INTEGER DEFAULT 0,
    phone_source TEXT DEFAULT '',
    cv_file TEXT DEFAULT '',
    note TEXT DEFAULT '',
    language TEXT DEFAULT 'en',
    rr_id INTEGER,
    rr_looked_up INTEGER DEFAULT 0,
    origin TEXT DEFAULT '',
    status TEXT DEFAULT 'active',
    email_bounced INTEGER DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY,
    target_id INTEGER NOT NULL REFERENCES targets(id),
    step TEXT NOT NULL,
    channel TEXT NOT NULL,
    subject TEXT DEFAULT '',
    body TEXT NOT NULL,
    status TEXT NOT NULL,
    message_id TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    sent_at TEXT
);
CREATE TABLE IF NOT EXISTS blocklist (
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    reason TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (kind, value)
);
"""

TARGET_FIELDS = [
    "company", "role", "job_url", "location", "applied", "sponsorship", "priority",
    "recruiter_name", "recruiter_title", "email", "email_source", "linkedin", "phone",
    "phone_published", "phone_source", "cv_file", "note", "language", "rr_id", "origin",
]


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def connect(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def norm_email(value: str) -> str:
    return (value or "").strip().lower()


def norm_linkedin(value: str) -> str:
    text = (value or "").strip().lower().split("?")[0].rstrip("/")
    for prefix in ("https://", "http://", "www."):
        if text.startswith(prefix):
            text = text[len(prefix):]
    return text


def norm_phone(value: str) -> str:
    digits = "".join(ch for ch in (value or "") if ch.isdigit())
    return digits


def is_blocked(conn: sqlite3.Connection, target: sqlite3.Row) -> bool:
    checks = [
        ("email", norm_email(target["email"])),
        ("linkedin", norm_linkedin(target["linkedin"])),
        ("phone", norm_phone(target["phone"])),
    ]
    for kind, value in checks:
        if value and conn.execute(
            "SELECT 1 FROM blocklist WHERE kind=? AND value=?", (kind, value)
        ).fetchone():
            return True
    return False


def block_person(conn: sqlite3.Connection, target: sqlite3.Row, reason: str) -> None:
    for kind, value in (
        ("email", norm_email(target["email"])),
        ("linkedin", norm_linkedin(target["linkedin"])),
        ("phone", norm_phone(target["phone"])),
    ):
        if value:
            conn.execute(
                "INSERT OR IGNORE INTO blocklist (kind, value, reason, created_at) VALUES (?,?,?,?)",
                (kind, value, reason, now()),
            )


def find_duplicate(conn: sqlite3.Connection, fields: dict) -> sqlite3.Row | None:
    """An existing target for the same role and the same person (or no person yet)."""
    rows = conn.execute(
        "SELECT * FROM targets WHERE lower(company)=lower(?) AND lower(role)=lower(?)",
        (fields.get("company", ""), fields.get("role", "")),
    ).fetchall()
    email = norm_email(fields.get("email", ""))
    linkedin = norm_linkedin(fields.get("linkedin", ""))
    name = (fields.get("recruiter_name") or "").strip().lower()
    for row in rows:
        if email and norm_email(row["email"]) == email:
            return row
        if linkedin and norm_linkedin(row["linkedin"]) == linkedin:
            return row
        if name and row["recruiter_name"].strip().lower() == name:
            return row
        if not (email or linkedin or name) and not (
            row["email"] or row["linkedin"] or row["recruiter_name"]
        ):
            return row
    return None


def add_target(conn: sqlite3.Connection, fields: dict) -> tuple[int, bool]:
    """Insert a target, or return the existing one. Returns (id, created)."""
    existing = find_duplicate(conn, fields)
    if existing is not None:
        return existing["id"], False
    values = {key: fields.get(key) for key in TARGET_FIELDS if fields.get(key) not in (None, "")}
    values["created_at"] = now()
    columns = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    cursor = conn.execute(f"INSERT INTO targets ({columns}) VALUES ({marks})", list(values.values()))
    return cursor.lastrowid, True


def update_target(conn: sqlite3.Connection, target_id: int, **fields) -> None:
    if not fields:
        return
    sets = ", ".join(f"{key}=?" for key in fields)
    conn.execute(f"UPDATE targets SET {sets} WHERE id=?", [*fields.values(), target_id])


def get_target(conn: sqlite3.Connection, target_id: int) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()


def messages_for(conn: sqlite3.Connection, target_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM messages WHERE target_id=? ORDER BY id", (target_id,)
    ).fetchall()

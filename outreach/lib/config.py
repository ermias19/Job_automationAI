"""Settings from outreach/.env and the sender profile from outreach/profile.json."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key.strip()] = value
    return values


@dataclass
class Config:
    root: Path
    rocketreach_api_key: str
    gmail_address: str
    gmail_app_password: str
    max_lookups_per_run: int
    max_emails_per_run: int
    days_between: int
    max_messages: int
    big_tech_only: bool
    profile: dict

    @property
    def db_path(self) -> Path:
        return self.root / "outreach.db"

    @property
    def cache_dir(self) -> Path:
        return self.root / "cache"

    @property
    def out_dir(self) -> Path:
        return self.root / "out"

    @property
    def templates_dir(self) -> Path:
        return self.root / "templates"


def load_config(root: Path = ROOT) -> Config:
    env = load_env(root / ".env")

    def get(key: str, default: str = "") -> str:
        return os.environ.get(key) or env.get(key) or default

    profile_path = root / "profile.json"
    profile = json.loads(profile_path.read_text(encoding="utf-8")) if profile_path.exists() else {}
    return Config(
        root=root,
        rocketreach_api_key=get("ROCKETREACH_API_KEY"),
        gmail_address=get("GMAIL_ADDRESS"),
        gmail_app_password=get("GMAIL_APP_PASSWORD").replace(" ", ""),
        max_lookups_per_run=int(get("MAX_LOOKUPS_PER_RUN", "3")),
        max_emails_per_run=int(get("MAX_EMAILS_PER_RUN", "10")),
        days_between=int(get("DAYS_BETWEEN_MESSAGES", "7")),
        max_messages=int(get("MAX_MESSAGES_PER_PERSON", "3")),
        big_tech_only=get("BIG_TECH_ONLY", "true").strip().lower() not in {"false", "0", "no"},
        profile=profile,
    )

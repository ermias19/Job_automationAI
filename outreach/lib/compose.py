"""Fill the message templates.

Templates live in templates/<language>/<step>.txt. $placeholders are filled
in; a line that starts with "? " is dropped when any of its placeholders is
empty. Email templates start with "Subject: ...".
"""

from __future__ import annotations

import re
from pathlib import Path
from string import Template

LINKEDIN_NOTE_LIMIT = 200
SPONSOR_QUESTION_VALUES = {"licensed_sponsor", "known_sponsor", "not_mentioned", ""}

_ITALY = re.compile(r"\b(italy|italia)\b", re.IGNORECASE)
_UK = re.compile(r"\b(united kingdom|uk|england|scotland|wales|northern ireland|london|manchester|edinburgh|glasgow|cambridge|oxford|bristol)\b", re.IGNORECASE)

TEXT = {
    "en": {
        "intro_applied": "I applied for the {role} role at {company} and wanted to introduce myself directly.",
        "intro_ask_first": "I'm interested in the {role} role at {company} and have one question before I apply.",
        "intro_plain": "I'm interested in the {role} role at {company}.",
        "sponsor_uk": "Does this role offer UK Skilled Worker visa sponsorship? I'm based in Italy and would need it.",
        "sponsor_other": "Does this role offer visa / work permit sponsorship? I'm based in Italy and would need it.",
        "sponsor_followup": "I'd still be grateful to know whether the role offers visa sponsorship.",
        "footer_rocketreach": 'I found your work address through RocketReach. If you\'d rather not hear from me, reply "no" and I won\'t write again.',
        "footer_plain": 'If you\'d rather not hear from me, reply "no" and I won\'t write again.',
        "the_role": "the role",
        "your_company": "your company",
    },
    "it": {
        "intro_applied": "Mi sono candidato per la posizione di {role} in {company} e volevo presentarmi direttamente.",
        "intro_ask_first": "Sono interessato alla posizione di {role} in {company} e ho una domanda prima di candidarmi.",
        "intro_plain": "Sono interessato alla posizione di {role} in {company}.",
        "sponsor_uk": "La posizione offre la sponsorizzazione del visto UK Skilled Worker? Vivo in Italia e ne avrei bisogno.",
        "sponsor_other": "La posizione offre la sponsorizzazione del visto / permesso di lavoro? Vivo in Italia e ne avrei bisogno.",
        "sponsor_followup": "Mi farebbe comunque piacere sapere se la posizione offre la sponsorizzazione del visto.",
        "footer_rocketreach": 'Ho trovato il suo indirizzo di lavoro tramite RocketReach. Se preferisce non essere contattato, risponda "no" e non le scriverò più.',
        "footer_plain": 'Se preferisce non essere contattato, risponda "no" e non le scriverò più.',
        "the_role": "la posizione",
        "your_company": "la vostra azienda",
    },
}


def in_italy(location: str) -> bool:
    return bool(_ITALY.search(location or ""))


def in_uk(location: str) -> bool:
    return bool(_UK.search(location or ""))


def needs_sponsor_question(target) -> bool:
    if in_italy(target["location"]) or target["sponsorship"] == "not_needed":
        return False
    return (target["sponsorship"] or "") in SPONSOR_QUESTION_VALUES


def context(target, profile: dict) -> dict[str, str]:
    language = target["language"] if target["language"] in TEXT else "en"
    text = TEXT[language]
    role = target["role"] or text["the_role"]
    company = target["company"] or text["your_company"]
    ask = needs_sponsor_question(target)
    if target["applied"]:
        intro = text["intro_applied"]
    elif ask:
        intro = text["intro_ask_first"]
    else:
        intro = text["intro_plain"]
    sponsor_line = ""
    if ask:
        sponsor_line = text["sponsor_uk"] if in_uk(target["location"]) else text["sponsor_other"]
    name = (target["recruiter_name"] or "").strip()
    my_name = profile.get("name", "")
    from_rocketreach = (target["email_source"] or "").lower() == "rocketreach"
    return {
        "first_name": name.split()[0] if name else ("there" if language == "en" else ""),
        "recruiter_name": name,
        "company": company,
        "role": role,
        "job_url": target["job_url"] or "",
        "note": (target["note"] or "").strip(),
        "intro_line": intro.format(role=role, company=company),
        "intro_inline": _lower_first(intro.format(role=role, company=company)) if language == "it" else intro.format(role=role, company=company),
        "sponsor_line": sponsor_line,
        "sponsor_followup": text["sponsor_followup"] if ask else "",
        "footer_line": text["footer_rocketreach"] if from_rocketreach else text["footer_plain"],
        "phone_source": target["phone_source"] or "",
        "pitch": profile.get(f"pitch_{language}") or profile.get("pitch_en", ""),
        "pitch_short": profile.get(f"pitch_short_{language}") or profile.get("pitch_short_en", ""),
        "availability": profile.get(f"availability_{language}", ""),
        "my_name": my_name,
        "my_first_name": my_name.split()[0] if my_name else "",
        "my_email": profile.get("email", ""),
        "my_phone": profile.get("phone", ""),
        "my_linkedin": profile.get("linkedin", ""),
    }


def _lower_first(text: str) -> str:
    return text[:1].lower() + text[1:]


def _placeholders(line: str) -> list[str]:
    names = []
    for match in Template.pattern.finditer(line):
        name = match.group("named") or match.group("braced")
        if name:
            names.append(name)
    return names


def render(templates_dir: Path, language: str, step: str, values: dict[str, str]) -> tuple[str, str]:
    """Returns (subject, body). Subject is "" for non-email templates."""
    path = templates_dir / language / f"{step}.txt"
    if not path.exists():
        path = templates_dir / "en" / f"{step}.txt"
    lines = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("? "):
            if any(not values.get(name) for name in _placeholders(line)):
                continue
            line = line[2:]
        lines.append(Template(line).safe_substitute(values))
    subject = ""
    if lines and lines[0].startswith("Subject:"):
        subject = lines.pop(0)[len("Subject:"):].strip()
    body = "\n".join(lines).strip()
    body = re.sub(r"\n{3,}", "\n\n", body)
    body = re.sub(r"[ \t]+\n", "\n", body)
    body = re.sub(r" +([,.])", r"\1", body)
    return subject, body + "\n"


def linkedin_note(templates_dir: Path, language: str, values: dict[str, str]) -> str:
    """The connection note, kept under LinkedIn's 200-character limit."""
    for step in ("linkedin_note", "linkedin_note_short"):
        _, note = render(templates_dir, language, step, values)
        note = " ".join(note.split())
        if len(note) <= LINKEDIN_NOTE_LIMIT:
            return note
    return note[: LINKEDIN_NOTE_LIMIT - 1].rstrip() + "…"

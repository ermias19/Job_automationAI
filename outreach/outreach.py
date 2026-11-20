#!/usr/bin/env python3
"""Recruiter outreach: find recruiters, draft short messages, keep a log.

Run `python outreach.py --help`. See README.md in this folder.
"""

from __future__ import annotations

import argparse
import csv
import html
import json
import sys
import urllib.parse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from lib import compose, db, gmail
from lib.bigtech import is_big_tech
from lib.config import Config, load_config

STEPS = ["email_first", "linkedin", "email_followup", "whatsapp"]
CHANNEL = {"email_first": "email", "email_followup": "email", "linkedin": "linkedin", "whatsapp": "whatsapp"}
SAME_PERSON_DAYS = 30


# --------------------------------------------------------------------------
# helpers

def yes(value) -> int:
    return 1 if str(value or "").strip().lower() in {"yes", "y", "true", "1", "si", "sì"} else 0


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def country_for_search(location: str) -> str:
    """RocketReach geo filter from a sheet location such as "London, England, UK"."""
    text = (location or "").strip()
    if not text or "remote" in text.lower():
        return ""
    last = text.split(",")[-1].strip()
    aliases = {"UK": "United Kingdom", "England": "United Kingdom", "US": "United States", "USA": "United States"}
    return aliases.get(last, last)


def open_db(cfg: Config):
    return db.connect(cfg.db_path)


def channel_available(conn, target, step: str) -> bool:
    channel = CHANNEL[step]
    if channel == "email":
        return bool(target["email"]) and not target["email_bounced"]
    if channel == "linkedin":
        return bool(target["linkedin"])
    # WhatsApp only to a number the recruiter published themselves.
    return bool(target["phone"]) and bool(target["phone_published"])


def next_action(conn, cfg: Config, target) -> dict:
    """What happens next for this person: a step and when, or why nothing."""
    if target["status"] != "active":
        return {"step": None, "reason": target["status"]}
    if not allowed_company(cfg, target["company"]):
        return {"step": None, "reason": NOT_BIG_TECH}
    if db.is_blocked(conn, target):
        return {"step": None, "reason": "blocked (opted out)"}
    if not (target["recruiter_name"] or target["email"] or target["linkedin"]):
        return {"step": None, "reason": f"needs recruiter: python outreach.py find --target {target['id']}"}
    messages = db.messages_for(conn, target["id"])
    drafts = [m for m in messages if m["status"] == "draft"]
    if drafts:
        return {"step": None, "reason": f"waiting: mark {target['id']} sent (or skip) for the {drafts[0]['channel']} draft"}
    sent = [m for m in messages if m["status"] == "sent"]
    if len(sent) >= cfg.max_messages:
        return {"step": None, "reason": f"done: {len(sent)} messages sent"}
    finished = {m["step"] for m in messages if m["status"] in {"sent", "skipped"}}
    sent_steps = {m["step"] for m in sent}
    for step in STEPS:
        if step in finished or not channel_available(conn, target, step):
            continue
        if step == "email_followup" and "email_first" not in sent_steps:
            continue
        due = utcnow()
        if sent:
            last = max(db.parse_time(m["sent_at"]) for m in sent)
            due = max(due, last + timedelta(days=cfg.days_between))
        return {"step": step, "due": due}
    if not (target["email"] or target["linkedin"]):
        return {"step": None, "reason": f"needs contact: python outreach.py enrich (target {target['id']})"}
    return {"step": None, "reason": "done: no channels left"}


def same_person_busy(conn, target) -> str:
    """Another target for the same person that was contacted recently, if any."""
    email = db.norm_email(target["email"])
    linkedin = db.norm_linkedin(target["linkedin"])
    cutoff = utcnow() - timedelta(days=SAME_PERSON_DAYS)
    for other in conn.execute("SELECT * FROM targets WHERE id != ?", (target["id"],)):
        same = (email and db.norm_email(other["email"]) == email) or (
            linkedin and db.norm_linkedin(other["linkedin"]) == linkedin
        )
        if not same:
            continue
        if other["status"] in {"replied", "opted_out"}:
            return f"same person is {other['status']} on #{other['id']}"
        for message in db.messages_for(conn, other["id"]):
            if message["status"] == "draft":
                return f"same person has a pending draft on #{other['id']}"
            sent_at = db.parse_time(message["sent_at"])
            if message["status"] == "sent" and sent_at and sent_at > cutoff:
                return f"same person was messaged on #{other['id']} in the last {SAME_PERSON_DAYS} days"
    return ""


def allowed_company(cfg: Config, company: str) -> bool:
    """With BIG_TECH_ONLY on (the default), only big tech companies are contacted."""
    return not cfg.big_tech_only or is_big_tech(company)


NOT_BIG_TECH = "not big tech (BIG_TECH_ONLY=true)"


def label(target) -> str:
    who = target["recruiter_name"] or target["email"] or "(no recruiter yet)"
    return f"#{target['id']} {who} | {target['company']} | {target['role']}"


# --------------------------------------------------------------------------
# commands

def cmd_account(cfg: Config, args) -> None:
    from lib.rocketreach import RocketReach

    info = RocketReach(cfg.rocketreach_api_key, cfg.cache_dir).account()
    print(f"RocketReach account: {info.get('first_name', '')} {info.get('last_name', '')} ({info.get('state', '')})")
    for credit in info.get("credit_usage") or []:
        print(f"  credits {credit.get('credit_type')}: {credit.get('remaining')} left of {credit.get('allocated')}")
    for limit in info.get("rate_limits") or []:
        print(f"  limit {limit.get('action')} per {limit.get('duration')}: {limit.get('remaining')}/{limit.get('limit')}")


def _target_from_csv(row: dict) -> dict:
    get = lambda key: (row.get(key) or "").strip()
    email = get("recruiter_email")
    return {
        "company": get("company"),
        "role": get("role"),
        "job_url": get("job_url"),
        "location": get("location"),
        "applied": yes(get("applied")),
        "sponsorship": get("sponsorship"),
        "priority": int(get("priority") or 0),
        "recruiter_name": get("recruiter_name"),
        "recruiter_title": get("recruiter_title"),
        "email": email,
        "email_source": get("email_source") or ("csv" if email else ""),
        "linkedin": get("recruiter_linkedin"),
        "phone": get("recruiter_phone"),
        "phone_published": yes(get("phone_published")),
        "phone_source": get("phone_source"),
        "cv_file": get("cv_file"),
        "note": get("note"),
        "language": get("language").lower() or "en",
        "origin": "csv",
    }


def cmd_import(cfg: Config, args) -> None:
    conn = open_db(cfg)
    created = 0
    with open(args.csv, newline="", encoding="utf-8-sig") as handle:
        for line, row in enumerate(csv.DictReader(handle), start=2):
            fields = _target_from_csv(row)
            if not fields["company"]:
                print(f"  line {line}: no company, skipped")
                continue
            if not allowed_company(cfg, fields["company"]):
                print(f"  line {line}: {fields['company']} is {NOT_BIG_TECH}, skipped")
                continue
            if fields["phone"] and fields["phone_published"] and not fields["phone_source"]:
                print(f"  line {line}: phone_published=yes but no phone_source; WhatsApp stays off")
                fields["phone_published"] = 0
            target_id, new = db.add_target(conn, fields)
            created += new
            print(f"  {'added' if new else 'exists'} #{target_id} {fields['company']} | {fields['role']}")
    conn.commit()
    print(f"{created} new targets")


def cmd_import_sheet(cfg: Config, args) -> None:
    from lib.sheet import read_job_rows

    rows = read_job_rows(include_not_applied=args.not_applied, min_fit=args.min_fit, since_days=args.since_days)
    conn = open_db(cfg)
    created = 0
    skipped = 0
    for fields in rows:
        if not allowed_company(cfg, fields["company"]):
            skipped += 1
            continue
        if args.only_possible_sponsor and not compose.needs_sponsor_question(fields):
            continue
        fields["language"] = args.language
        target_id, new = db.add_target(conn, fields)
        created += new
        if new:
            print(f"  added #{target_id} {fields['company']} | {fields['role']} | fit {fields['priority']} | {fields['sponsorship'] or '-'}")
    conn.commit()
    print(f"{created} new targets from {len(rows)} sheet rows. Next: python outreach.py plan")
    print("Rows marked Rejected are skipped, so keep Application Status up to date in the sheet.")
    if skipped:
        print(f"{skipped} rows skipped: company is {NOT_BIG_TECH}.")


def cmd_find(cfg: Config, args) -> None:
    from lib.rocketreach import RocketReach

    conn = open_db(cfg)
    base = None
    if args.target:
        base = db.get_target(conn, args.target)
        if base is None:
            sys.exit(f"No target #{args.target}")
    company = args.company or (base["company"] if base else "")
    if not company:
        sys.exit("Give --company or --target")
    if not allowed_company(cfg, company):
        sys.exit(f"{company} is {NOT_BIG_TECH}. Edit the list in job_automation/faang.py, or FAANG_COMPANIES in the repo .env.")
    location = args.location if args.location is not None else country_for_search(base["location"] if base else "")
    rr = RocketReach(cfg.rocketreach_api_key, cfg.cache_dir)
    profiles = rr.search(company, location=location)
    if not profiles:
        hint = " Try again with --location ''." if location else ""
        print(f"No recruiter profiles found at {company}{' in ' + location if location else ''}.{hint}")
        return
    print(f"Recruiter profiles at {company}{' in ' + location if location else ''} (search results are cached):")
    for number, profile in enumerate(profiles, start=1):
        print(f"  {number}. {profile.get('name', '')} | {profile.get('current_title', '')} | "
              f"{profile.get('location', '')} | {profile.get('linkedin_url', '') or '-'}")
    if not args.add:
        print("Add people with: --add 1,3 (no credit is used until `enrich`)")
        return
    picks = [int(part) for part in args.add.split(",") if part.strip()]
    for index, pick in enumerate(picks):
        if not 1 <= pick <= len(profiles):
            print(f"  {pick}: not in the list, skipped")
            continue
        profile = profiles[pick - 1]
        person = {
            "recruiter_name": profile.get("name", ""),
            "recruiter_title": profile.get("current_title", ""),
            "linkedin": profile.get("linkedin_url", "") or "",
            "rr_id": profile.get("id"),
        }
        if base is not None and index == 0 and not (base["recruiter_name"] or base["email"] or base["linkedin"]):
            db.update_target(conn, base["id"], **person)
            print(f"  #{base['id']} now {person['recruiter_name']}")
            continue
        fields = {
            "company": company,
            "role": args.role or (base["role"] if base else ""),
            "job_url": base["job_url"] if base else "",
            "location": base["location"] if base else (args.location or ""),
            "applied": 1 if args.applied else (base["applied"] if base else 0),
            "sponsorship": base["sponsorship"] if base else "",
            "priority": base["priority"] if base else 0,
            "language": args.language or (base["language"] if base else "en"),
            "origin": "rocketreach",
            **person,
        }
        target_id, new = db.add_target(conn, fields)
        print(f"  {'added' if new else 'exists'} #{target_id} {person['recruiter_name']}")
    conn.commit()
    print("Next: python outreach.py enrich")


def cmd_enrich(cfg: Config, args) -> None:
    from lib.rocketreach import RocketReach, RocketReachError, best_work_email

    conn = open_db(cfg)
    rr = RocketReach(cfg.rocketreach_api_key, cfg.cache_dir)
    rows = conn.execute(
        "SELECT * FROM targets WHERE status='active' AND email='' AND rr_looked_up=0 "
        "AND (rr_id IS NOT NULL OR recruiter_name != '') ORDER BY priority DESC, id"
    ).fetchall()
    if not rows:
        print("Nobody to look up.")
        return
    credits = 0
    for target in rows:
        if db.is_blocked(conn, target) or not allowed_company(cfg, target["company"]):
            continue
        cached = rr.cached_lookup(target["rr_id"], target["recruiter_name"], target["company"])
        if cached is None and credits >= cfg.max_lookups_per_run:
            print(f"Stopped at MAX_LOOKUPS_PER_RUN={cfg.max_lookups_per_run}. Run enrich again tomorrow.")
            break
        try:
            profile, used = rr.lookup(target["rr_id"], target["recruiter_name"], target["company"])
        except RocketReachError as exc:
            print(f"  {label(target)}: {exc}")
            if "credits" in str(exc) or "API key" in str(exc):
                break
            continue
        credits += used
        status = str(profile.get("status", "")).lower()
        if status not in {"complete", "failed", ""}:
            print(f"  {label(target)}: RocketReach still processing ({status}); run enrich again later")
            continue
        email = best_work_email(profile)
        updates = {"rr_looked_up": 1, "rr_id": profile.get("id") or target["rr_id"]}
        if email:
            updates.update(email=email, email_source="rocketreach")
        if not target["linkedin"] and profile.get("linkedin_url"):
            updates["linkedin"] = profile["linkedin_url"]
        # Phone numbers from a data tool are not stored: WhatsApp is only for
        # numbers the recruiter published.
        db.update_target(conn, target["id"], **updates)
        conn.commit()
        print(f"  {label(target)}: {email or 'no work email'}{' (credit used)' if used else ' (cached)'}")
    print(f"{credits} lookup credit(s) used this run")


def cmd_plan(cfg: Config, args) -> None:
    conn = open_db(cfg)
    rows = conn.execute("SELECT * FROM targets ORDER BY status='active' DESC, priority DESC, id").fetchall()
    if not rows:
        print("No targets yet. Start with import, import-sheet or find.")
        return
    for target in rows:
        action = next_action(conn, cfg, target)
        today = utcnow()
        if action["step"]:
            when = "today" if action["due"] <= today else action["due"].date().isoformat()
            busy = same_person_busy(conn, target)
            what = f"{action['step']} {when}" + (f" (held: {busy})" if busy else "")
        else:
            what = action["reason"]
        print(f"{label(target)}\n    -> {what}")


def _cv_path(cfg: Config, target) -> Path | None:
    raw = target["cv_file"] or cfg.profile.get("default_cv", "")
    if not raw:
        return None
    path = Path(raw).expanduser()
    return path if path.is_absolute() else (cfg.root / path)


def _write_manual_files(cfg: Config, conn) -> list[Path]:
    """Rewrite today's LinkedIn and WhatsApp files with every pending draft."""
    folder = cfg.out_dir / date.today().isoformat()
    written = []
    linkedin = conn.execute(
        "SELECT m.*, t.recruiter_name, t.company, t.role, t.linkedin FROM messages m JOIN targets t ON t.id=m.target_id "
        "WHERE m.status='draft' AND m.channel='linkedin' ORDER BY m.id"
    ).fetchall()
    whatsapp = conn.execute(
        "SELECT m.*, t.recruiter_name, t.company, t.role, t.phone FROM messages m JOIN targets t ON t.id=m.target_id "
        "WHERE m.status='draft' AND m.channel='whatsapp' ORDER BY m.id"
    ).fetchall()
    pending_emails = conn.execute(
        "SELECT m.*, t.email FROM messages m JOIN targets t ON t.id=m.target_id "
        "WHERE m.status='draft' AND m.channel='email' ORDER BY m.id"
    ).fetchall()
    if pending_emails:
        folder.mkdir(parents=True, exist_ok=True)
        items = []
        for message in pending_emails:
            target = db.get_target(conn, message["target_id"])
            cv = _cv_path(cfg, target) if message["step"] == "email_first" else None
            first = conn.execute(
                "SELECT subject FROM messages WHERE target_id=? AND step='email_first' AND status='sent'",
                (message["target_id"],),
            ).fetchone()
            items.append({
                "target": message["target_id"],
                "step": message["step"],
                "to": message["email"],
                "subject": message["subject"],
                "body": message["body"],
                "attachment": str(cv) if cv else "",
                "reply_to_subject": first["subject"] if message["step"] == "email_followup" and first else "",
            })
        path = folder / "emails.json"
        path.write_text(json.dumps(items, indent=2, ensure_ascii=False), encoding="utf-8")
        written.append(path)
    if linkedin:
        folder.mkdir(parents=True, exist_ok=True)
        parts = ["# LinkedIn drafts\n", "Send the connection note first. After they accept, send the message. "
                 "Then run `python outreach.py mark <#> sent --channel linkedin`.\n"]
        for message in linkedin:
            parts.append(f"\n## #{message['target_id']} {message['recruiter_name']} ({message['company']}, {message['role']})\n")
            parts.append(f"Profile: {message['linkedin']}\n\n{message['body']}\n")
        path = folder / "linkedin.md"
        path.write_text("".join(parts), encoding="utf-8")
        written.append(path)
    if whatsapp:
        folder.mkdir(parents=True, exist_ok=True)
        items = []
        for message in whatsapp:
            digits = db.norm_phone(message["phone"])
            link = f"https://wa.me/{digits}?text={urllib.parse.quote(message['body'])}"
            items.append(
                f"<li><b>#{message['target_id']} {html.escape(message['recruiter_name'])}</b> "
                f"({html.escape(message['company'])}, {html.escape(message['role'])})<br>"
                f"<pre>{html.escape(message['body'])}</pre><a href=\"{html.escape(link)}\">Open in WhatsApp</a></li>"
            )
        path = folder / "whatsapp.html"
        path.write_text(
            "<!doctype html><meta charset=utf-8><title>WhatsApp drafts</title>"
            "<style>body{font-family:sans-serif;max-width:720px;margin:2em auto;padding:0 16px}pre{white-space:pre-wrap}</style>"
            "<h1>WhatsApp drafts</h1><p>Press send yourself, then run <code>python outreach.py mark &lt;#&gt; sent --channel whatsapp</code>.</p>"
            f"<ul>{''.join(items)}</ul>",
            encoding="utf-8",
        )
        written.append(path)
    return written


def cmd_run(cfg: Config, args) -> None:
    if not cfg.profile.get("name"):
        sys.exit("Fill in outreach/profile.json first (at least name and email).")
    conn = open_db(cfg)
    targets = conn.execute("SELECT * FROM targets WHERE status='active' ORDER BY priority DESC, id").fetchall()
    mode = args.email_mode or ("draft" if cfg.gmail_app_password else "claude")
    emails = 0
    made = 0
    for target in targets:
        action = next_action(conn, cfg, target)
        step = action["step"]
        if not step or action["due"] > utcnow():
            continue
        busy = same_person_busy(conn, target)
        if busy:
            print(f"  {label(target)}: held, {busy}")
            continue
        channel = CHANNEL[step]
        if channel == "email" and emails >= cfg.max_emails_per_run:
            continue
        language = target["language"] or "en"
        values = compose.context(target, cfg.profile)
        message_id = ""
        subject = ""
        if channel == "email":
            subject, body = compose.render(cfg.templates_dir, language, step, values)
            reply_to = ""
            if step == "email_followup":
                first = conn.execute(
                    "SELECT * FROM messages WHERE target_id=? AND step='email_first' AND status='sent'",
                    (target["id"],),
                ).fetchone()
                if first is not None:
                    subject = f"Re: {first['subject']}"
                    reply_to = first["message_id"]
            attachment = _cv_path(cfg, target) if step == "email_first" else None
            if args.dry_run:
                print(f"\n=== {label(target)} | {step} to {target['email']}"
                      f"{' | CV ' + attachment.name if attachment else ''}\nSubject: {subject}\n\n{body}")
                emails += 1
                continue
            if mode == "claude":
                emails += 1
            else:
              try:
                email = gmail.build(cfg.gmail_address, cfg.profile.get("name", ""), target["email"],
                                    subject, body, attachment, reply_to)
                if mode == "send":
                    gmail.send(cfg.gmail_address, cfg.gmail_app_password, email)
                else:
                    gmail.save_draft(cfg.gmail_address, cfg.gmail_app_password, email)
              except gmail.GmailError as exc:
                sys.exit(f"Stopped: {exc}")
              message_id = email["Message-ID"]
              emails += 1
        elif channel == "linkedin":
            note = compose.linkedin_note(cfg.templates_dir, language, values)
            _, follow_up = compose.render(cfg.templates_dir, language, "linkedin_message", values)
            body = f"Connection note ({len(note)} characters):\n\n{note}\n\nMessage after they accept:\n\n{follow_up}"
            if args.dry_run:
                print(f"\n=== {label(target)} | linkedin {target['linkedin']}\n{body}")
                continue
        else:
            _, body = compose.render(cfg.templates_dir, language, "whatsapp", values)
            if args.dry_run:
                print(f"\n=== {label(target)} | whatsapp {target['phone']}\n{body}")
                continue
        sent_now = channel == "email" and mode == "send"
        conn.execute(
            "INSERT INTO messages (target_id, step, channel, subject, body, status, message_id, created_at, sent_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (target["id"], step, channel, subject, body, "sent" if sent_now else "draft",
             message_id, db.now(), db.now() if sent_now else None),
        )
        conn.commit()
        made += 1
        where = "sent" if sent_now else (
            "out/ folder" if channel != "email" else ("emails.json" if mode == "claude" else "Gmail Drafts")
        )
        print(f"  {label(target)}: {step} -> {where}")
    if args.dry_run:
        print("\nDry run: nothing was saved.")
        return
    for path in _write_manual_files(cfg, conn):
        print(f"  wrote {path}")
    print(f"{made} message(s) created. After sending a draft yourself: python outreach.py mark <#> sent")
    if mode == "claude":
        print("Emails are in out/<date>/emails.json. Ask Claude to put them in your Gmail Drafts.")


def cmd_mark(cfg: Config, args) -> None:
    conn = open_db(cfg)
    target = db.get_target(conn, args.target)
    if target is None:
        sys.exit(f"No target #{args.target}")
    channel_filter = " AND channel=?" if args.channel else ""
    params = [target["id"]] + ([args.channel] if args.channel else [])
    drafts = conn.execute(
        f"SELECT * FROM messages WHERE target_id=? AND status='draft'{channel_filter}", params
    ).fetchall()
    state = args.state
    if state in {"sent", "skip"}:
        if not drafts:
            sys.exit(f"#{target['id']} has no pending {args.channel or ''} draft")
        new_status = "sent" if state == "sent" else "skipped"
        for message in drafts:
            conn.execute(
                "UPDATE messages SET status=?, sent_at=? WHERE id=?",
                (new_status, db.now() if new_status == "sent" else None, message["id"]),
            )
        print(f"#{target['id']}: {len(drafts)} draft(s) marked {new_status}")
    elif state in {"replied", "opted-out"}:
        conn.execute("UPDATE messages SET status='skipped' WHERE target_id=? AND status='draft'", (target["id"],))
        db.update_target(conn, target["id"], status="replied" if state == "replied" else "opted_out")
        if state == "opted-out":
            db.block_person(conn, target, reason=f"opted out on #{target['id']}")
            print(f"#{target['id']}: opted out. Their email, phone and LinkedIn are blocked for good.")
        else:
            print(f"#{target['id']}: replied. All follow-ups stopped.")
        if drafts:
            print("  Delete any unsent Gmail draft for them by hand.")
    elif state == "bounced":
        conn.execute(
            "UPDATE messages SET status='skipped' WHERE target_id=? AND status='draft' AND channel='email'",
            (target["id"],),
        )
        db.update_target(conn, target["id"], email_bounced=1)
        print(f"#{target['id']}: email turned off; LinkedIn/WhatsApp steps stay.")
    conn.commit()


def cmd_status(cfg: Config, args) -> None:
    conn = open_db(cfg)
    by_status = conn.execute("SELECT status, count(*) n FROM targets GROUP BY status").fetchall()
    by_message = conn.execute("SELECT channel, status, count(*) n FROM messages GROUP BY channel, status").fetchall()
    print("Targets: " + (", ".join(f"{row['status']} {row['n']}" for row in by_status) or "none"))
    print("Messages: " + (", ".join(f"{row['channel']} {row['status']} {row['n']}" for row in by_message) or "none"))
    rows = conn.execute(
        "SELECT t.id, t.company, t.role, t.recruiter_name, t.email, t.status AS target_status, "
        "m.step, m.channel, m.status AS message_status, m.created_at, m.sent_at "
        "FROM targets t LEFT JOIN messages m ON m.target_id=t.id ORDER BY t.id, m.id"
    ).fetchall()
    path = cfg.root / "outreach-log.csv"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(rows[0].keys() if rows else ["id"])
        for row in rows:
            writer.writerow(list(row))
    print(f"Wrote {path}")


def cmd_show(cfg: Config, args) -> None:
    conn = open_db(cfg)
    target = db.get_target(conn, args.target)
    if target is None:
        sys.exit(f"No target #{args.target}")
    for key in target.keys():
        if target[key] not in (None, ""):
            print(f"{key:16} {target[key]}")
    action = next_action(conn, cfg, target)
    print(f"{'next':16} {action['step'] or action['reason']}")
    for message in db.messages_for(conn, target["id"]):
        print(f"\n--- {message['step']} ({message['channel']}) {message['status']} "
              f"created {message['created_at']} sent {message['sent_at'] or '-'}")
        if message["subject"]:
            print(f"Subject: {message['subject']}")
        print(message["body"])


# --------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Recruiter outreach with a log.")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("account", help="Check the RocketReach key and credits (no lookup used).")

    p = sub.add_parser("import", help="Add recruiters from a CSV (see targets.example.csv).")
    p.add_argument("csv")

    p = sub.add_parser("import-sheet", help="Add jobs from the job-automation Google Sheet.")
    p.add_argument("--not-applied", action="store_true", help="Also rows with no Application Status yet.")
    p.add_argument("--only-possible-sponsor", action="store_true",
                   help="Only rows where sponsorship is possible but not confirmed (ask before applying).")
    p.add_argument("--min-fit", type=int, default=0)
    p.add_argument("--since-days", type=int, default=21,
                   help="Only jobs applied to (or found) in the last N days; 0 = all. Default 21.")
    p.add_argument("--language", default="en", choices=["en", "it"])

    p = sub.add_parser("find", help="Search RocketReach for recruiters at a company.")
    p.add_argument("--target", type=int, help="Use the company/role/location of this target.")
    p.add_argument("--company")
    p.add_argument("--location", help="Country or city; '' searches everywhere.")
    p.add_argument("--role", default="")
    p.add_argument("--applied", action="store_true")
    p.add_argument("--language", choices=["en", "it"])
    p.add_argument("--add", help="Numbers from the list to add, e.g. 1,3")

    sub.add_parser("enrich", help="Look up work emails (uses RocketReach credits, max per run).")
    sub.add_parser("plan", help="Show the next step for each person.")

    p = sub.add_parser("run", help="Create today's messages.")
    p.add_argument("--dry-run", action="store_true", help="Print messages, save nothing.")
    p.add_argument("--email-mode", choices=["claude", "draft", "send"],
                   help="claude: write out/<date>/emails.json for Claude to put in Gmail Drafts via the "
                        "Gmail connector (default when no GMAIL_APP_PASSWORD). draft: Gmail Drafts over IMAP. "
                        "send: send at once over SMTP.")

    p = sub.add_parser("mark", help="Record what happened.")
    p.add_argument("target", type=int)
    p.add_argument("state", choices=["sent", "replied", "opted-out", "bounced", "skip"])
    p.add_argument("--channel", choices=["email", "linkedin", "whatsapp"])

    sub.add_parser("status", help="Overview, and write outreach-log.csv.")
    p = sub.add_parser("show", help="One person and every message.")
    p.add_argument("target", type=int)
    return parser


COMMANDS = {
    "account": cmd_account,
    "import": cmd_import,
    "import-sheet": cmd_import_sheet,
    "find": cmd_find,
    "enrich": cmd_enrich,
    "plan": cmd_plan,
    "run": cmd_run,
    "mark": cmd_mark,
    "status": cmd_status,
    "show": cmd_show,
}


def main() -> None:
    args = build_parser().parse_args()
    cfg = load_config()
    try:
        COMMANDS[args.command](cfg, args)
    except RuntimeError as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    main()

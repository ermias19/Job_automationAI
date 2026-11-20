"""Gmail drafts (IMAP) and sending (SMTP) with an app password."""

from __future__ import annotations

import imaplib
import mimetypes
import re
import smtplib
import time
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from pathlib import Path


class GmailError(RuntimeError):
    pass


def build(sender: str, sender_name: str, to: str, subject: str, body: str,
          attachment: Path | None = None, reply_to_id: str = "") -> EmailMessage:
    message = EmailMessage()
    message["From"] = f"{sender_name} <{sender}>" if sender_name else sender
    message["To"] = to
    message["Subject"] = subject
    message["Date"] = formatdate(localtime=True)
    message["Message-ID"] = make_msgid(domain=sender.split("@")[-1] or None)
    if reply_to_id:
        message["In-Reply-To"] = reply_to_id
        message["References"] = reply_to_id
    message.set_content(body)
    if attachment:
        if not attachment.exists():
            raise GmailError(f"CV file not found: {attachment}")
        kind, _ = mimetypes.guess_type(attachment.name)
        maintype, subtype = (kind or "application/octet-stream").split("/", 1)
        message.add_attachment(
            attachment.read_bytes(), maintype=maintype, subtype=subtype, filename=attachment.name
        )
    return message


def _drafts_folder(imap: imaplib.IMAP4_SSL) -> str:
    status, folders = imap.list()
    if status == "OK":
        for raw in folders or []:
            line = raw.decode(errors="replace") if isinstance(raw, bytes) else str(raw)
            if "\\Drafts" in line:
                match = re.search(r'\) "[^"]*" (.+)$', line)
                if match:
                    return match.group(1)
    return '"[Gmail]/Drafts"'


def save_draft(address: str, app_password: str, message: EmailMessage) -> None:
    if not (address and app_password):
        raise GmailError("Set GMAIL_ADDRESS and GMAIL_APP_PASSWORD in outreach/.env")
    try:
        with imaplib.IMAP4_SSL("imap.gmail.com") as imap:
            imap.login(address, app_password)
            folder = _drafts_folder(imap)
            status, detail = imap.append(
                folder, "\\Draft", imaplib.Time2Internaldate(time.time()), message.as_bytes()
            )
            if status != "OK":
                raise GmailError(f"Gmail refused the draft: {detail}")
    except imaplib.IMAP4.error as exc:
        raise GmailError(f"Gmail login or draft failed: {exc}") from exc


def send(address: str, app_password: str, message: EmailMessage) -> None:
    if not (address and app_password):
        raise GmailError("Set GMAIL_ADDRESS and GMAIL_APP_PASSWORD in outreach/.env")
    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as smtp:
            smtp.login(address, app_password)
            smtp.send_message(message)
    except smtplib.SMTPException as exc:
        raise GmailError(f"Gmail send failed: {exc}") from exc

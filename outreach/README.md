# Recruiter outreach

A small Python tool that finds recruiters on RocketReach, writes short messages, and keeps a log so nobody gets the same message twice. The core needs Python 3.10+ and nothing else. `import-sheet` also needs the job-automation virtualenv (`../.venv`), because it reads the Google Sheet.

**Big tech only.** It contacts recruiters only at big tech companies: the list in `../job_automation/faang.py`, taken from your LinkedIn company filter (FAANG and other big tech, AI labs, fintech scale-ups and large banks), the same list that fills the `faang-jobs` sheet. `import`, `import-sheet`, `find`, `enrich` and `run` skip every other company. Set `BIG_TECH_ONLY=false` in `.env` to lift this.

## What it does on each channel

| Channel | What the script does | Why |
|---|---|---|
| Email | Puts the email in your Gmail Drafts (through Claude's Gmail connector, or itself with an app password), or sends it if you ask (`--email-mode send`). CV attached to the first email; the follow-up is a reply in the same thread. | Normal, professional, and every email has an opt-out line. |
| LinkedIn | Writes a connection note (200 characters max) and a message for after they accept, with the profile link, to `out/<date>/linkedin.md`. **You** paste and send. | LinkedIn bans accounts that use automation. |
| WhatsApp | Writes a `wa.me` click-to-chat link to `out/<date>/whatsapp.html`. **You** press send. | Only when the recruiter published the number themselves (`phone_published=yes` with a `phone_source`). Numbers from RocketReach are never stored. |

Order for each recruiter: email, then LinkedIn, then one email follow-up, then WhatsApp (only if one of the others was not possible). There are 7 days between messages and at most 3 messages in total. Everything stops after a reply or an opt-out, and an opt-out blocks that email, phone and LinkedIn for good, on every role. The same person is not messaged for a second role within 30 days.

## Privacy (GDPR)

- When the email address came from RocketReach, the first line of the footer says so: "I found your work address through RocketReach." GDPR (Article 14) requires telling people where you got their data. Every email also says how to opt out.
- Only professional email addresses are used. Personal addresses from RocketReach are ignored.
- `.env`, `profile.json`, `outreach.db`, `outreach-log.csv`, `cache/` and `out/` are in the repo `.gitignore`. Do not put them on GitHub.

## Visa sponsorship question

For a job outside Italy where sponsorship is possible but not confirmed (the sheet's `Visa Sponsorship` is `licensed_sponsor`, `known_sponsor`, `not_mentioned` or empty), the first email and the LinkedIn message ask it directly: "Does this role offer UK Skilled Worker visa sponsorship? I'm based in Italy and would need it." (or visa / work permit outside the UK). If you have not applied yet, the email opens with "I have one question before I apply", so you can ask before spending time on the application.

## Setup (once)

1. Fill in `.env` (copied from `.env.example`): `ROCKETREACH_API_KEY`. Gmail has two options:
   - **Through Claude (default, no password):** leave `GMAIL_APP_PASSWORD` empty. `run` writes the emails to `out/<date>/emails.json`; ask Claude ("put today's outreach emails in my Gmail drafts") and it creates the drafts, CV attached, with the Gmail connector.
   - **On its own:** set `GMAIL_ADDRESS` (the address on your CV) and a Gmail **app password** (Google Account > Security > 2-Step Verification > App passwords). `run` then puts drafts in Gmail itself (`--email-mode draft`) or sends (`--email-mode send`).
2. Open `profile.json` and fill in `email`, `phone` and `linkedin`. `default_cv` points at the CV from the repo `.env`. Fill `availability_en` / `availability_it` only once you have settled your real start date. Empty lines are left out of the messages.
3. Check that the key works (this does not use a lookup):
   ```
   python outreach.py account
   ```

## Daily use

```
# 1. Add jobs/recruiters
../.venv/bin/python outreach.py import-sheet                     # rows marked Applied/Interview, last 21 days
../.venv/bin/python outreach.py import-sheet --not-applied --only-possible-sponsor --min-fit 80
                                                                 # ask about sponsorship before applying
python outreach.py import targets.csv                            # or a CSV (copy targets.example.csv)

# 2. Find the recruiter for a job (search returns no contacts; results are cached)
python outreach.py find --target 12                              # list recruiters at that company
python outreach.py find --target 12 --add 1,3                    # attach #1 to the job, add #3 as a second person
python outreach.py find --company "Example Srl" --location Italy --role "Python Developer" --applied --add 1

# 3. Get work emails. Uses RocketReach lookups: max 3 per run (MAX_LOOKUPS_PER_RUN),
#    highest Fit Score first. A person is never looked up twice; answers are cached in cache/.
python outreach.py enrich

# 4. See what is next for each person, then create today's messages
python outreach.py plan
python outreach.py run --dry-run          # look first, saves nothing
python outreach.py run                    # emails to Gmail Drafts, LinkedIn/WhatsApp to out/<date>/

# 5. After you send a draft yourself, or something happens, record it
python outreach.py mark 4 sent            # all drafts for #4 were sent
python outreach.py mark 4 sent --channel linkedin
python outreach.py mark 4 replied         # stops all follow-ups
python outreach.py mark 4 opted-out       # blocks their email/phone/LinkedIn for good
python outreach.py mark 4 bounced         # email off, other channels stay
python outreach.py mark 4 skip            # drop this draft, move to the next channel

python outreach.py status                 # overview + outreach-log.csv
python outreach.py show 4                 # one person and every message
```

A draft that is not marked `sent` blocks the next step for that person, so the log always matches what really went out. With `--email-mode send` the email is sent at once and logged as sent.

**Keep the sheet's Application Status current.** `import-sheet` skips rows marked Rejected or Accepted, but a rejected job still marked Applied would get a recruiter email.

## targets.csv columns

`company, role, job_url, location, applied (yes/no), recruiter_name, recruiter_title, recruiter_email, email_source, recruiter_linkedin, recruiter_phone, phone_published (yes/no), phone_source, cv_file, note, language (en/it), priority, sponsorship`

- `note`: one true sentence on why you fit, in your own words. It goes into the first email as written. Leave it empty if you have nothing specific.
- `email_source`: where the address came from. `rocketreach` adds the RocketReach line to the footer.
- `phone_source`: where the number came from, for example "the job post". It is said in the WhatsApp message. Without it, WhatsApp stays off.
- `cv_file`: path to a tailored PDF. If empty, `default_cv` in `profile.json` is used.
- `priority`: higher is looked up and messaged first (the sheet import uses Fit Score).
- `language`: `it` writes in Italian. Use it only if you are comfortable continuing the conversation in Italian.

## Changing the wording

Templates are in `templates/en/` and `templates/it/`. `$placeholders` are filled in. A line that starts with `? ` is dropped when one of its placeholders is empty. Email templates start with `Subject:`. The fixed sentences (intro, sponsorship question, opt-out footer) are in `lib/compose.py`, and your pitch is in `profile.json`.

## Files

- `outreach.db` is the log (SQLite). `outreach-log.csv` is a readable copy made by `status`.
- `cache/` holds the raw RocketReach answers, so a repeat never costs a credit.
- `out/<date>/` holds the LinkedIn and WhatsApp drafts to send by hand.

# Job Automation AI

Local LinkedIn-focused job-search automation for Ermias:

- high-concurrency LinkedIn job scraping across your target roles and European markets
- OpenAI-based fit scoring
- local CSV and Excel reports for each run
- Google Sheets export
- optional email summaries
- optional FastAPI scraper server for n8n Cloud

## What this replaces

This project is the local alternative to the earlier n8n + Bright Data flow. It keeps the high-performance scraping idea, but removes the paid Bright Data dependency and the brittle workflow JSON issues. The default configuration is now LinkedIn-only.

## Project layout

- `main.py`: run the scraper only or the full automation pipeline
- `main.py phd-run`: run PhD automation (multi-source university discovery -> professor leads -> application-link discovery -> AI matching -> tailored artifacts -> sheet export)
- `scheduler.py`: daily scheduled run
- `job_scraper_server.py`: exposes `/health` and `/scrape` for n8n Cloud if you still want that path
- `job_automation/`: core package
- `job_automation/reports/job_automation.py`: job-automation report module (rows + headers)
- `job_automation/reports/phd_roles.py`: PhD-role research report module (rows + headers)
- `job_automation/university_scraper.py`: multi-source university collector (EURAXESS, FindAPhD, ScholarshipDB, fallback; optional seed-file support)
- `job_automation/professor_finder.py`: professor lead discovery from university names
- `job_automation/application_link_finder.py`: real application/admissions URL finder (web crawl + optional OpenAI ranking)
- `job_automation/phd_pipeline.py`: end-to-end PhD workflow
- `job_automation/phd_email_automation.py`: optional outreach email sender
- `profiles/candidate_profile.md`: edit this to improve AI matching quality
- `apps_script/Code.gs`: optional Apps Script sink for Google Sheets

## Setup

1. Create a virtual environment and install dependencies.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Install a local LaTeX compiler (used to produce `resume.pdf` from generated `resume.txt`):

```bash
brew install --cask mactex-no-gui
```

2. Copy the environment file and fill in your values.

```bash
cp .env.example .env
```

3. Edit `profiles/candidate_profile.md` with your real background, stack, and role priorities.

4. Set at least:

- `OPENAI_API_KEY`
- `RESUME_PDF_PATH`

5. For Google Sheets, choose one export path:

- Service account:
  - create a Google Cloud service account
  - enable Google Sheets API
  - enable Google Drive API (required for resume upload links)
  - download the JSON key
  - set `GOOGLE_SERVICE_ACCOUNT_JSON`
  - share the target spreadsheet with the service-account email
- Apps Script:
  - create or open an Apps Script project
  - paste `apps_script/Code.gs`
  - deploy it as a web app
  - set `GOOGLE_APPS_SCRIPT_WEBAPP_URL`
  - set `GOOGLE_SHEETS_SPREADSHEET_ID`

Optional sheet names:

- `GOOGLE_SHEETS_WORKSHEET` (default: `Jobs`)
- `GOOGLE_SHEETS_REMOTE_JOBS_WORKSHEET` (default: `remote-jobs`)
- `GOOGLE_SHEETS_PHD_REPORT_WORKSHEET` (default: `phd-research-report`)
- `GOOGLE_DRIVE_UPLOAD_ENABLED` (default: `true`, uploads the generated resume artifact (`resume.pdf` when available, otherwise `resume.txt`) and writes Drive links into `Resume Path`)
- `GOOGLE_DRIVE_UPLOAD_MAX_WORKERS` (default: `4`, uploads resume/email artifacts in parallel)
- `GOOGLE_DRIVE_ROOT_FOLDER_ID` (optional existing Drive folder ID; if empty, pipeline creates/uses `GOOGLE_DRIVE_ROOT_FOLDER_NAME`)
- `GOOGLE_DRIVE_ROOT_FOLDER_NAME` (default: `JobAutomationAI-PhD-Applications`)
- `GOOGLE_DRIVE_PUBLIC_LINKS` (default: `true`, tries to set `anyone with link` read access)
- `GOOGLE_DRIVE_OAUTH_CLIENT_SECRET_JSON` (optional; if set, Drive uploader can fall back to user OAuth when service-account uploads fail with storage quota limits)
- `GOOGLE_DRIVE_OAUTH_TOKEN_JSON` (optional token cache path, default `credentials/google-drive-oauth-token.json`)

PhD pipeline settings:

- `PHD_UNIVERSITY_SOURCE_ORDER` (default: `euraxess,findaphd,scholarshipdb,fallback`)
- `PHD_UNIVERSITY_SEED_FILE` (default: `profiles/phd_universities_seed.csv`)
- `PHD_FINDAPHD_URL` (default: `https://www.findaphd.com/phds/computer-science/`)
- `PHD_SCHOLARSHIPDB_URL` (default: `https://scholarshipdb.net/PhD-scholarships/Computer-Science`)
- `PHD_EURAXESS_API_URL` (default: `https://euraxess.ec.europa.eu/jobs/search`)
- `PHD_MAX_UNIVERSITIES`
- `PHD_PROFESSORS_PER_UNIVERSITY`
- `PHD_RESOLVE_APPLICATION_LINKS` (default: `true`)
- `PHD_APPLICATION_LINK_MAX_SEED_PAGES` (default: `6`)
- `PHD_APPLICATION_LINK_MAX_CANDIDATES` (default: `40`)
- `PHD_LINK_FINDER_MAX_WORKERS` (default: `8`, parallel workers for application-link resolution)
- `PHD_LINK_REQUEST_TIMEOUT_SECONDS` (default: `12`, per-request read timeout)
- `PHD_LINK_EARLY_CUTOFF_SCORE` (default: `20`, stop crawling extra seed pages once a strong application link is found)
- `PHD_MINIMUM_FIT_SCORE` (default: `50`; only leads with `fit_score > 50` are kept)
- `PHD_TECH_FIELD_KEYWORDS` (comma-separated; only leads matching these technical areas are kept)
- `PHD_SUBJECT_KEYWORDS`
- `PHD_SEND_EMAILS` (set `true` to send outreach emails to leads that include an email address)

By default, the pipeline uses EURAXESS / FindAPhD / ScholarshipDB sources, then a built-in fallback list.

Note: the Apps Script ID you pasted earlier is not a spreadsheet ID. The spreadsheet ID is the value between `/d/` and `/edit` in the Google Sheets URL.

## Usage

Run the full pipeline:

```bash
python3 main.py run
```

Run for another candidate (their own sheet, CV, titles and countries):

```bash
python3 main.py --profile eyasu run
```

`--profile <name>` loads `profiles/<name>.env` on top of `.env`, so the secrets stay in `.env` and the profile file holds the per-person values. Besides the usual settings, a profile sets:

- `CANDIDATE_NAME`, `CANDIDATE_LOCATION` (used in the AI prompt and recruiter messages)
- `CANDIDATE_BRIEF_PATH`: who the candidate is and which roles fit, inserted into the AI fit prompt (without it, Ermias's brief is used)
- `WORK_AUTHORIZED_COUNTRIES` (default `IT`): countries where no visa sponsorship is needed
- `GOOGLE_SHEETS_SPREADSHEET_ID` and `OUTPUT_DIR`, so each person's results stay separate

Run without OpenAI calls:

```bash
python3 main.py run --no-ai
```

Run only the scraper:

```bash
python3 main.py scrape --pretty
```

Run AI recommendation on an existing scrape result:

```bash
python3 main.py recommend --input outputs/<run_id>/raw_jobs.json
```

Or use the heuristic path only:

```bash
python3 main.py recommend --input outputs/<run_id>/raw_jobs.json --no-ai
```

Run the PhD pipeline:

```bash
python3 main.py phd-run
```

Heuristic-only PhD run:

```bash
python3 main.py phd-run --no-ai
```

For LinkedIn, start with a very small test matrix in `.env` because LinkedIn rate-limits aggressively:

```env
JOB_TITLES=Software Engineer
MAX_SEARCH_TARGETS=3
SCRAPER_MAX_WORKERS=1
SCRAPER_BATCH_PAUSE_SECONDS=10
LINKEDIN_FETCH_DESCRIPTION=false
```

Then expand gradually once you confirm your IP is not immediately returning `429`.

Searches are interleaved across countries, so a `MAX_SEARCH_TARGETS` below the full list (countries x job titles, doubled when `INCLUDE_REMOTE=true`) still covers every country, with fewer job titles each. The `MAX_JOBS_FOR_AI` scoring budget is shared across countries the same way.

To target only specific countries, set `SEARCH_COUNTRY_CODES`:

```env
SEARCH_COUNTRY_CODES=DE
```

To expand one country into multiple city targets, set `COUNTRY_CITIES` using `COUNTRY=City A|City B` pairs separated by `;`:

```env
SEARCH_COUNTRY_CODES=DE
COUNTRY_CITIES=DE=Berlin|Munich|Hamburg|Frankfurt
```

To give one country its own job-title list, set `COUNTRY_JOB_TITLES` using `COUNTRY=Role A|Role B` pairs separated by `;`:

```env
JOB_TITLES=Software Engineer,Backend Developer
SEARCH_COUNTRY_CODES=DE
COUNTRY_CITIES=DE=Berlin|Munich|Hamburg|Frankfurt
COUNTRY_JOB_TITLES=DE=Backend Developer|Cloud Engineer|DevOps Engineer
```

In that example, only Germany is searched, Germany expands to four city targets, and Germany uses the country-specific role list instead of the global `JOB_TITLES`.

### International companies only

By default the pipeline keeps only jobs at companies that operate in more than one country, and drops companies that exist in a single country (for example a firm with offices only in Germany). The filter runs after scraping and before fit scoring, so the `MAX_JOBS_FOR_AI` budget is spent on eligible companies.

A company counts as international when any of these holds:

1. Its LinkedIn page is registered in a different country from the job. `sg.linkedin.com/company/quest-global` hiring in Florence is a Singapore-based company with an Italian office.
2. The same scrape contains its postings in two or more countries.
3. The OpenAI model can name offices in at least two countries. This covers companies hiring in their home country, such as Siemens in Germany.

Companies the model does not recognise are marked `unknown` and dropped. With `--no-ai` or no `OPENAI_API_KEY`, only rules 1 and 2 apply, so every company hiring in its home country is `unknown`.

```env
INTERNATIONAL_COMPANIES_ONLY=true
KEEP_UNKNOWN_COMPANY_SCOPE=false
COMPANY_SCOPE_BATCH_SIZE=25
```

- `INTERNATIONAL_COMPANIES_ONLY=false` turns the filter off.
- `KEEP_UNKNOWN_COMPANY_SCOPE=true` keeps `unknown` companies and drops only those confirmed `local`.
- `COMPANY_SCOPE_BATCH_SIZE` is the number of companies sent to the model per request.

### Visa sponsorship

The candidate has the right to work in Italy, so roles located in Italy need no sponsorship. Every other role needs the employer to sponsor a visa or work permit. The country comes from the job's stated location, falling back to the search country.

Each scored job gets a `Visa Sponsorship` column in the sheet:

- `not_needed`: the role is in Italy.
- `offered`: the listing says it sponsors visas or work permits, or supports relocation with a visa.
- `not_offered`: the listing says sponsorship is unavailable, or demands an existing right to work, EU citizenship, or a valid permit. These roles are dropped (`AI Fit` is `No`, decision `skip`) whatever the technical fit.
- `not_mentioned`: the listing says nothing either way. These roles are dropped by default (see below).
- `known_sponsor`: the listing says nothing, but the company is on the big tech list (they sponsor routinely). Kept.
- `licensed_sponsor`: the job is in the UK, the listing says nothing, and the company is on the Home Office [register of licensed sponsors](https://www.gov.uk/government/publications/register-of-licensed-sponsors-workers) (Skilled Worker route). Kept, but a licence means the company *may* sponsor, not that it will for this role.

Two more columns help with the roles that are possible but not confirmed:

- `Sponsorship Check`: confirmed, possible, no, or not needed, with the reason. For `licensed_sponsor` it gives the company's legal name on the register, and warns when the company is a recruitment agency (its licence covers its own staff, not the client's).
- `Recruiter Message`: a short question to send the recruiter before applying, asking whether the role offers (UK Skilled Worker) visa sponsorship.

The verdict combines a keyword check on the listing text with the OpenAI answer; the listing's own wording wins. The keyword check also runs with `--no-ai`.

```env
REQUIRE_VISA_SPONSORSHIP_OFFER=true
```

- `true` (the default) drops `not_mentioned` roles outside Italy, so only Italy roles, roles that state sponsorship, and FAANG roles survive. All countries are searched by default for this reason.
- `false` keeps `not_mentioned` roles too.
- Jobs the visa rule would drop are removed before scoring, so `MAX_JOBS_FOR_AI` is spent only on jobs that can still match.
- `UK_SPONSOR_REGISTER=true` (the default) marks UK companies on the register `licensed_sponsor`. It downloads the UK register (about 120k employers) to `outputs/_cache/` and refreshes it weekly. LinkedIn shows trading names and the register legal names, so a company name also matches the start of a register name when it has two or more words. Some sponsors still go unmatched (for example Deliveroo, registered as Roofoods Ltd). A recruitment agency on the register sponsors its own staff, not necessarily the client's.
- Sponsorship language is only visible when the description is fetched, so set `LINKEDIN_FETCH_DESCRIPTION=true`; without it almost every non-Italy, non-FAANG role is dropped.

### Seniority and language

The AI judges the level against the CV (years of real experience, not the title alone) and skips roles that clearly need more, such as Staff, Principal, Lead or VP. It writes the languages the listing asks for into `Language Requirement` and skips roles that require a language the candidate profile does not have.

### Big tech sheet and big tech searches

"Big tech" is the candidate's own LinkedIn company filter: 83 LinkedIn company IDs covering FAANG and other big tech, AI labs, fintech scale-ups and large banks (`BIG_TECH_LINKEDIN_COMPANY_IDS` and the names in `DEFAULT_FAANG_COMPANIES`, both in `job_automation/faang.py`).

- **Searches:** every run starts with searches filtered to those company IDs, one per title in `BIG_TECH_SEARCH_TITLES` (default `Software Engineer,Backend Engineer`) and location in `BIG_TECH_SEARCH_LOCATIONS` (default `European Union,United Kingdom`), up to `BIG_TECH_RESULTS_PER_SEARCH` (default 50) each. They run in addition to `MAX_SEARCH_TARGETS`. `BIG_TECH_SEARCH=false` turns them off.
- **Sheet:** a job goes to `GOOGLE_SHEETS_FAANG_JOBS_WORKSHEET` (default `faang-jobs`), remote or not, when it came from those searches or its company name is on the list. Names match as whole words; ordinary words (Meta, Apple, Wise, Block, Bolt, Snap, Plaid, Citi, Mistral, Uber) must be the whole company name. 17 of the IDs had no open jobs when the list was made, so their names are unknown; the ID searches still find their jobs.
- **Visa:** a big tech listing that says nothing about visas counts as `known_sponsor` (possible, ask the recruiter).
- **Outreach:** the `outreach/` tool contacts recruiters only at companies on the name list.
- Override with `FAANG_COMPANIES` (names) and `BIG_TECH_LINKEDIN_COMPANY_IDS` (IDs) in `.env`, comma-separated.

### Application tracker columns

The job sheets carry these columns at the end:

- Filled in by hand when you apply: `Salary Answer`, `Start Date Answer`, `Referral`, `Applied Date`, `Reply Date`.
- Formulas: `Days to Reply` (`Reply Date` minus `Applied Date`) and `Prior Company Applications`. The second one counts the rows on all three job sheets (`Jobs`, `remote-jobs`, `faang-jobs`) for the same company whose `Application Status` is set, not counting the row itself.
- The whole row turns **yellow** when you have applied to that company 1-3 times already, and **red** when more than 3. Company names must match exactly (case is ignored).

The formulas and colors are set up by the service-account export, which also backfills them on existing rows. The Apps Script export writes the formulas on new rows, but redeploy `apps_script/Code.gs` to pick up the new default headers.


Each run writes `company_scope.json` with the verdict, the evidence, and a `kept` flag for every company, so you can see why a company was dropped.

Run the daily scheduler:

```bash
python3 scheduler.py
```

Run the scraper API for n8n Cloud:

```bash
python3 job_scraper_server.py
```

## Outputs

Each run creates a folder under `outputs/<run_id>/` with:

- `raw_jobs.json`
- `company_scope.json` (when the international-company filter is on)
- `matched_jobs.csv`
- `matched_remote_jobs.csv`
- `phd_research_report.csv`
- `run_summary.json`

The job pipeline (`run`, `recommend`) no longer generates tailored resumes, cover letters, or email intros. `phd-run` still writes them under `phd_applications/<university-role>/` (`resume.txt`, `resume.tex`, `resume.pdf` if `pdflatex` is installed, `cover_letter.txt`, `email_intro.txt`).

## Performance notes

The scraper keeps the parallel design, but LinkedIn-specific defaults are intentionally throttled:

- batched `ThreadPoolExecutor` execution instead of one 144-request burst
- randomized per-request jitter
- pause between batches to reduce `429` responses
- thread-safe dedup removes duplicate postings
- the pipeline limits OpenAI scoring to the best candidate jobs instead of sending every raw result
- `phd-run` application tailoring is also concurrent, with a lower worker count to avoid API throttling

## Caveats

- `python-jobspy` can be sensitive to site-side changes. This project defaults to `JOB_SITES=linkedin`.
- LinkedIn guest scraping is rate-limited. A 144-search run from one IP will often fail if you try to do it too fast. The defaults now bias toward reliability over raw speed.
- Email delivery requires SMTP credentials. Gmail usually requires an App Password, not your regular account password.
- The tailored outputs from `phd-run` are text drafts and generated PDF files. Review before submission.

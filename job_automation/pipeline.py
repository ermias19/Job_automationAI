from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
import json
import logging
from pathlib import Path
import re

from job_automation import visa
from job_automation.ai import OpenAIOrHeuristicEngine
from job_automation.company_scope import CompanyScopeFilter
from job_automation.config import Settings, round_robin
from job_automation.emailer import Emailer
from job_automation.models import JobListing, MatchResult
from job_automation.resume import load_candidate_background
from job_automation.scraper import JobScraper
from job_automation.sheets import SheetExporter

logger = logging.getLogger(__name__)


class AutomationPipeline:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def run(self) -> dict:
        started_at = datetime.now().astimezone()
        run_id = started_at.strftime("%Y%m%d-%H%M%S")
        output_dir = self.settings.output_dir / run_id
        output_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Starting pipeline run %s", run_id)

        scraper = JobScraper(self.settings)
        scraped_jobs = scraper.scrape_listings()
        logger.info("Scraper returned %s jobs", len(scraped_jobs))
        self._write_json(output_dir / "raw_jobs.json", [asdict(job) for job in scraped_jobs])
        return self._process_jobs(scraped_jobs, run_id, output_dir, started_at)

    def run_from_file(self, input_path: Path) -> dict:
        started_at = datetime.now().astimezone()
        run_id = started_at.strftime("%Y%m%d-%H%M%S") + "-recommend"
        output_dir = self.settings.output_dir / run_id
        output_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Starting recommendation-only run %s from %s", run_id, input_path)

        payload = json.loads(input_path.read_text(encoding="utf-8"))
        items = payload["jobs"] if isinstance(payload, dict) and "jobs" in payload else payload
        scraped_jobs = [JobListing(**self._normalize_job_item(item)) for item in items]
        self._write_json(output_dir / "raw_jobs.json", [asdict(job) for job in scraped_jobs])
        return self._process_jobs(scraped_jobs, run_id, output_dir, started_at)

    def _process_jobs(self, scraped_jobs, run_id: str, output_dir: Path, started_at) -> dict:
        background = load_candidate_background(self.settings)
        logger.info("Loaded candidate background")

        weekly_jobs = self._filter_recent_jobs(scraped_jobs)
        engine = OpenAIOrHeuristicEngine(self.settings, background)
        eligible_jobs = self._filter_international_companies(weekly_jobs, engine, output_dir)
        visa_ok_jobs = self._filter_visa(eligible_jobs, engine)
        jobs_for_ai = self._rank_jobs(visa_ok_jobs)[: self.settings.max_jobs_for_ai]
        logger.info("Selected %s jobs for evaluation", len(jobs_for_ai))
        assessments = engine.evaluate_jobs(jobs_for_ai)
        logger.info("Completed fit evaluation for %s jobs", len(assessments))

        matches = [
            MatchResult(job=job, assessment=assessments[job.dedupe_key()])
            for job in jobs_for_ai
            if job.dedupe_key() in assessments
            and assessments[job.dedupe_key()].ai_fit
        ]
        matches.sort(key=lambda item: item.assessment.fit_score, reverse=True)
        logger.info("Kept %s matches after scoring", len(matches))

        searched_at = started_at.isoformat()
        exporter = SheetExporter(self.settings)
        export_info = exporter.export(run_id, searched_at, matches, output_dir)
        logger.info("Export finished via %s", export_info["remote_status"])

        scope_note = (
            f"{len(eligible_jobs)} at international companies, "
            if self.settings.international_companies_only
            else ""
        )
        summary = (
            f"Run {run_id}: scraped {len(scraped_jobs)} jobs, {scope_note}"
            f"evaluated {len(jobs_for_ai)}, kept {len(matches)} matches."
        )
        email_sent = Emailer(self.settings).send_summary(run_id, matches, summary)
        logger.info("Email sent: %s", email_sent)

        result = {
            "run_id": run_id,
            "searched_at": searched_at,
            "scraped_jobs": len(scraped_jobs),
            "international_companies_only": self.settings.international_companies_only,
            "jobs_after_company_filter": len(eligible_jobs),
            "evaluated_jobs": len(jobs_for_ai),
            "matches": len(matches),
            "csv_path": export_info["csv_path"],
            "xlsx_path": export_info.get("xlsx_path", ""),
            "remote_jobs_csv_path": export_info.get("remote_jobs_csv_path", ""),
            "remote_jobs_xlsx_path": export_info.get("remote_jobs_xlsx_path", ""),
            "faang_jobs_csv_path": export_info.get("faang_jobs_csv_path", ""),
            "faang_jobs_xlsx_path": export_info.get("faang_jobs_xlsx_path", ""),
            "phd_report_csv_path": export_info.get("phd_report_csv_path", ""),
            "phd_report_xlsx_path": export_info.get("phd_report_xlsx_path", ""),
            "remote_export": export_info["remote_status"],
            "jobs_remote_export": export_info.get("jobs_remote_status", ""),
            "remote_jobs_remote_export": export_info.get("remote_jobs_remote_status", ""),
            "faang_jobs_remote_export": export_info.get("faang_jobs_remote_status", ""),
            "email_sent": email_sent,
            "summary": summary,
            "output_dir": str(output_dir),
        }
        self._write_json(output_dir / "run_summary.json", result)
        logger.info("Pipeline run %s complete", run_id)
        return result

    @staticmethod
    def _rank_jobs(jobs):
        """Order jobs for scoring, taking one country, then one search title, at a time in turn.

        Only the first ``max_jobs_for_ai`` are scored, so a plain sort would
        hand the whole budget to whichever country has the most listings. Within
        a country the search titles take turns too, and each title keeps
        LinkedIn's relevance order (sorting by company name used to spend the
        whole budget on companies starting with A and B).
        """
        priority = {"linkedin": 0, "glassdoor": 1, "indeed": 2}
        # sorted() is stable, so jobs with equal keys keep the scraper's order.
        ranked = sorted(
            jobs,
            key=lambda job: (
                priority.get(job.source_site.lower(), 10),
                0 if job.job_description_formatted else 1,
            ),
        )
        by_country: dict[str, dict[str, list]] = {}
        for job in ranked:
            country = by_country.setdefault((job.search_country or "").upper(), {})
            country.setdefault((job.search_title or "").lower(), []).append(job)
        return round_robin(
            [round_robin(list(by_country[country].values())) for country in sorted(by_country)]
        )

    def _filter_visa(self, jobs: list[JobListing], engine: OpenAIOrHeuristicEngine) -> list[JobListing]:
        """Drop jobs the visa rule would veto anyway, before they use scoring budget."""
        check = engine._known_sponsor()
        require = self.settings.require_visa_sponsorship_offer
        kept = [job for job in jobs if visa.worth_scoring(job, require, check)]
        counts: dict[str, int] = {}
        for job in kept:
            value = visa.resolve_sponsorship(job, "", check)
            counts[value] = counts.get(value, 0) + 1
        logger.info(
            "Visa filter kept %s/%s jobs before scoring (%s)",
            len(kept),
            len(jobs),
            ", ".join(f"{key} {value}" for key, value in sorted(counts.items())),
        )
        return kept

    def _filter_international_companies(
        self,
        jobs: list[JobListing],
        engine: OpenAIOrHeuristicEngine,
        output_dir: Path,
    ) -> list[JobListing]:
        if not self.settings.international_companies_only:
            return jobs

        kept, report = CompanyScopeFilter(self.settings, engine).apply(jobs)
        self._write_json(output_dir / "company_scope.json", [asdict(item) for item in report])
        return kept

    def _filter_recent_jobs(self, jobs: list[JobListing]) -> list[JobListing]:
        max_hours = max(1, int(self.settings.hours_old))
        kept: list[JobListing] = []
        unknown_age: list[JobListing] = []

        for job in jobs:
            age_hours = self._posted_text_to_hours(job.job_posted_time)
            if age_hours is None:
                unknown_age.append(job)
                continue
            if age_hours <= max_hours:
                kept.append(job)

        if kept:
            logger.info(
                "Weekly recency filter kept %s/%s jobs (<= %s hours)",
                len(kept),
                len(jobs),
                max_hours,
            )
            return kept + unknown_age

        # If parsing fails for all or source data is sparse, avoid dropping everything.
        logger.info(
            "Weekly recency filter could not keep any explicit jobs; using unfiltered set (%s jobs)",
            len(jobs),
        )
        return jobs

    @staticmethod
    def _posted_text_to_hours(value: str) -> float | None:
        text = (value or "").strip().lower()
        if not text:
            return None
        if any(token in text for token in ("just now", "today", "moments ago")):
            return 0.0

        match = re.search(
            r"(?P<num>\d+(?:\.\d+)?)\s*(?P<unit>minute|minutes|min|hour|hours|hr|hrs|day|days|week|weeks)",
            text,
        )
        if not match:
            return None

        amount = float(match.group("num"))
        unit = match.group("unit")
        if unit.startswith(("minute", "min")):
            return amount / 60.0
        if unit.startswith(("hour", "hr")):
            return amount
        if unit.startswith("day"):
            return amount * 24.0
        if unit.startswith("week"):
            return amount * 24.0 * 7.0
        return None

    @staticmethod
    def _normalize_job_item(item: dict) -> dict:
        normalized = dict(item)
        normalized["job_title"] = AutomationPipeline._clean_text(normalized.get("job_title", ""))
        normalized["company_name"] = AutomationPipeline._clean_text(normalized.get("company_name", ""))
        normalized["job_location"] = AutomationPipeline._clean_text(normalized.get("job_location", ""))
        normalized["job_employment_type"] = AutomationPipeline._clean_text(normalized.get("job_employment_type", ""))
        normalized["job_seniority_level"] = AutomationPipeline._clean_text(normalized.get("job_seniority_level", ""))
        normalized["job_base_pay_range"] = AutomationPipeline._clean_text(normalized.get("job_base_pay_range", ""))
        normalized["job_num_applicants"] = AutomationPipeline._clean_text(normalized.get("job_num_applicants", ""))
        normalized["job_posted_time"] = AutomationPipeline._clean_text(normalized.get("job_posted_time", ""))
        normalized["company_url"] = AutomationPipeline._clean_text(normalized.get("company_url", ""))
        normalized["job_summary"] = AutomationPipeline._clean_text(normalized.get("job_summary", ""))
        normalized["job_description_formatted"] = AutomationPipeline._clean_text(normalized.get("job_description_formatted", ""))
        normalized["source_site"] = AutomationPipeline._clean_text(normalized.get("source_site", ""))
        normalized.setdefault("raw", {})
        return normalized

    @staticmethod
    def _clean_text(value) -> str:
        text = str(value).strip()
        if text.lower() in {"none", "nan", "nat"}:
            return ""
        return text

    @staticmethod
    def _write_json(path: Path, payload) -> None:
        path.write_text(
            json.dumps(payload, indent=2, ensure_ascii=True, default=str),
            encoding="utf-8",
        )

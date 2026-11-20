from __future__ import annotations

from job_automation.models import MatchResult


JOB_AUTOMATION_HEADERS = [
    "Job Title",
    "Company",
    "Application Status",
    "Location",
    "Employment Type",
    "Seniority",
    "Salary Range",
    "Applicants",
    "Posted",
    "Apply Link",
    "Company URL",
    "Job Summary",
    "AI Fit",
    "Fit Score",
    "Recommendation",
    "Decision",
    "Reasoning",
    "Missing Skills",
    "Candidate Highlights",
    "Resume Focus",
    "Source Site",
    "Search Title",
    "Search Country",
    "Phase",
    "Run ID",
    "Searched At",
    # New columns go at the end so existing sheet rows keep their positions.
    "Company Scope",
    "Company Scope Reason",
    "Visa Sponsorship",
    "Language Requirement",
    # Filled in by hand when applying.
    "Salary Answer",
    "Start Date Answer",
    "Referral",
    "Applied Date",
    "Reply Date",
    # Formulas, written by the sheet exporter (blank in the local CSV/XLSX).
    "Days to Reply",
    "Prior Company Applications",
    # Filled by the run.
    "Sponsorship Check",
    "Recruiter Message",
]

# Columns the candidate fills in on the sheet, and formula columns the sheet
# exporter writes; the run itself leaves both blank.
MANUAL_TRACKER_HEADERS = [
    "Salary Answer",
    "Start Date Answer",
    "Referral",
    "Applied Date",
    "Reply Date",
]
FORMULA_TRACKER_HEADERS = ["Days to Reply", "Prior Company Applications"]


def build_job_automation_rows(
    run_id: str,
    searched_at: str,
    matches: list[MatchResult],
) -> list[dict]:
    return [_build_job_automation_row(run_id, searched_at, match) for match in matches]


def _build_job_automation_row(run_id: str, searched_at: str, match: MatchResult) -> dict:
    summary = match.job.job_summary or match.job.job_description_formatted
    return {
        "Job Title": match.job.job_title,
        "Company": match.job.company_name,
        "Application Status": "",
        "Location": match.job.job_location,
        "Employment Type": match.job.job_employment_type,
        "Seniority": match.job.job_seniority_level,
        "Salary Range": match.job.job_base_pay_range,
        "Applicants": match.job.job_num_applicants,
        "Posted": match.job.job_posted_time,
        "Apply Link": match.job.apply_link,
        "Company URL": match.job.company_url,
        "Job Summary": summary,
        "AI Fit": "Yes" if match.assessment.ai_fit else "No",
        "Fit Score": match.assessment.fit_score,
        "Recommendation": match.assessment.recommendation,
        "Decision": match.assessment.decision,
        "Reasoning": match.assessment.reasoning,
        "Missing Skills": " | ".join(match.assessment.missing_skills),
        "Candidate Highlights": " | ".join(match.assessment.candidate_highlights),
        "Resume Focus": " | ".join(match.assessment.resume_focus),
        "Source Site": match.job.source_site,
        "Search Title": match.job.search_title,
        "Search Country": match.job.search_country,
        "Phase": "",
        "Run ID": run_id,
        "Searched At": searched_at,
        "Company Scope": match.job.company_scope,
        "Company Scope Reason": match.job.company_scope_reason,
        "Visa Sponsorship": match.assessment.visa_sponsorship,
        "Language Requirement": match.assessment.language_requirement,
        **{header: "" for header in MANUAL_TRACKER_HEADERS + FORMULA_TRACKER_HEADERS},
        "Sponsorship Check": match.assessment.sponsorship_note,
        "Recruiter Message": match.assessment.recruiter_message,
    }

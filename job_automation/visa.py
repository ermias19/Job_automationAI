"""Visa sponsorship rules.

The candidate may already work in the WORK_AUTHORIZED_COUNTRIES (Italy by
default), so roles there need no sponsorship. Roles anywhere else need the
employer to sponsor a visa or work permit, so a listing that rules sponsorship
out is not a usable match.
"""

from __future__ import annotations

import re
from typing import Callable

from job_automation.company_scope import location_country
from job_automation.faang import is_big_tech_job
from job_automation.models import JobListing

NO_SPONSORSHIP_COUNTRIES = {"IT"}

_COUNTRY_NAMES = {
    "IT": "Italy", "DE": "Germany", "GB": "the UK", "FR": "France", "NL": "the Netherlands",
    "ES": "Spain", "CH": "Switzerland", "AT": "Austria", "BE": "Belgium", "US": "the US",
}


def configure(countries: list[str]) -> None:
    """Set the countries where the candidate may already work (load_settings calls this)."""
    NO_SPONSORSHIP_COUNTRIES.clear()
    NO_SPONSORSHIP_COUNTRIES.update(code.strip().upper() for code in countries if code.strip())


def authorized_label() -> str:
    """'Italy', or 'Germany or Italy': where the candidate needs no sponsorship."""
    names = sorted(_COUNTRY_NAMES.get(code, code) for code in NO_SPONSORSHIP_COUNTRIES)
    return " or ".join(names) or "their home country"

# Values stored on FitAssessment.visa_sponsorship.
NOT_NEEDED = "not_needed"      # job is in a work-authorized country
OFFERED = "offered"            # listing says it sponsors visas / work permits
NOT_OFFERED = "not_offered"    # listing rules sponsorship out or demands an existing right to work
NOT_MENTIONED = "not_mentioned"
KNOWN_SPONSOR = "known_sponsor"  # listing is silent, but the company is big tech (FAANG list) and sponsors routinely
# Listing is silent, but the company holds a UK sponsor licence. A licence means
# it is allowed to sponsor, not that it will for this role: ask the recruiter.
LICENSED_SPONSOR = "licensed_sponsor"
VISA_SPONSORSHIP_VALUES = [NOT_NEEDED, OFFERED, NOT_OFFERED, NOT_MENTIONED, KNOWN_SPONSOR, LICENSED_SPONSOR]

_NEGATIVE_PATTERNS = [
    r"\bno (visa|work permit|work authori[sz]ation|employment)? ?sponsorship\b",
    r"\b(visa )?sponsorship (is |will be )?(not |un)(available|offered|provided|possible)\b",
    r"\b(unable|not able|not in a position) to (offer|provide|support)( any)? (visa|work permit)? ?sponsorship\b",
    r"\b(cannot|can't|can not|will not|won't|do not|does not|don't|doesn't) (offer|provide|sponsor|support)( any| a)? (visa|work permit|work authori[sz]ation|immigration|relocation or visa)",
    r"\b(cannot|can't|can not|will not|won't|do not|does not|don't|doesn't) (offer|provide)( any)? sponsorship\b",
    r"\bwithout (the need for |requiring |needing )?(visa |employer )?sponsorship\b",
    r"\bmust (already )?(have|hold|possess) (the |a |an )?(legal |existing |valid |unrestricted |full |permanent )?(right|permission|authori[sz]ation|eligibility|permit) to (live and )?work\b",
    r"\b(right|permission|authori[sz]ation|eligibility) to work in [a-z .]+ (is |are )?(required|mandatory|essential|a must|a prerequisite)\b",
    r"\b(existing|valid|current) (work (permit|visa|authori[sz]ation)|residence permit|right to work) (is )?(required|mandatory|essential|needed)\b",
    r"\b(eligible|authori[sz]ed|allowed) to work in [a-z .]+ without (visa )?sponsorship\b",
    r"\bno relocation (or|and) (visa|sponsorship)\b",
    r"\b(eu|eea|uk|us|swiss) (citizens?|citizenship|nationals?|passport|work permit) (only|required|is required|is mandatory)\b",
    r"\bonly (candidates|applicants) (who are )?(already )?(eligible|authori[sz]ed|permitted) to work in\b",
    r"\b(unable|not able|not in a position) to sponsor\b",
    r"\bnot (currently )?(offering|providing|able to offer) (any )?(visa |work permit )?sponsorship\b",
    r"\bunrestricted right to work\b",
]

_POSITIVE_PATTERNS = [
    r"\b(visa|work permit|work authori[sz]ation|immigration) (sponsorship|support|assistance) (is |will be )?(available|offered|provided|possible|included)\b",
    r"\b(we|the company|employer) (can|will|do|are (happy|able|willing) to|offer|provide)( to)? (offer|provide|sponsor|support)( a| the| your)? (visa|work permit|work authori[sz]ation|relocation and visa|visa and relocation)",
    r"\b(we|the company|employer) (can|will|do) sponsor\b",
    r"\bsponsorship (is |will be )?(available|offered|provided|possible)\b",
    r"\b(visa|work permit) sponsorship\b(?! (is |will be )?(not|un))",
    r"\brelocation (package|support|assistance|bonus) (and|with|including|\+) (visa|work permit)",
    r"\b(help|assist|support) (you )?with (your |the |obtaining a )?(visa|work permit|relocation and visa)\b",
    r"\bskilled worker visa\b",
    r"\bskilled worker (visa )?sponsorship\b(?! (is |will be )?(not|un))",
    r"\bcertificate of sponsorship\b",
    r"\bblue card\b",
]

_NEGATIVE = [re.compile(pattern, re.IGNORECASE) for pattern in _NEGATIVE_PATTERNS]
_POSITIVE = [re.compile(pattern, re.IGNORECASE) for pattern in _POSITIVE_PATTERNS]


def job_country(job: JobListing) -> str:
    """Country code the job is in: the stated location first, then the search country."""
    return location_country(job.job_location) or (job.search_country or "").strip().upper()


def needs_sponsorship(job: JobListing) -> bool:
    """True for every country except the ones where the candidate may already work."""
    return job_country(job) not in NO_SPONSORSHIP_COUNTRIES


def _job_text(job: JobListing) -> str:
    return " ".join(
        [
            job.job_title or "",
            job.job_summary or "",
            job.job_description_formatted or "",
        ]
    )


def sponsorship_from_text(job: JobListing) -> str:
    """What the listing itself says about sponsorship, by keyword.

    A negative statement wins over a positive one because listings that mention
    sponsorship usually do so to rule it out ("visa sponsorship is not available").
    """
    text = _job_text(job)
    if not text.strip():
        return NOT_MENTIONED
    if any(pattern.search(text) for pattern in _NEGATIVE):
        return NOT_OFFERED
    if any(pattern.search(text) for pattern in _POSITIVE):
        return OFFERED
    return NOT_MENTIONED


class SponsorCheck:
    """Whether a job's company sponsors even when the listing does not say so.

    Calling it returns KNOWN_SPONSOR for a FAANG company (everywhere),
    LICENSED_SPONSOR for a UK job whose company is on the Home Office sponsor
    register (when UK_SPONSOR_REGISTER is on), and "" otherwise.
    """

    def __init__(self, faang: list[str] | None = None, register=None) -> None:
        self.faang = list(faang or [])
        self.register = register

    def __call__(self, job: JobListing) -> str:
        if is_big_tech_job(job, self.faang or None):
            return KNOWN_SPONSOR
        if self.legal_name(job):
            return LICENSED_SPONSOR
        return ""

    def legal_name(self, job: JobListing) -> str:
        if self.register is None or job_country(job) != "GB":
            return ""
        return self.register.legal_name(job.company_name)


KnownSponsor = Callable[[JobListing], str]


def known_sponsor_check(settings) -> SponsorCheck:
    register = None
    if getattr(settings, "uk_sponsor_register", False):
        from job_automation.uk_sponsors import load_register

        register = load_register(settings.output_dir / "_cache" / "uk_sponsor_register.csv")
    return SponsorCheck(getattr(settings, "faang_companies", None), register)


def resolve_sponsorship(
    job: JobListing,
    model_value: str = "",
    known_sponsor: KnownSponsor | None = None,
) -> str:
    """Combine the location rule, the keyword check and the model's answer.

    A work-authorized country wins outright. A keyword hit in the listing beats the model, because
    it is the listing's own words. Otherwise the model's answer is used, and
    an unparseable answer counts as not mentioned. A known sponsor (FAANG, or
    a UK company on the sponsor register) whose listing says nothing either
    way counts as KNOWN_SPONSOR.
    """
    if not needs_sponsorship(job):
        return NOT_NEEDED
    from_text = sponsorship_from_text(job)
    if from_text != NOT_MENTIONED:
        return from_text
    normalized = (model_value or "").strip().lower()
    if normalized in {OFFERED, NOT_OFFERED}:
        return normalized
    check = known_sponsor or SponsorCheck()
    return check(job) or NOT_MENTIONED


def worth_scoring(job: JobListing, require_offer: bool, known_sponsor: KnownSponsor | None = None) -> bool:
    """False for a job the visa rule would drop whatever the model says.

    Run before scoring, so the MAX_JOBS_FOR_AI budget goes to jobs that can
    still match. Uses the listing text only; the model can rarely find a
    sponsorship offer the keyword check misses, and that is the trade-off.
    """
    sponsorship = resolve_sponsorship(job, "", known_sponsor)
    return not blocks_match(job, sponsorship, require_offer)


def blocks_match(job: JobListing, sponsorship: str, require_offer: bool) -> str:
    """Reason the job cannot be applied to because of sponsorship, or "" if it can."""
    if sponsorship == NOT_NEEDED:
        return ""
    if sponsorship == NOT_OFFERED:
        return f"Role in {job_country(job) or 'another country'} does not offer visa sponsorship, which the candidate needs outside {authorized_label()}."
    if require_offer and sponsorship not in {OFFERED, KNOWN_SPONSOR, LICENSED_SPONSOR}:
        return f"Role in {job_country(job) or 'another country'} does not state that it offers visa sponsorship, and REQUIRE_VISA_SPONSORSHIP_OFFER is on."
    return ""


_AGENCY = re.compile(r"\b(recruit\w*|talent|staffing|resourcing|headhunt\w*|search|bond|huxley|la fosse)\b", re.IGNORECASE)


def sponsorship_note(job: JobListing, sponsorship: str, legal_name: str = "") -> str:
    """One line for the sheet: confirmed, possible or no sponsorship, and why."""
    if sponsorship == NOT_NEEDED:
        return f"Not needed: role in {authorized_label()}."
    if sponsorship == OFFERED:
        return "Confirmed: the ad says it offers visa sponsorship."
    if sponsorship == NOT_OFFERED:
        return "No: the ad rules sponsorship out or asks for an existing right to work."
    if sponsorship == LICENSED_SPONSOR:
        note = (
            f"Possible: on the UK sponsor register as \"{legal_name}\" (Skilled Worker), "
            "but the ad does not say it sponsors this role. Ask the recruiter before applying."
        )
        if _AGENCY.search(job.company_name or ""):
            note += " Recruitment agency: its licence covers its own staff, not the client's."
        return note
    if sponsorship == KNOWN_SPONSOR:
        return "Possible: big tech company that usually sponsors, but the ad does not say. Ask the recruiter."
    return "Unknown: the ad does not mention sponsorship. Ask the recruiter."


def recruiter_message(job: JobListing, sponsorship: str, based_in: str = "Italy") -> str:
    """Question to send the recruiter when sponsorship is possible but not confirmed."""
    if sponsorship not in {KNOWN_SPONSOR, LICENSED_SPONSOR, NOT_MENTIONED}:
        return ""
    title = job.job_title or "this"
    company = job.company_name or "your company"
    if job_country(job) == "GB":
        ask = "whether this role offers UK Skilled Worker visa sponsorship"
        need = "would need sponsorship to work in the UK"
    else:
        ask = "whether this role offers visa / work permit sponsorship"
        need = "would need sponsorship to work there"
    return (
        f"Hi, I'm interested in the {title} position at {company}. Could you please confirm "
        f"{ask}? I'm currently based in {based_in} and {need}. Thank you!"
    )

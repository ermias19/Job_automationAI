"""Big tech companies: the candidate's LinkedIn company filter.

The list comes from the candidate's own LinkedIn search (the f_C company
filter): FAANG and other big tech, AI labs, fintech scale-ups and the large
banks. Jobs at these companies go to their own worksheet (faang-jobs), remote
or not; they count as known visa sponsors when the listing is silent; and they
are the only companies the recruiter-outreach tool contacts.

Two ways a job counts as big tech:
- it came from a search filtered to BIG_TECH_LINKEDIN_COMPANY_IDS (LinkedIn's
  own company IDs, so name spelling does not matter), or
- its company name matches DEFAULT_FAANG_COMPANIES.

Override the names with FAANG_COMPANIES and the IDs with
BIG_TECH_LINKEDIN_COMPANY_IDS in .env (both comma-separated).
"""

from __future__ import annotations

import re

# LinkedIn company IDs from the candidate's filter, in the order given.
BIG_TECH_LINKEDIN_COMPANY_IDS = [
    5356541, 3608, 1441, 1769571, 1009, 86583130, 1035, 1068, 5039143, 279565,
    11448, 3185, 12515, 1480, 71719093, 2619512, 1241, 2135371, 165158, 1586,
    24024765, 207470, 11130470, 18294957, 202872, 3110635, 1262, 162479, 1508, 1028,
    2387, 497017, 22688, 1382, 2873, 1691, 6459769, 698916, 20708, 1883877,
    10667, 1070, 4860, 94273421, 15191764, 27410, 6575553, 1124131, 9471107, 1426,
    400528, 2857634, 1094835, 3515, 43227, 13014668, 101646418, 3671, 1337, 309694,
    1214, 117265090, 1123, 2684737, 1482, 2602522, 20992, 13205888, 164437, 33246798,
    7467, 2594164, 150573, 80086817, 748731, 1594050, 11193683, 74126343, 68895604, 2986796,
    2611817, 1815218, 3116425,
]

# Names of the IDs above as LinkedIn shows them, plus the main brands of the
# same companies. 16 of the 83 IDs are still unnamed (Satispay was found later) when the list was made, so their
# names are unknown; the ID search still finds their jobs.
DEFAULT_FAANG_COMPANIES = [
    # FAANG and brands
    "Meta", "Meta Platforms", "Facebook", "Instagram", "WhatsApp",
    "Apple",
    "Amazon", "Amazon Web Services", "AWS",
    "Netflix",
    "Google", "Alphabet", "Google DeepMind", "DeepMind", "YouTube",
    # Other big tech
    "Microsoft", "LinkedIn", "NVIDIA", "IBM", "Oracle", "Salesforce", "Adobe",
    "Atlassian", "JetBrains", "Spotify", "Stripe", "Airbnb", "Uber", "PayPal",
    "Pinterest", "Reddit", "Snap", "ByteDance", "TikTok", "Twilio", "Fastly",
    "Palantir", "Nokia", "OVHcloud", "BMW",
    # AI labs
    "OpenAI", "Anthropic", "Cohere", "Mistral", "ElevenLabs", "Hugging Face",
    "Helsing", "Wayve",
    # Fintech
    "Revolut", "Wise", "Adyen", "SumUp", "Checkout.com", "Klarna", "Coinbase",
    "Plaid", "Block", "bolt", "Backbase", "Fenergo", "Satispay",
    # Banks
    "JPMorganChase", "JPMorgan Chase", "JPMorgan", "J.P. Morgan",
    "Goldman Sachs", "Morgan Stanley", "Citi", "Citigroup", "Citibank",
    "HSBC", "Barclays", "UBS", "Deutsche Bank", "BNP Paribas",
    "Societe Generale", "Société Générale", "Santander", "BBVA",
    "Bank of America", "Intesa Sanpaolo", "H&R Block",
]

# Ordinary words that are also company names here. These must be the whole
# company name (ignoring "Inc", "Ltd", "AI" and similar), so "Wise Owl
# Recruitment" or "Apple Leisure Group" do not count.
_EXACT_ONLY = {"meta", "apple", "wise", "block", "bolt", "snap", "plaid", "citi", "mistral", "uber"}
_SUFFIXES = re.compile(
    r"\b(inc|ltd|llc|plc|gmbh|ag|sa|se|bv|nv|ab|group|technologies|ai|corp|corporation|company|co)\b\.?"
)


def _bare(name: str) -> str:
    text = re.sub(r"\(.*?\)", " ", name.lower())
    text = _SUFFIXES.sub(" ", text)
    return " ".join(re.sub(r"[^\w&. ]", " ", text).split()).strip(" .")


def is_faang(company_name: str, companies: list[str] | None = None) -> bool:
    """True when the company name is on the big tech list."""
    name = (company_name or "").strip()
    if not name:
        return False
    bare = _bare(name)
    for company in companies or DEFAULT_FAANG_COMPANIES:
        company = company.strip()
        if not company:
            continue
        if company.lower() in _EXACT_ONLY:
            if bare == company.lower():
                return True
            continue
        if re.search(rf"(?<![\w-]){re.escape(company)}(?![\w-])", name, re.IGNORECASE):
            return True
    return False


is_big_tech = is_faang


def is_big_tech_job(job, companies: list[str] | None = None) -> bool:
    """Big tech by search (company-ID filter) or by company name."""
    raw = getattr(job, "raw", None) or {}
    return bool(raw.get("big_tech_search")) or is_faang(getattr(job, "company_name", ""), companies)

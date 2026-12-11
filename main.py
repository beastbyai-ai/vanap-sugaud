import os
import re
import csv
import json
import math
import time
import logging
import hashlib
import threading
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
import requests
from bs4 import BeautifulSoup
from jobspy import scrape_jobs
from google import genai
from google.genai import types

# Silence noisy jobspy 406 recaptcha logs on Azure IPs
logging.getLogger("JobSpy").setLevel(logging.CRITICAL)
logging.getLogger("jobspy").setLevel(logging.CRITICAL)
logging.getLogger("jobspy.naukri").setLevel(logging.CRITICAL)

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

if not GEMINI_API_KEY:
    raise RuntimeError("Missing GEMINI_API_KEY environment variable.")

client = genai.Client(api_key=GEMINI_API_KEY)
API_RATE_LOCK = threading.Lock()
LAST_API_CALL_TS = 0.0

SEEN_FILE = "seen_jobs.json"
CSV_FILE = "jobs_log.csv"
REJECTED_CSV_FILE = "rejected_jobs_log.csv"
HISTORICAL_CSV_FILE = "historical_seen_jobs.csv"
KB_FILE = "knowledge_base/profile.md"
RAG_INDEX_FILE = "rag_index.json"
MAX_CSV_BYTES = 512 * 1024  # 512 KB rotation threshold
MAX_AI_JOBS_PER_RUN = 28    # Keeps each 15-min run fast (~90s) and safely inside free-tier RPM/RPD

ACCEPTED_HEADERS = [
    "Timestamp_IST", "Job_Title", "Company", "Company_Authenticity",
    "Location", "Portal", "Recommended_Resume", "Match_Score",
    "Fit_Summary", "Tailored_Pitch", "Missing_JD_Skills", "Job_URL"
]

REJECTED_HEADERS = [
    "Timestamp_IST", "Job_Title", "Company", "Location", "Portal",
    "Rejection_Stage", "Match_Score", "Rejection_Reason",
    "Audit_Notes", "Job_URL"
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9"
}

ALLOWED_ONSITE_HYBRID_CITIES = [
    "bengaluru", "bangalore", "karnataka", "whitefield",
    "electronic city", "manyata", "bellandur", "marathahalli", "koramangala", "hsr",
    "hyderabad", "telangana", "secunderabad", "cyberabad", "hitech city", "gachibowli",
    "madhapur", "kondapur", "kukatpally", "banjara hills", "jubilee hills"
]

OTHER_INDIAN_CITIES_STATES = [
    "pune", "mumbai", "navi mumbai", "thane", "maharashtra", "nagpur", "nashik",
    "delhi", "new delhi", "ncr", "gurugram", "gurgaon", "noida", "greater noida", "faridabad", "ghaziabad", "haryana", "uttar pradesh",
    "chennai", "coimbatore", "madurai", "tamil nadu",
    "kolkata", "west bengal",
    "ahmedabad", "surat", "vadodara", "gujarat",
    "jaipur", "rajasthan",
    "kochi", "trivandrum", "thiruvananthapuram", "kerala",
    "chandigarh", "mohali", "punjab",
    "indore", "bhopal", "madhya pradesh",
    "bhubaneswar", "odisha", "lucknow", "patna", "bihar", "visakhapatnam", "vijayawada", "andhra pradesh", "goa"
]

REMOTE_KEYWORDS = [
    "remote", "work from home", "wfh", "work-from-home", "telecommute", "anywhere in india"
]

SCAM_AND_AGENCY_KEYWORDS = [
    "registration fee", "security deposit", "training fee", "pay for training",
    "refundable deposit", "unpaid internship", "no stipend", "without stipend",
    "pay after placement", "course fee", "enrollment fee", "laptop deposit",
    "whatsapp", "forms.gle", "docs.google.com/forms", "google form",
    "recruitment services", "placement consultancy", "manpower consultancy",
    "staffing consultancy", "staffing and workforce", "workforce solutions",
    "foundation", "ngo", "societies registration", "mentoria",
    "agnescole", "cbv & associates", "cornixe", "honhr", "hrm counsel",
    "iassess", "jobsphere", "lancesoft", "lineupx", "medinex",
    "net connect", "pipraiser", "pipraisers", "stovl consulting",
    "talent & sales consulting", "talentconnect",
    "accompany akki", "college kaksha", "ekstep", "future interns",
    "get set learn", "imarticus", "inamigos", "innoknowvex", "internovo",
    "milaap", "outlier", "queens of change", "she can foundation",
    "skillorbit", "smile foundation", "weintern", "zetheta",
    "3 dots design", "aldira technologies", "altumind", "arth project",
    "ary brand", "bitwellforge", "bot tech", "byteseal", "centernet",
    "ceres india", "circuscompany", "cleanphase", "comprint tech",
    "credfix", "creo", "crewlia", "curemeabroad", "demandlane",
    "dexterz", "dialoft", "disaster care", "eaa retail", "edify equity",
    "egc global", "elabs infotech", "elitesquad", "evolvra", "fin maverick",
    "firy", "funnelbrew", "future profilez", "global rogveda", "gpunet",
    "graphora", "gretex", "igen world", "ignition capital", "innovation hacks",
    "inspirigence", "instifi", "kidsneuron", "marketone", "medpg",
    "meet bros", "mysivi", "ndfm business", "neelam enterprise", "nexaora",
    "onespotai", "opalcode", "polite powertech", "prime apparel", "qream solutions",
    "reducate.ai", "saruh", "scalio", "scoutit", "sigsenz", "stage - x",
    "tekskyes", "testline", "the test tribe", "thinknovaa", "toniq retail",
    "vedron.ai", "vitalpro", "vrt management", "vufto", "windowmaker",
    "work'struly", "zean lithos", "zoldo"
]

SENIOR_TITLE_KEYWORDS = [
    "senior", "sr.", "sr ", "lead", "manager", "director", "head ", "principal",
    "architect", "vp ", "avp", "ii", "iii", "iv", "staff ", "specialist ii", "consultant ii"
]

ENTRY_TITLE_WHITELIST = [
    "fresher", "intern", "internship", "trainee", "apprentice",
    "graduate", "entry level", "entry-level", "junior", "jr.", "associate"
]

OLD_POST_KEYWORDS = [
    "2 days ago", "3 days ago", "4 days ago", "5 days ago", "6 days ago",
    "1 week ago", "weeks ago", "1 month ago", "months ago", "1 year ago", "years ago"
]

FALLBACK_PROFILE_CONTEXT = """
CANDIDATE: 2025 B.Tech ECE Graduate | Hyderabad / Telangana or Bengaluru / Karnataka (On-site/Hybrid/Remote) OR Any Other State (Remote Only)
HOW I WORK: Root-cause auditing over blind deletion (separating accepted vs rejected audit tables), zero-cost automated system builder, strict relational schema enforcement, human-in-the-loop AI verification.
RESUME VARIANTS:
- DA_BFSI (Gadusu_Pavan_DA_BFSI.pdf): Financial Loan Risk ETL (38,576 rows, $435.7M), Personal UPI Cash-Flow Analytics, AI Data Cleaning Audit Agent.
- DA_Retail (Gadusu_Pavan_DA_Retail.pdf): Online Retail Sales & Cancellations (525,461 rows), Retail Star-Schema Warehouse (1M rows, 81 SKUs).
- DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf): Revenue Leakage, Star-Schema Modeling, AI Data Cleaning Pipeline, Workflow Diagnostics.
- DA_Healthcare (Gadusu_Pavan_DA_Healthcare.pdf): Data Integrity & Anomaly Quarantine Auditing, Relational Normalization, KPI Reporting.
- AI_Workflow (PAVAN_KUMAR_GADUSU_AI.pdf): Prompt Engineer, AI Workflow Automation, GenAI Operations, AI Analyst (Strictly 0 YOE).
"""


def get_ist_now():
    ist = timezone(timedelta(hours=5, minutes=30))
    return datetime.now(ist).strftime("%Y-%m-%d %I:%M %p IST")


def is_within_active_hours():
    ist = timezone(timedelta(hours=5, minutes=30))
    now_dt = datetime.now(ist)
    return True, now_dt.strftime("%I:%M %p IST")


def pace_gemini_call(min_interval=4.2):
    """Enforces ~14 RPM max across threads so free-tier quota never triggers 429 storms."""
    global LAST_API_CALL_TS
    with API_RATE_LOCK:
        now = time.time()
        wait = min_interval - (now - LAST_API_CALL_TS)
        if wait > 0:
            time.sleep(wait)
        LAST_API_CALL_TS = time.time()


def cleanup_legacy_files():
    if os.path.exists(HISTORICAL_CSV_FILE):
        try:
            os.remove(HISTORICAL_CSV_FILE)
        except Exception:
            pass


def normalize_csv_tables():
    if os.path.exists(CSV_FILE):
        try:
            with open(CSV_FILE, "r", encoding="utf-8-sig") as f:
                rows = list(csv.reader(f))
            if rows:
                fixed = [ACCEPTED_HEADERS]
                for r in rows[1:]:
                    if len(r) == 11:
                        r = r[:9] + ["Matched via core DA/AI profile criteria"] + r[9:]
                    if len(r) == 12:
                        fixed.append(r)
                with open(CSV_FILE, "w", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(fixed)
        except Exception as e:
            print(f"CSV normalize error: {e}")

    if os.path.exists(REJECTED_CSV_FILE):
        try:
            with open(REJECTED_CSV_FILE, "r", encoding="utf-8-sig") as f:
                r_rows = list(csv.reader(f))
            if r_rows:
                r_fixed = [REJECTED_HEADERS]
                for r in r_rows[1:]:
                    if len(r) == 9:
                        r = [
                            r[0], r[3], r[4], r[5], r[6], r[1],
                            r[7] if r[7] != "N/A" else "0% (Pre-AI)",
                            r[2],
                            f"Blocked at {r[1]} stage to enforce Hyd/Blr/Remote & fresher rules.",
                            r[8]
                        ]
                    if len(r) == 10:
                        r_fixed.append(r)
                with open(REJECTED_CSV_FILE, "w", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(r_fixed)
        except Exception as e:
            print(f"Rejected CSV normalize error: {e}")


def chunk_markdown(text, max_chars=750):
    sections = [s.strip() for s in text.split("\n## ") if s.strip()]
    chunks = []
    for sec in sections:
        if not sec.startswith("#"):
            sec = "## " + sec
        if len(sec) <= max_chars:
            chunks.append(sec)
        else:
            paras = sec.split("\n\n")
            buf = ""
            for p in paras:
                if len(buf) + len(p) < max_chars:
                    buf += ("\n\n" + p if buf else p)
                else:
                    if buf:
                        chunks.append(buf)
                    buf = p
            if buf:
                chunks.append(buf)
    return chunks


def get_or_build_rag_index():
    """Caches chunked knowledge base locally with token sets (zero embedding RPM consumed per job)."""
    if not os.path.exists(KB_FILE):
        return []
    try:
        with open(KB_FILE, "r", encoding="utf-8") as f:
            raw_text = f.read()
    except Exception:
        return []

    kb_hash = hashlib.md5(raw_text.encode("utf-8")).hexdigest()
    if os.path.exists(RAG_INDEX_FILE):
        try:
            with open(RAG_INDEX_FILE, "r", encoding="utf-8") as f:
                cached = json.load(f)
            if cached.get("hash") == kb_hash and cached.get("items"):
                return cached["items"]
        except Exception:
            pass

    chunks = chunk_markdown(raw_text)
    items = []
    for ch in chunks:
        tokens = sorted(set(re.findall(r"[a-z0-9\+\#]{2,}", ch.lower())))
        items.append({"text": ch, "tokens": tokens})

    if items:
        with open(RAG_INDEX_FILE, "w", encoding="utf-8") as f:
            json.dump({"hash": kb_hash, "items": items}, f)
        print(f"Built & cached local RAG index with {len(items)} chunks.")
    return items


def retrieve_rag_context(rag_items, job_title, job_desc, top_k=4):
    """Fast, zero-quota BM25-style weighted lexical retrieval over cached profile chunks."""
    if not rag_items:
        return FALLBACK_PROFILE_CONTEXT

    query_text = f"{job_title} {job_title} {job_desc[:1800]}".lower()
    q_tokens = set(re.findall(r"[a-z0-9\+\#]{2,}", query_text))
    if not q_tokens:
        return FALLBACK_PROFILE_CONTEXT

    scored = []
    for it in rag_items:
        c_tokens = set(it.get("tokens", []))
        if not c_tokens:
            c_tokens = set(re.findall(r"[a-z0-9\+\#]{2,}", it["text"].lower()))
        overlap = len(q_tokens & c_tokens)
        score = overlap / math.sqrt(len(c_tokens) + 1.0)
        scored.append((score, it["text"]))

    scored.sort(key=lambda x: x[0], reverse=True)
    hard_rules = rag_items[0]["text"]
    routing_block = rag_items[2]["text"] if len(rag_items) > 2 and "Resume Variant Routing" in rag_items[2]["text"] else ""
    pinned = [hard_rules] + ([routing_block] if routing_block else [])
    top_chunks = [t for _, t in scored if t not in pinned][:top_k]
    return "\n\n---\n\n".join(pinned + top_chunks)


def load_seen():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                return dict.fromkeys(data)
        except Exception:
            return {}
    return {}


def save_seen(seen_dict):
    recent_urls = list(seen_dict.keys())[-10000:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(recent_urls, f, indent=2)


def save_job_to_csv(job, ai_data):
    file_exists = os.path.exists(CSV_FILE)
    now_ist = get_ist_now()

    comp_name = ai_data.get("verified_company") or job.get("company", "")
    trust_note = ai_data.get("company_trust_note", "Verified Employer")

    row = [
        now_ist,
        job.get("title", ""),
        comp_name,
        trust_note,
        job.get("location", ""),
        job.get("site", ""),
        ai_data.get("recommended_resume", "DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf)"),
        f"{ai_data.get('ats_score', 0)}%",
        ai_data.get("fit_reason", ""),
        ai_data.get("tailored_pitch", ""),
        ai_data.get("missing_jd_skills", "None"),
        job.get("job_url", "")
    ]

    with open(CSV_FILE, "a", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(ACCEPTED_HEADERS)
        writer.writerow(row)


def save_rejected_to_csv(job, stage, reason, ats_score=""):
    file_exists = os.path.exists(REJECTED_CSV_FILE)
    now_ist = get_ist_now()

    row = [
        now_ist,
        job.get("title", ""),
        job.get("company", ""),
        job.get("location", ""),
        job.get("site", ""),
        stage,
        f"{ats_score}%" if ats_score != "" else "0% (Pre-AI)",
        reason,
        f"Blocked at {stage} stage to enforce Hyd/Blr/Remote & fresher rules.",
        job.get("job_url", "")
    ]

    with open(REJECTED_CSV_FILE, "a", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(REJECTED_HEADERS)
        writer.writerow(row)


def sanitize_ts_for_filename(ts_str):
    cleaned = ts_str.replace(" IST", "").strip()
    cleaned = cleaned.replace(":", "-").replace(" ", "_")
    cleaned = re.sub(r"[^A-Za-z0-9_\-]", "", cleaned)
    return cleaned or "unknown"


def rotate_and_send_csv_if_full(file_path, headers, label):
    if not os.path.exists(file_path):
        return
    file_size = os.path.getsize(file_path)
    if file_size < MAX_CSV_BYTES:
        return
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return

    start_ts = "start"
    end_ts = "end"
    row_count = 0
    try:
        with open(file_path, "r", encoding="utf-8-sig") as f:
            rows = list(csv.reader(f))
        if len(rows) > 1:
            row_count = len(rows) - 1
            start_ts = sanitize_ts_for_filename(rows[1][0])
            end_ts = sanitize_ts_for_filename(rows[-1][0])
    except Exception:
        pass

    base_name = os.path.splitext(os.path.basename(file_path))[0]
    download_filename = f"{base_name}_{start_ts}_to_{end_ts}.csv"

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
    caption = (
        f"📦 {label} ({file_size // 1024} KB | {row_count} rows)\n"
        f"🕒 Period: {start_ts} -> {end_ts}\n"
        f"✅ Archived & reset in repo."
    )
    try:
        with open(file_path, "rb") as f:
            resp = requests.post(
                url,
                data={"chat_id": TELEGRAM_CHAT_ID, "caption": caption},
                files={"document": (download_filename, f, "text/csv")},
                timeout=15
            )
        if resp.status_code == 200:
            os.remove(file_path)
            with open(file_path, "w", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerow(headers)
    except Exception as e:
        print(f"CSV rotation error for {file_path}: {e}")


def is_blacklisted_entity(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    return any(scam in f"{c_low} {t_low}" for scam in SCAM_AND_AGENCY_KEYWORDS)


def check_location_rule(title_low, loc_low, desc_low=""):
    """
    - Hyderabad / Telangana OR Bengaluru / Karnataka -> Allowed for On-site, Hybrid, or Remote
    - Any other city/state -> Strictly allowed ONLY if Remote / Work From Home
    """
    combined = f"{loc_low} {title_low} {desc_low[:350]}"
    is_hyd_or_blr = any(city in combined for city in ALLOWED_ONSITE_HYBRID_CITIES)
    is_remote = any(rk in combined for rk in REMOTE_KEYWORDS)
    has_other_city_state = any(oc in loc_low for oc in OTHER_INDIAN_CITIES_STATES)

    if is_hyd_or_blr:
        return True, "OK (Hyderabad/Bengaluru)"
    if is_remote:
        return True, "OK (Remote)"
    if has_other_city_state:
        return False, f"Other city/state without Remote tag: {loc_low}"
    return False, f"Location not Hyd/Blr or Remote: {loc_low}"


def pre_filter_before_fetch(job):
    t_low = (job.get("title") or "").lower()
    l_low = (job.get("location") or "").lower()
    u_low = (job.get("job_url") or "").lower()
    d_low = (job.get("description") or "").lower()
    site = job.get("site", "")

    if re.search(r"-(?:[2-9]|[1-9]\d)-to-\d+-years-", u_low) or re.search(r"-1-to-(?:[3-9]|[1-9]\d)-years-", u_low):
        return False, "URL explicitly states >= 2 years experience"

    if any(kw in t_low for kw in SENIOR_TITLE_KEYWORDS) and "educational technology" not in t_low:
        return False, "Senior/Lead/Manager title"

    heavy_dev = [
        "software dev engineer", "sde", "full stack", "java developer",
        "react developer", "backend engineer", "pytorch", "tensorflow",
        "deep learning engineer", "c++ developer", ".net developer",
        "aws bedrock", "microservices", "kubernetes", "docker"
    ]
    if any(hd in t_low for hd in heavy_dev):
        return False, "Heavy coding/SDE title"

    role_keywords = [
        "analyst", "analytics", "prompt", "ai ", "artificial intelligence",
        "genai", "llm", "agentic", "workflow", "automation", "mis", "bi ",
        "business intelligence", "data", "kyc", "fraud", "reporting", "risk",
        "investigation", "pricing", "catalog", "etl", "power bi", "sql"
    ]
    combined_role_check = f"{t_low} {d_low[:250]}" if site == "Linkedin-Post" else t_low
    if not any(rk in combined_role_check for rk in role_keywords):
        return False, f"Title outside target DA/AI tracks: {job.get('title')}"

    loc_ok, loc_reason = check_location_rule(t_low, l_low, d_low if site in ("Linkedin-Post", "Direct-ATS") else "")
    if not loc_ok:
        return False, loc_reason

    return True, "OK"


def fetch_full_jd(job):
    job_url = job.get("job_url", "")
    site = job.get("site", "")
    if site == "Linkedin" and len(job.get("description", "")) < 300:
        try:
            id_match = re.search(r"(\d{8,12})", job_url)
            target_url = (
                f"https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{id_match.group(1)}"
                if id_match else job_url
            )
            resp = requests.get(target_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                desc = soup.select_one(
                    "div.show-more-less-html__markup, div.description__text, section.description"
                )
                if desc:
                    job["description"] = desc.get_text(" ", strip=True)[:4500]
        except Exception:
            pass
    elif site in ("Direct-ATS", "Naukri-Web") and len(job.get("description", "")) < 400:
        try:
            resp = requests.get(job_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                for tag in soup(["script", "style", "nav", "footer", "header"]):
                    tag.decompose()
                page_txt = soup.get_text(" ", strip=True)
                if len(page_txt) > 150:
                    job["description"] = page_txt[:4200]
        except Exception:
            pass
    elif site == "Linkedin-Post" and len(job.get("description", "")) < 350:
        try:
            resp = requests.get(job_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                meta_desc = soup.find("meta", attrs={"name": "description"}) or soup.find("meta", property="og:description")
                if meta_desc and meta_desc.get("content"):
                    job["description"] = (job.get("description", "") + " | " + meta_desc["content"])[:4000]
        except Exception:
            pass
    return job


def passes_full_jd_filters(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    l_low = (job.get("location") or "").lower()
    d_low = (job.get("description") or "").lower()
    site = job.get("site", "")
    combined = f"{t_low} {l_low} {d_low}"

    loc_ok, loc_reason = check_location_rule(t_low, l_low, d_low)
    if not loc_ok:
        return False, loc_reason

    if any(old_kw in combined for old_kw in OLD_POST_KEYWORDS):
        return False, "Not posted in current window (2+ days/weeks/months old)"

    is_ai_title = any(k in t_low for k in ["ai ", "artificial intelligence", "prompt", "genai", "llm", "agentic"])
    if is_ai_title:
        if re.search(r"\b([1-9]|[1-9]\d)\s*(to|-|–)\s*\d+\s*(years|yrs)\b", combined):
            return False, "AI role requires 1+ years experience (strictly 0 YOE required)"
        if re.search(
            r"\b([1-9]|[1-9]\d)\s*\+?\s*(years|yrs)\s*(of\s+)?(hands-on\s+|relevant\s+|work\s+|industry\s+|professional\s+)?(experience|exp)\b",
            combined
        ):
            return False, "AI role requires 1+ years experience in JD/summary"
        if re.search(r"(experience|exp|minimum|min\.?|at least)\s*[:\-]?\s*([1-9]|[1-9]\d)\s*\+?\s*(year|yr)", combined):
            return False, "AI role requires minimum 1+ year experience"
    else:
        if re.search(r"\b([2-9]|[1-9]\d)\s*(to|-|–)\s*\d+\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 2+ to X years experience (not 0-1 fresher)"
        if re.search(r"\b1\s*(to|-|–)\s*([3-9]|[1-9]\d)\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 1-3+ years experience (not 0-1 fresher)"
        if re.search(
            r"\b([2-9]|[1-9]\d)\s*\+?\s*(years|yrs)\s*(of\s+)?(hands-on\s+|relevant\s+|work\s+|industry\s+|professional\s+)?(experience|exp)\b",
            combined
        ):
            return False, "JD/summary requires 2+ years experience (standalone multi-year requirement)"
        if re.search(r"\b([2-9]|[1-9]\d)\s*\+\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 2+ years experience"
        if re.search(r"(experience|exp|minimum|min\.?|at least)\s*[:\-]?\s*([2-9]|[1-9]\d)\s*\+?\s*(year|yr)", combined):
            return False, "JD/summary states minimum >= 2 years experience"

    heavy_dev = [
        "software dev engineer", "sde", "full stack", "java developer",
        "react developer", "backend engineer", "pytorch", "tensorflow",
        "deep learning engineer", "c++ developer", ".net developer",
        "aws bedrock", "microservices", "kubernetes", "docker"
    ]
    if any(hd in combined for hd in heavy_dev):
        return False, "Heavy coding/SDE/Cloud-DevOps role in JD"

    if any(scam in f"{c_low} {d_low}" for scam in SCAM_AND_AGENCY_KEYWORDS):
        return False, "Scam/Fee/Staffing Agency/NGO flag in JD"

    if len(d_low.strip()) < 70 and site != "Linkedin-Post":
        if not any(ew in t_low for ew in ENTRY_TITLE_WHITELIST):
            return False, "Full JD unreadable/blocked and title does not explicitly state Fresher/Intern/Trainee/Associate"

    return True, "OK"


# --- CONCURRENT PORTAL SCRAPERS ---

def _fetch_linkedin_query(q, loc):
    params = {"keywords": q, "location": loc, "f_TPR": "r86400", "f_E": "1,2"}
    if loc == "India":
        params["f_WT"] = "2"
    url = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search?" + urllib.parse.urlencode(params)
    found = []
    try:
        resp = requests.get(url, headers=HEADERS, timeout=6)
        if resp.status_code != 200:
            return found
        soup = BeautifulSoup(resp.text, "html.parser")
        for card in soup.select("li"):
            title_el = card.select_one("h3.base-search-card__title")
            comp_el = card.select_one("h4.base-search-card__subtitle")
            loc_el = card.select_one("span.job-search-card__location")
            link_el = card.select_one("a.base-card__full-link")
            if not (title_el and comp_el and link_el):
                continue
            loc_val = loc_el.get_text(strip=True) if loc_el else ("Remote" if loc == "India" else loc)
            if loc == "India" and "remote" not in loc_val.lower():
                loc_val = f"Remote ({loc_val})"
            found.append({
                "title": title_el.get_text(strip=True),
                "company": comp_el.get_text(strip=True),
                "location": loc_val,
                "job_url": link_el["href"].split("?")[0],
                "site": "Linkedin",
                "description": ""
            })
    except Exception:
        pass
    return found


def scrape_linkedin_recent():
    grouped_queries = [
        "Data Analyst Fresher",
        "Associate Junior Data Analyst",
        "Business Analyst Fresher",
        "MIS Reporting BI Power BI Analyst",
        "Product Operations Analyst",
        "Financial Credit Risk Analyst",
        "Fraud KYC Investigation Analyst",
        "Marketing Growth Campaign Analyst",
        "Supply Chain Inventory Pricing Analyst",
        "Data Quality ETL SQL Analyst",
        "Prompt Engineer AI GenAI Analyst"
    ]
    tasks = [(q, loc) for q in grouped_queries for loc in ["Hyderabad", "Bengaluru", "India"]]
    jobs = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures = [ex.submit(_fetch_linkedin_query, q, loc) for q, loc in tasks]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def _fetch_ddg_dork(dork_query, site_label, default_company):
    found = []
    try:
        resp = requests.post(
            "https://html.duckduckgo.com/html/",
            data={"q": dork_query, "df": "d"},
            headers=HEADERS,
            timeout=7
        )
        if resp.status_code != 200:
            return found
        soup = BeautifulSoup(resp.text, "html.parser")
        for res in soup.select("div.result"):
            a_tag = res.select_one("a.result__a")
            snip_tag = res.select_one("a.result__snippet")
            if not a_tag:
                continue
            raw_href = a_tag.get("href", "")
            if "uddg=" in raw_href:
                parsed = urllib.parse.parse_qs(urllib.parse.urlparse(raw_href).query)
                job_url = parsed.get("uddg", [raw_href])[0]
            else:
                job_url = raw_href
            job_url = job_url.split("?")[0]

            title_txt = a_tag.get_text(" ", strip=True)
            snip_txt = snip_tag.get_text(" ", strip=True) if snip_tag else ""
            combined_txt = f"{title_txt} | {snip_txt}"

            emails = re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", combined_txt)
            email_note = f" | Recruiter Email: {', '.join(emails)}" if emails else ""

            comp_name = default_company
            host = urllib.parse.urlparse(job_url).netloc.lower()
            path_parts = [p for p in urllib.parse.urlparse(job_url).path.split("/") if p]
            if "darwinbox.in" in host or "zohorecruit" in host:
                comp_name = host.split(".")[0].replace("-", " ").title()
            elif site_label == "Direct-ATS" and path_parts:
                comp_name = path_parts[0].replace("-", " ").title()

            loc_detected = "Unspecified"
            for c in ["Hyderabad", "Bengaluru", "Bangalore", "Remote", "Work From Home", "WFH"]:
                if c.lower() in combined_txt.lower():
                    loc_detected = c
                    break

            title_prefix = "[Recruiter Post] " if site_label == "Linkedin-Post" else ""
            clean_title = title_txt.split(" - ")[0].split(" | ")[0][:105]

            found.append({
                "title": f"{title_prefix}{clean_title}",
                "company": comp_name,
                "location": loc_detected,
                "job_url": job_url,
                "site": site_label,
                "description": combined_txt + email_note
            })
    except Exception:
        pass
    return found


def scrape_linkedin_posts_and_naukri_web():
    post_dorks = [
        'site:linkedin.com/posts ("hiring" OR "looking for") ("data analyst" OR "business analyst" OR "MIS analyst" OR "BI analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("fresher" OR "0-1" OR "entry level")',
        'site:linkedin.com/posts ("hiring" OR "opening") ("product analyst" OR "operations analyst" OR "reporting analyst" OR "power bi analyst") ("Hyderabad" OR "Bengaluru" OR "Remote")',
        'site:linkedin.com/posts ("hiring" OR "looking for") ("risk analyst" OR "financial analyst" OR "KYC analyst" OR "fraud analyst" OR "pricing analyst") ("Hyderabad" OR "Bengaluru" OR "Remote")',
        'site:linkedin.com/posts ("hiring" OR "looking for") ("prompt engineer" OR "AI analyst" OR "GenAI" OR "AI workflow") ("Hyderabad" OR "Bengaluru" OR "Remote") ("fresher" OR "intern")'
    ]
    naukri_dorks = [
        'site:naukri.com/job-listings ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Reporting Analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("0 - 1" OR "0-1" OR "Fresher")',
        'site:naukri.com/job-listings ("Product Analyst" OR "Operations Analyst" OR "Risk Analyst" OR "KYC Analyst" OR "AI Analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("0 - 1" OR "0-1" OR "Fresher")'
    ]
    jobs = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = (
            [ex.submit(_fetch_ddg_dork, d, "Linkedin-Post", "LinkedIn Recruiter Post") for d in post_dorks] +
            [ex.submit(_fetch_ddg_dork, d, "Naukri-Web", "Naukri Employer") for d in naukri_dorks]
        )
        for fut in as_completed(futures):
            for item in fut.result():
                if item["site"] == "Linkedin-Post" and ("linkedin.com/posts/" not in item["job_url"] and "linkedin.com/pulse/" not in item["job_url"]):
                    continue
                if item["site"] == "Naukri-Web" and "naukri.com/job-listings" not in item["job_url"]:
                    continue
                jobs.append(item)
    return jobs


def scrape_universal_company_ats():
    ats_dorks = [
        '(site:boards.greenhouse.io OR site:jobs.lever.co OR site:jobs.ashbyhq.com) ("Data Analyst" OR "Business Analyst" OR "Product Analyst" OR "Operations Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:boards.greenhouse.io OR site:jobs.lever.co OR site:jobs.ashbyhq.com) ("Prompt Engineer" OR "AI Analyst" OR "GenAI" OR "Risk Analyst" OR "Financial Analyst" OR "Fraud Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:apply.workable.com OR site:jobs.smartrecruiters.com) ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Reporting Analyst" OR "BI Analyst" OR "Pricing Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:zohorecruit.in OR site:zohorecruit.com OR site:darwinbox.in) ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Operations Analyst" OR "KYC Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")'
    ]

    direct_gh = [
        "razorpay", "phonepe", "groww", "cred", "postman", "browserstack",
        "atlassian", "databricks", "uber", "rippling", "rubrik", "cohesity",
        "chargebee", "freshworks", "zscaler", "nutanix", "okta", "twilio",
        "stripe", "coursera", "scaleai", "agoda", "zomato", "swiggy", "zepto"
    ]
    direct_lever = [
        "meesho", "coindcx", "brightmoney", "licious", "jar", "kukufm",
        "mpl", "navi", "slice", "jupiter", "darwinbox", "highradius",
        "sprinto", "toplyne", "hasura", "atherenergy", "urbancompany"
    ]
    direct_ashby = [
        "perplexity", "replit", "linear", "notion", "vapi", "harvey",
        "elevenlabs", "runwayml", "posthog", "supabase", "deel", "ramp"
    ]

    def _fetch_gh(slug):
        found = []
        try:
            resp = requests.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json().get("jobs", []):
                title = item.get("title", "")
                loc = item.get("location", {}).get("name", "")
                job_url = item.get("absolute_url", "").split("?")[0]
                desc = BeautifulSoup(item.get("content", "") or "", "html.parser").get_text(" ", strip=True)[:4200]
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Greenhouse",
                        "description": desc
                    })
        except Exception:
            pass
        return found

    def _fetch_lever(slug):
        found = []
        try:
            resp = requests.get(f"https://api.lever.co/v0/postings/{slug}?mode=json", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json():
                title = item.get("text", "")
                cats = item.get("categories", {})
                loc = cats.get("location", "") or ", ".join(cats.get("allLocations", []))
                job_url = item.get("hostedUrl", "").split("?")[0]
                desc_plain = item.get("descriptionPlain", "") or ""
                lists_txt = " ".join(
                    BeautifulSoup(l.get("content", ""), "html.parser").get_text(" ", strip=True)
                    for l in item.get("lists", [])
                )
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Lever",
                        "description": f"{desc_plain} {lists_txt}".strip()[:4200]
                    })
        except Exception:
            pass
        return found

    def _fetch_ashby(slug):
        found = []
        try:
            resp = requests.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json().get("jobs", []):
                title = item.get("title", "")
                loc = item.get("location", "") or ("Remote" if item.get("isRemote") else "")
                if item.get("isRemote") and "remote" not in loc.lower():
                    loc = f"Remote ({loc})" if loc else "Remote"
                job_url = item.get("jobUrl", "").split("?")[0]
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Ashby",
                        "description": (item.get("descriptionPlain", "") or "")[:4200]
                    })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=12) as ex:
        futures = (
            [ex.submit(_fetch_ddg_dork, q, "Direct-ATS", "Direct Employer") for q in ats_dorks] +
            [ex.submit(_fetch_gh, s) for s in direct_gh] +
            [ex.submit(_fetch_lever, s) for s in direct_lever] +
            [ex.submit(_fetch_ashby, s) for s in direct_ashby]
        )
        for fut in as_completed(futures):
            jobs.extend(fut.result())

    return jobs


def _fetch_jobspy_batch(city, remote_flag, term):
    found = []
    try:
        df = scrape_jobs(
            site_name=["indeed", "naukri"],
            search_term=term,
            location=city,
            is_remote=remote_flag,
            results_wanted=15,
            hours_old=24,
            country_indeed="India"
        )
        if df is not None and not df.empty:
            for _, row in df.iterrows():
                exp_str = str(row.get("experience_range", "") or row.get("min_exp", ""))
                desc_str = str(row.get("description", ""))
                if exp_str and exp_str != "nan":
                    desc_str = f"Portal experience tag: {exp_str} years. " + desc_str
                loc_val = str(row.get("location", city))
                if remote_flag and "remote" not in loc_val.lower() and "work from home" not in loc_val.lower():
                    loc_val = f"Remote ({loc_val})"
                found.append({
                    "title": str(row.get("title", "")),
                    "company": str(row.get("company", "")),
                    "location": loc_val,
                    "job_url": str(row.get("job_url", "")).split("?")[0],
                    "site": str(row.get("site", "Naukri")).capitalize(),
                    "description": desc_str
                })
    except Exception:
        pass
    return found


def scrape_naukri_and_indeed_recent():
    terms = [
        "Data Analyst",
        "Business Analyst",
        "MIS Reporting BI Analyst",
        "Product Operations Risk KYC Analyst",
        "AI Prompt Analyst"
    ]
    targets = [("Hyderabad", False), ("Bengaluru", False), ("India", True)]
    tasks = [(city, rem, term) for city, rem in targets for term in terms]
    jobs = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        futures = [ex.submit(_fetch_jobspy_batch, c, r, t) for c, r, t in tasks]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def _fetch_unstop_term(term):
    found = []
    api_url = f"https://unstop.com/api/public/opportunity/search-result?opportunity=jobs&per_page=20&oppstatus=open&searchTerm={term}"
    try:
        resp = requests.get(api_url, headers=HEADERS, timeout=6)
        if resp.status_code == 200:
            items = resp.json().get("data", {}).get("data", [])
            for item in items:
                title = item.get("title", "")
                org = item.get("organisation", {}).get("name", "Unstop Employer")
                seo_url = item.get("seo_url", "")
                full_url = f"https://unstop.com/{seo_url}" if seo_url and not seo_url.startswith("http") else seo_url
                locs = [l.get("city", "") for l in item.get("jobDetail", {}).get("locations", []) if isinstance(l, dict) and l.get("city")]
                is_online = item.get("region") == "online"
                loc_str = ", ".join(locs) if locs else ("Remote" if is_online else "Unspecified")
                min_exp = item.get("jobDetail", {}).get("min_experience", 0)
                if min_exp and int(min_exp) >= 1:
                    continue
                raw_details = BeautifulSoup(item.get("details", "") or "", "html.parser").get_text(" ", strip=True)[:3000]
                found.append({
                    "title": title,
                    "company": org,
                    "location": loc_str,
                    "job_url": full_url.split("?")[0],
                    "site": "Unstop",
                    "description": f"{title} at {org} in {loc_str} | Min exp: {min_exp} | {raw_details}"
                })
    except Exception:
        pass
    return found


def scrape_unstop_recent():
    unstop_terms = [
        "data+analyst", "business+analyst", "mis+analyst",
        "bi+analyst", "product+analyst", "operations+analyst",
        "financial+analyst", "risk+analyst", "marketing+analyst",
        "supply+chain+analyst", "prompt+engineer", "ai+analyst"
    ]
    jobs = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = [ex.submit(_fetch_unstop_term, t) for t in unstop_terms]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def scrape_instahyre_recent():
    instahyre_headers = {
        **HEADERS,
        "Accept": "application/json",
        "Referer": "https://www.instahyre.com/search-jobs/"
    }

    def _fetch_loc(loc):
        found = []
        api_url = "https://www.instahyre.com/api/v1/job_search/?" + urllib.parse.urlencode({"experience": 0, "location": loc})
        try:
            resp = requests.get(api_url, headers=instahyre_headers, timeout=6)
            if resp.status_code == 200:
                for item in resp.json().get("objects", []):
                    title = item.get("title", "")
                    comp = item.get("employer", {}).get("company_name", "Instahyre Employer")
                    locs = ", ".join(item.get("locations", [])) or ("Remote" if loc == "Work From Home" else loc)
                    rel_url = item.get("public_url", "")
                    full_url = f"https://www.instahyre.com{rel_url}" if rel_url.startswith("/") else rel_url
                    min_exp = item.get("workex_min", 0)
                    if min_exp and int(min_exp) >= 1:
                        continue
                    skills = ", ".join(item.get("skills", []))
                    found.append({
                        "title": title,
                        "company": comp,
                        "location": locs,
                        "job_url": full_url.split("?")[0],
                        "site": "Instahyre",
                        "description": f"{title} at {comp} in {locs} | Min exp: {min_exp} | Skills: {skills}"
                    })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=3) as ex:
        for fut in as_completed([ex.submit(_fetch_loc, l) for l in ["Hyderabad", "Bangalore", "Work From Home"]]):
            jobs.extend(fut.result())
    return jobs


def scrape_wellfound_recent():
    urls = [
        "https://wellfound.com/role/l/data-analyst/bangalore",
        "https://wellfound.com/role/l/data-analyst/hyderabad",
        "https://wellfound.com/role/r/data-analyst",
        "https://wellfound.com/role/l/business-analyst/bangalore",
        "https://wellfound.com/role/l/business-analyst/hyderabad",
        "https://wellfound.com/role/r/business-analyst",
        "https://wellfound.com/role/l/product-analyst/bangalore",
        "https://wellfound.com/role/l/operations-analyst/bangalore",
        "https://wellfound.com/role/l/artificial-intelligence-engineer/bangalore",
        "https://wellfound.com/role/r/artificial-intelligence-engineer"
    ]

    def _fetch_wf(url):
        found = []
        try:
            resp = requests.get(url, headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            soup = BeautifulSoup(resp.text, "html.parser")
            next_script = soup.find("script", id="__NEXT_DATA__")
            if next_script and next_script.string:
                data = json.loads(next_script.string)
                apollo = data.get("props", {}).get("pageProps", {}).get("apolloState", {}).get("data", {})
                for _, val in apollo.items():
                    if isinstance(val, dict) and val.get("__typename") == "JobListing":
                        title = val.get("title", "")
                        slug = val.get("slug", "")
                        jid = val.get("id", "")
                        loc_names = ", ".join(val.get("locationNames", [])) or ("Remote" if val.get("remote") else "India")
                        if val.get("remote") and "remote" not in loc_names.lower():
                            loc_names = f"Remote ({loc_names})"
                        desc = BeautifulSoup(val.get("description", ""), "html.parser").get_text(" ", strip=True)[:3500]
                        job_link = f"https://wellfound.com/jobs/{jid}-{slug}" if (jid and slug) else url
                        if title:
                            found.append({
                                "title": title,
                                "company": "Wellfound Startup",
                                "location": loc_names,
                                "job_url": job_link.split("?")[0],
                                "site": "Wellfound",
                                "description": desc or f"{title} startup role in {loc_names}"
                            })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for fut in as_completed([ex.submit(_fetch_wf, u) for u in urls]):
            jobs.extend(fut.result())
    return jobs


def evaluate_job(job, rag_context):
    jd_text = (job.get("description") or "").strip()
    is_post_note = (
        "NOTE: This entry comes from a LinkedIn Recruiter Hiring Post. Extract the actual hiring company and role from the post text, and include any recruiter email or application instruction in company_trust_note."
        if job.get("site") == "Linkedin-Post" else ""
    )

    prompt = f"""
You are a senior career screener and company authenticity investigator for a 2025 B.Tech fresher in India.
{is_post_note}

RETRIEVED CANDIDATE PROFILE, RESUME VARIANTS & PROJECT EVIDENCE (VIA RAG):
{rag_context}

JOB DETAILS:
Title: {job['title']}
Company (Raw): {job['company']}
Location: {job['location']}
Source: {job['site']}
URL: {job['job_url']}
FULL JOB DESCRIPTION / POST TEXT (LENGTH: {len(jd_text)} chars):
{jd_text[:4200]}

STRICT AUDIT RULES (REJECT IF ANY FAIL):
1. ZERO-TOLERANCE EXPERIENCE CHECK:
   - For AI / Prompt / GenAI roles (AI_Workflow): MUST BE STRICTLY **0 EXPERIENCE** (Fresher / Intern / Entry-level). Reject if 1+ year experience is required.
   - For Analyst roles (Data, Business, MIS, BI, Power BI, Product, Operations, Financial, Credit, Risk, Fraud, KYC, Investigation, Marketing, Growth, Supply Chain, Pricing, Catalog, Data Quality, ETL, Graduate/Trainee Analyst): Must be **0-1 year** (Fresher / Intern / Entry-level / Associate). Reject if 2+ years or 1-3+ years experience is required. (Note: If a Naukri header says '0-2' or '1-2', only accept if the JD body explicitly allows 0-1 YOE freshers.)
2. LOCATION RULE (STRICT):
   - **Hyderabad / Telangana** OR **Bengaluru / Karnataka**: Allowed for **On-site, Hybrid, OR Remote**.
   - **Any other Indian city or state** (Pune, Mumbai, Delhi NCR, Chennai, Kolkata, etc.): Strictly allowed **ONLY IF 100% Remote / Work From Home**. Reject if on-site or hybrid outside Hyderabad/Bengaluru!
3. COMPANY AUTHENTICITY & ANTI-SCAM FILTER:
   - Reject third-party staffing agencies/consultancies, NGOs/Foundations, pay-for-training institutes, Google Form/WhatsApp fee funnels, or unpaid/low-stipend (< Rs 10,000/month) internships.
4. SKILL & RESUME VARIANT ROUTING:
   - Match against candidate's SQL, Python (Pandas, NumPy), Power BI (DAX, Power Query), Excel, ETL, and Gemini/RAG skills. Reject heavy SDE (Java/C++/Full Stack/DevOps) or ML model training from scratch.
   - Select the single best domain resume variant:
     * DA_BFSI (Gadusu_Pavan_DA_BFSI.pdf)
     * DA_Retail (Gadusu_Pavan_DA_Retail.pdf)
     * DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf)
     * DA_Healthcare (Gadusu_Pavan_DA_Healthcare.pdf)
     * AI_Workflow (PAVAN_KUMAR_GADUSU_AI.pdf)

Return ONLY valid JSON:
{{
  "is_match": true or false,
  "verified_company": "Actual hiring company name",
  "company_trust_note": "1 short line verifying employer authenticity (and recruiter email if from a LinkedIn post)",
  "recommended_resume": "Exact resume variant & filename from the 5 options above",
  "ats_score": integer 0-100,
  "fit_reason": "2 crisp sentences explaining genuine fresher eligibility, Hyd/Blr/Remote location compliance, and skill alignment",
  "tailored_pitch": "1 punchy sentence referencing the candidate's exact retrieved project/metric or 'How I Work' trait",
  "missing_jd_skills": "Comma-separated JD skills not currently in his resume, or 'None - 100% covered'"
}}
"""
    models_to_try = [
        ("gemini-2.5-flash-lite", 3.0),
        ("gemini-2.5-flash", 4.0)
    ]
    for model_name, wait_sec in models_to_try:
        try:
            pace_gemini_call(min_interval=4.2)
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    temperature=0.15
                )
            )
            raw_json = (response.text or "").strip()
            raw_json = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_json, flags=re.MULTILINE)
            return json.loads(raw_json)
        except Exception as e:
            err_str = str(e)
            if "429" in err_str:
                time.sleep(wait_sec * 2)
            else:
                print(f"Model {model_name} error: {err_str[:160]}")
                time.sleep(1.0)
    return {"is_match": False, "api_error": True, "fit_reason": "API rate limit/error"}


def send_telegram_alert(job, ai_data):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        print("Skipping Telegram alert: missing bot token or chat ID.")
        return

    comp_name = ai_data.get("verified_company") or job["company"]
    trust_note = ai_data.get("company_trust_note", "Verified Employer")
    pitch = ai_data.get("tailored_pitch", "")
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    md_msg = (
        f"🎯 *{job['title']}* at *{comp_name}*\n"
        f"🛡️ Company Check: _{trust_note}_\n"
        f"📍 Location: {job['location']} ({job['site']})\n"
        f"📄 Use Resume: *{ai_data.get('recommended_resume', 'DA_Consulting')}*\n"
        f"📊 Match Score: *{ai_data['ats_score']}%*\n"
        f"💡 Fit: {ai_data['fit_reason']}\n"
        f"🚀 RAG Pitch: _{pitch}_\n"
        f"➕ Missing JD Skills: _{ai_data.get('missing_jd_skills', 'None')}_\n"
        f"🔗 [Apply / View Post]({job['job_url']})"
    )

    plain_msg = (
        f"🎯 {job['title']} at {comp_name}\n"
        f"🛡️ Company Check: {trust_note}\n"
        f"📍 Location: {job['location']} ({job['site']})\n"
        f"📄 Use Resume: {ai_data.get('recommended_resume', 'DA_Consulting')}\n"
        f"📊 Match Score: {ai_data['ats_score']}%\n"
        f"💡 Fit: {ai_data['fit_reason']}\n"
        f"🚀 RAG Pitch: {pitch}\n"
        f"➕ Missing JD Skills: {ai_data.get('missing_jd_skills', 'None')}\n"
        f"🔗 Link: {job['job_url']}"
    )

    for attempt in range(3):
        try:
            resp = requests.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": md_msg,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": True
                },
                timeout=12
            )
            if resp.status_code == 200:
                time.sleep(0.35)
                return
            resp_plain = requests.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": plain_msg,
                    "disable_web_page_preview": True
                },
                timeout=12
            )
            if resp_plain.status_code == 200:
                time.sleep(0.35)
                return
        except Exception as e:
            print(f"Telegram retry {attempt + 1}/3 failed: {e}")
            time.sleep(1.5 * (attempt + 1))


def process_single_job(job, rag_items):
    rag_context = retrieve_rag_context(rag_items, job["title"], job["description"], top_k=4)
    ai_data = evaluate_job(job, rag_context)
    return job, ai_data


def run():
    t0 = time.time()
    _, curr_ist = is_within_active_hours()

    cleanup_legacy_files()
    normalize_csv_tables()
    seen = load_seen()
    rag_items = get_or_build_rag_index()
    print(f"[{curr_ist}] Loaded {len(seen)} seen jobs | RAG chunks active: {len(rag_items)}")

    try:
        scrapers = [
            scrape_universal_company_ats,
            scrape_linkedin_recent,
            scrape_linkedin_posts_and_naukri_web,
            scrape_naukri_and_indeed_recent,
            scrape_unstop_recent,
            scrape_instahyre_recent,
            scrape_wellfound_recent
        ]
        all_jobs = []
        with ThreadPoolExecutor(max_workers=7) as executor:
            futures = [executor.submit(fn) for fn in scrapers]
            for fut in as_completed(futures):
                try:
                    all_jobs.extend(fut.result())
                except Exception as e:
                    print(f"Scraper thread error: {e}")

        portal_counts = {}
        for j in all_jobs:
            portal_counts[j["site"]] = portal_counts.get(j["site"], 0) + 1
        print(f"Raw fetched per portal ({time.time() - t0:.1f}s): {portal_counts}")

        unseen_jobs = []
        batch_urls = set()
        for job in all_jobs:
            url = job.get("job_url", "")
            if url and url not in seen and url not in batch_urls:
                batch_urls.add(url)
                unseen_jobs.append(job)

        print(f"Total raw fetched: {len(all_jobs)} | New unseen: {len(unseen_jobs)}")

        candidates_to_fetch = []
        rejected_count = 0
        silently_dropped = 0

        for job in unseen_jobs:
            if is_blacklisted_entity(job):
                seen[job["job_url"]] = True
                silently_dropped += 1
                continue

            ok, reason = pre_filter_before_fetch(job)
            if not ok:
                save_rejected_to_csv(job, "Pre-Filter", reason)
                seen[job["job_url"]] = True
                rejected_count += 1
            else:
                candidates_to_fetch.append(job)

        with ThreadPoolExecutor(max_workers=6) as executor:
            fetched_jobs = list(executor.map(fetch_full_jd, candidates_to_fetch))

        ai_candidates = []
        for job in fetched_jobs:
            ok, reason = passes_full_jd_filters(job)
            if not ok:
                save_rejected_to_csv(job, "JD Hard Filter", reason)
                seen[job["job_url"]] = True
                rejected_count += 1
            else:
                ai_candidates.append(job)

        # Cap per-run AI evaluations so free-tier RPM/RPD limits stay clean; remaining unseen jobs carry over to next 15-min run
        batch_to_eval = ai_candidates[:MAX_AI_JOBS_PER_RUN]
        if len(ai_candidates) > MAX_AI_JOBS_PER_RUN:
            print(f"Evaluating {len(batch_to_eval)} of {len(ai_candidates)} AI candidates this cycle (rest queued for next run).")

        sent_count = 0
        if batch_to_eval:
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(process_single_job, job, rag_items) for job in batch_to_eval]
                for fut in as_completed(futures):
                    job, ai_data = fut.result()
                    url = job["job_url"]
                    if ai_data.get("api_error"):
                        continue
                    seen[url] = True
                    score = ai_data.get("ats_score", 0)
                    if ai_data.get("is_match") and score >= 80:
                        send_telegram_alert(job, ai_data)
                        save_job_to_csv(job, ai_data)
                        sent_count += 1
                        print(f"Sent & Logged ({job['site']}): {job['title']} at {ai_data.get('verified_company', job['company'])}")
                    else:
                        save_rejected_to_csv(job, "AI Audit", ai_data.get("fit_reason", "Below 80% threshold or ineligible"), score)
                        rejected_count += 1

        rotate_and_send_csv_if_full(CSV_FILE, ACCEPTED_HEADERS, "Accepted Jobs Log (jobs_log.csv)")
        rotate_and_send_csv_if_full(REJECTED_CSV_FILE, REJECTED_HEADERS, "Rejected Jobs Audit Log (rejected_jobs_log.csv)")
        print(
            f"Run complete in {time.time() - t0:.1f}s. Sent & Logged: {sent_count} | "
            f"Rejected & Logged: {rejected_count} | "
            f"Silently Dropped (Blacklisted): {silently_dropped}"
        )
    finally:
        save_seen(seen)


if __name__ == "__main__":
    run()import os
import re
import csv
import json
import math
import time
import logging
import hashlib
import threading
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
import requests
from bs4 import BeautifulSoup
from jobspy import scrape_jobs
from google import genai
from google.genai import types

# Silence noisy jobspy 406 recaptcha logs on Azure IPs
logging.getLogger("JobSpy").setLevel(logging.CRITICAL)
logging.getLogger("jobspy").setLevel(logging.CRITICAL)
logging.getLogger("jobspy.naukri").setLevel(logging.CRITICAL)

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

if not GEMINI_API_KEY:
    raise RuntimeError("Missing GEMINI_API_KEY environment variable.")

client = genai.Client(api_key=GEMINI_API_KEY)
API_RATE_LOCK = threading.Lock()
LAST_API_CALL_TS = 0.0

SEEN_FILE = "seen_jobs.json"
CSV_FILE = "jobs_log.csv"
REJECTED_CSV_FILE = "rejected_jobs_log.csv"
HISTORICAL_CSV_FILE = "historical_seen_jobs.csv"
KB_FILE = "knowledge_base/profile.md"
RAG_INDEX_FILE = "rag_index.json"
MAX_CSV_BYTES = 512 * 1024  # 512 KB rotation threshold
MAX_AI_JOBS_PER_RUN = 28    # Keeps each 15-min run fast (~90s) and safely inside free-tier RPM/RPD

ACCEPTED_HEADERS = [
    "Timestamp_IST", "Job_Title", "Company", "Company_Authenticity",
    "Location", "Portal", "Recommended_Resume", "Match_Score",
    "Fit_Summary", "Tailored_Pitch", "Missing_JD_Skills", "Job_URL"
]

REJECTED_HEADERS = [
    "Timestamp_IST", "Job_Title", "Company", "Location", "Portal",
    "Rejection_Stage", "Match_Score", "Rejection_Reason",
    "Audit_Notes", "Job_URL"
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9"
}

ALLOWED_ONSITE_HYBRID_CITIES = [
    "bengaluru", "bangalore", "karnataka", "whitefield",
    "electronic city", "manyata", "bellandur", "marathahalli", "koramangala", "hsr",
    "hyderabad", "telangana", "secunderabad", "cyberabad", "hitech city", "gachibowli",
    "madhapur", "kondapur", "kukatpally", "banjara hills", "jubilee hills"
]

OTHER_INDIAN_CITIES_STATES = [
    "pune", "mumbai", "navi mumbai", "thane", "maharashtra", "nagpur", "nashik",
    "delhi", "new delhi", "ncr", "gurugram", "gurgaon", "noida", "greater noida", "faridabad", "ghaziabad", "haryana", "uttar pradesh",
    "chennai", "coimbatore", "madurai", "tamil nadu",
    "kolkata", "west bengal",
    "ahmedabad", "surat", "vadodara", "gujarat",
    "jaipur", "rajasthan",
    "kochi", "trivandrum", "thiruvananthapuram", "kerala",
    "chandigarh", "mohali", "punjab",
    "indore", "bhopal", "madhya pradesh",
    "bhubaneswar", "odisha", "lucknow", "patna", "bihar", "visakhapatnam", "vijayawada", "andhra pradesh", "goa"
]

REMOTE_KEYWORDS = [
    "remote", "work from home", "wfh", "work-from-home", "telecommute", "anywhere in india"
]

SCAM_AND_AGENCY_KEYWORDS = [
    "registration fee", "security deposit", "training fee", "pay for training",
    "refundable deposit", "unpaid internship", "no stipend", "without stipend",
    "pay after placement", "course fee", "enrollment fee", "laptop deposit",
    "whatsapp", "forms.gle", "docs.google.com/forms", "google form",
    "recruitment services", "placement consultancy", "manpower consultancy",
    "staffing consultancy", "staffing and workforce", "workforce solutions",
    "foundation", "ngo", "societies registration", "mentoria",
    "agnescole", "cbv & associates", "cornixe", "honhr", "hrm counsel",
    "iassess", "jobsphere", "lancesoft", "lineupx", "medinex",
    "net connect", "pipraiser", "pipraisers", "stovl consulting",
    "talent & sales consulting", "talentconnect",
    "accompany akki", "college kaksha", "ekstep", "future interns",
    "get set learn", "imarticus", "inamigos", "innoknowvex", "internovo",
    "milaap", "outlier", "queens of change", "she can foundation",
    "skillorbit", "smile foundation", "weintern", "zetheta",
    "3 dots design", "aldira technologies", "altumind", "arth project",
    "ary brand", "bitwellforge", "bot tech", "byteseal", "centernet",
    "ceres india", "circuscompany", "cleanphase", "comprint tech",
    "credfix", "creo", "crewlia", "curemeabroad", "demandlane",
    "dexterz", "dialoft", "disaster care", "eaa retail", "edify equity",
    "egc global", "elabs infotech", "elitesquad", "evolvra", "fin maverick",
    "firy", "funnelbrew", "future profilez", "global rogveda", "gpunet",
    "graphora", "gretex", "igen world", "ignition capital", "innovation hacks",
    "inspirigence", "instifi", "kidsneuron", "marketone", "medpg",
    "meet bros", "mysivi", "ndfm business", "neelam enterprise", "nexaora",
    "onespotai", "opalcode", "polite powertech", "prime apparel", "qream solutions",
    "reducate.ai", "saruh", "scalio", "scoutit", "sigsenz", "stage - x",
    "tekskyes", "testline", "the test tribe", "thinknovaa", "toniq retail",
    "vedron.ai", "vitalpro", "vrt management", "vufto", "windowmaker",
    "work'struly", "zean lithos", "zoldo"
]

SENIOR_TITLE_KEYWORDS = [
    "senior", "sr.", "sr ", "lead", "manager", "director", "head ", "principal",
    "architect", "vp ", "avp", "ii", "iii", "iv", "staff ", "specialist ii", "consultant ii"
]

ENTRY_TITLE_WHITELIST = [
    "fresher", "intern", "internship", "trainee", "apprentice",
    "graduate", "entry level", "entry-level", "junior", "jr.", "associate"
]

OLD_POST_KEYWORDS = [
    "2 days ago", "3 days ago", "4 days ago", "5 days ago", "6 days ago",
    "1 week ago", "weeks ago", "1 month ago", "months ago", "1 year ago", "years ago"
]

FALLBACK_PROFILE_CONTEXT = """
CANDIDATE: 2025 B.Tech ECE Graduate | Hyderabad / Telangana or Bengaluru / Karnataka (On-site/Hybrid/Remote) OR Any Other State (Remote Only)
HOW I WORK: Root-cause auditing over blind deletion (separating accepted vs rejected audit tables), zero-cost automated system builder, strict relational schema enforcement, human-in-the-loop AI verification.
RESUME VARIANTS:
- DA_BFSI (Gadusu_Pavan_DA_BFSI.pdf): Financial Loan Risk ETL (38,576 rows, $435.7M), Personal UPI Cash-Flow Analytics, AI Data Cleaning Audit Agent.
- DA_Retail (Gadusu_Pavan_DA_Retail.pdf): Online Retail Sales & Cancellations (525,461 rows), Retail Star-Schema Warehouse (1M rows, 81 SKUs).
- DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf): Revenue Leakage, Star-Schema Modeling, AI Data Cleaning Pipeline, Workflow Diagnostics.
- DA_Healthcare (Gadusu_Pavan_DA_Healthcare.pdf): Data Integrity & Anomaly Quarantine Auditing, Relational Normalization, KPI Reporting.
- AI_Workflow (PAVAN_KUMAR_GADUSU_AI.pdf): Prompt Engineer, AI Workflow Automation, GenAI Operations, AI Analyst (Strictly 0 YOE).
"""


def get_ist_now():
    ist = timezone(timedelta(hours=5, minutes=30))
    return datetime.now(ist).strftime("%Y-%m-%d %I:%M %p IST")


def is_within_active_hours():
    ist = timezone(timedelta(hours=5, minutes=30))
    now_dt = datetime.now(ist)
    return True, now_dt.strftime("%I:%M %p IST")


def pace_gemini_call(min_interval=4.2):
    """Enforces ~14 RPM max across threads so free-tier quota never triggers 429 storms."""
    global LAST_API_CALL_TS
    with API_RATE_LOCK:
        now = time.time()
        wait = min_interval - (now - LAST_API_CALL_TS)
        if wait > 0:
            time.sleep(wait)
        LAST_API_CALL_TS = time.time()


def cleanup_legacy_files():
    if os.path.exists(HISTORICAL_CSV_FILE):
        try:
            os.remove(HISTORICAL_CSV_FILE)
        except Exception:
            pass


def normalize_csv_tables():
    if os.path.exists(CSV_FILE):
        try:
            with open(CSV_FILE, "r", encoding="utf-8-sig") as f:
                rows = list(csv.reader(f))
            if rows:
                fixed = [ACCEPTED_HEADERS]
                for r in rows[1:]:
                    if len(r) == 11:
                        r = r[:9] + ["Matched via core DA/AI profile criteria"] + r[9:]
                    if len(r) == 12:
                        fixed.append(r)
                with open(CSV_FILE, "w", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(fixed)
        except Exception as e:
            print(f"CSV normalize error: {e}")

    if os.path.exists(REJECTED_CSV_FILE):
        try:
            with open(REJECTED_CSV_FILE, "r", encoding="utf-8-sig") as f:
                r_rows = list(csv.reader(f))
            if r_rows:
                r_fixed = [REJECTED_HEADERS]
                for r in r_rows[1:]:
                    if len(r) == 9:
                        r = [
                            r[0], r[3], r[4], r[5], r[6], r[1],
                            r[7] if r[7] != "N/A" else "0% (Pre-AI)",
                            r[2],
                            f"Blocked at {r[1]} stage to enforce Hyd/Blr/Remote & fresher rules.",
                            r[8]
                        ]
                    if len(r) == 10:
                        r_fixed.append(r)
                with open(REJECTED_CSV_FILE, "w", newline="", encoding="utf-8-sig") as f:
                    csv.writer(f).writerows(r_fixed)
        except Exception as e:
            print(f"Rejected CSV normalize error: {e}")


def chunk_markdown(text, max_chars=750):
    sections = [s.strip() for s in text.split("\n## ") if s.strip()]
    chunks = []
    for sec in sections:
        if not sec.startswith("#"):
            sec = "## " + sec
        if len(sec) <= max_chars:
            chunks.append(sec)
        else:
            paras = sec.split("\n\n")
            buf = ""
            for p in paras:
                if len(buf) + len(p) < max_chars:
                    buf += ("\n\n" + p if buf else p)
                else:
                    if buf:
                        chunks.append(buf)
                    buf = p
            if buf:
                chunks.append(buf)
    return chunks


def get_or_build_rag_index():
    """Caches chunked knowledge base locally with token sets (zero embedding RPM consumed per job)."""
    if not os.path.exists(KB_FILE):
        return []
    try:
        with open(KB_FILE, "r", encoding="utf-8") as f:
            raw_text = f.read()
    except Exception:
        return []

    kb_hash = hashlib.md5(raw_text.encode("utf-8")).hexdigest()
    if os.path.exists(RAG_INDEX_FILE):
        try:
            with open(RAG_INDEX_FILE, "r", encoding="utf-8") as f:
                cached = json.load(f)
            if cached.get("hash") == kb_hash and cached.get("items"):
                return cached["items"]
        except Exception:
            pass

    chunks = chunk_markdown(raw_text)
    items = []
    for ch in chunks:
        tokens = sorted(set(re.findall(r"[a-z0-9\+\#]{2,}", ch.lower())))
        items.append({"text": ch, "tokens": tokens})

    if items:
        with open(RAG_INDEX_FILE, "w", encoding="utf-8") as f:
            json.dump({"hash": kb_hash, "items": items}, f)
        print(f"Built & cached local RAG index with {len(items)} chunks.")
    return items


def retrieve_rag_context(rag_items, job_title, job_desc, top_k=4):
    """Fast, zero-quota BM25-style weighted lexical retrieval over cached profile chunks."""
    if not rag_items:
        return FALLBACK_PROFILE_CONTEXT

    query_text = f"{job_title} {job_title} {job_desc[:1800]}".lower()
    q_tokens = set(re.findall(r"[a-z0-9\+\#]{2,}", query_text))
    if not q_tokens:
        return FALLBACK_PROFILE_CONTEXT

    scored = []
    for it in rag_items:
        c_tokens = set(it.get("tokens", []))
        if not c_tokens:
            c_tokens = set(re.findall(r"[a-z0-9\+\#]{2,}", it["text"].lower()))
        overlap = len(q_tokens & c_tokens)
        score = overlap / math.sqrt(len(c_tokens) + 1.0)
        scored.append((score, it["text"]))

    scored.sort(key=lambda x: x[0], reverse=True)
    hard_rules = rag_items[0]["text"]
    routing_block = rag_items[2]["text"] if len(rag_items) > 2 and "Resume Variant Routing" in rag_items[2]["text"] else ""
    pinned = [hard_rules] + ([routing_block] if routing_block else [])
    top_chunks = [t for _, t in scored if t not in pinned][:top_k]
    return "\n\n---\n\n".join(pinned + top_chunks)


def load_seen():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                return dict.fromkeys(data)
        except Exception:
            return {}
    return {}


def save_seen(seen_dict):
    recent_urls = list(seen_dict.keys())[-10000:]
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(recent_urls, f, indent=2)


def save_job_to_csv(job, ai_data):
    file_exists = os.path.exists(CSV_FILE)
    now_ist = get_ist_now()

    comp_name = ai_data.get("verified_company") or job.get("company", "")
    trust_note = ai_data.get("company_trust_note", "Verified Employer")

    row = [
        now_ist,
        job.get("title", ""),
        comp_name,
        trust_note,
        job.get("location", ""),
        job.get("site", ""),
        ai_data.get("recommended_resume", "DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf)"),
        f"{ai_data.get('ats_score', 0)}%",
        ai_data.get("fit_reason", ""),
        ai_data.get("tailored_pitch", ""),
        ai_data.get("missing_jd_skills", "None"),
        job.get("job_url", "")
    ]

    with open(CSV_FILE, "a", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(ACCEPTED_HEADERS)
        writer.writerow(row)


def save_rejected_to_csv(job, stage, reason, ats_score=""):
    file_exists = os.path.exists(REJECTED_CSV_FILE)
    now_ist = get_ist_now()

    row = [
        now_ist,
        job.get("title", ""),
        job.get("company", ""),
        job.get("location", ""),
        job.get("site", ""),
        stage,
        f"{ats_score}%" if ats_score != "" else "0% (Pre-AI)",
        reason,
        f"Blocked at {stage} stage to enforce Hyd/Blr/Remote & fresher rules.",
        job.get("job_url", "")
    ]

    with open(REJECTED_CSV_FILE, "a", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(REJECTED_HEADERS)
        writer.writerow(row)


def sanitize_ts_for_filename(ts_str):
    cleaned = ts_str.replace(" IST", "").strip()
    cleaned = cleaned.replace(":", "-").replace(" ", "_")
    cleaned = re.sub(r"[^A-Za-z0-9_\-]", "", cleaned)
    return cleaned or "unknown"


def rotate_and_send_csv_if_full(file_path, headers, label):
    if not os.path.exists(file_path):
        return
    file_size = os.path.getsize(file_path)
    if file_size < MAX_CSV_BYTES:
        return
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return

    start_ts = "start"
    end_ts = "end"
    row_count = 0
    try:
        with open(file_path, "r", encoding="utf-8-sig") as f:
            rows = list(csv.reader(f))
        if len(rows) > 1:
            row_count = len(rows) - 1
            start_ts = sanitize_ts_for_filename(rows[1][0])
            end_ts = sanitize_ts_for_filename(rows[-1][0])
    except Exception:
        pass

    base_name = os.path.splitext(os.path.basename(file_path))[0]
    download_filename = f"{base_name}_{start_ts}_to_{end_ts}.csv"

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
    caption = (
        f"📦 {label} ({file_size // 1024} KB | {row_count} rows)\n"
        f"🕒 Period: {start_ts} -> {end_ts}\n"
        f"✅ Archived & reset in repo."
    )
    try:
        with open(file_path, "rb") as f:
            resp = requests.post(
                url,
                data={"chat_id": TELEGRAM_CHAT_ID, "caption": caption},
                files={"document": (download_filename, f, "text/csv")},
                timeout=15
            )
        if resp.status_code == 200:
            os.remove(file_path)
            with open(file_path, "w", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerow(headers)
    except Exception as e:
        print(f"CSV rotation error for {file_path}: {e}")


def is_blacklisted_entity(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    return any(scam in f"{c_low} {t_low}" for scam in SCAM_AND_AGENCY_KEYWORDS)


def check_location_rule(title_low, loc_low, desc_low=""):
    """
    - Hyderabad / Telangana OR Bengaluru / Karnataka -> Allowed for On-site, Hybrid, or Remote
    - Any other city/state -> Strictly allowed ONLY if Remote / Work From Home
    """
    combined = f"{loc_low} {title_low} {desc_low[:350]}"
    is_hyd_or_blr = any(city in combined for city in ALLOWED_ONSITE_HYBRID_CITIES)
    is_remote = any(rk in combined for rk in REMOTE_KEYWORDS)
    has_other_city_state = any(oc in loc_low for oc in OTHER_INDIAN_CITIES_STATES)

    if is_hyd_or_blr:
        return True, "OK (Hyderabad/Bengaluru)"
    if is_remote:
        return True, "OK (Remote)"
    if has_other_city_state:
        return False, f"Other city/state without Remote tag: {loc_low}"
    return False, f"Location not Hyd/Blr or Remote: {loc_low}"


def pre_filter_before_fetch(job):
    t_low = (job.get("title") or "").lower()
    l_low = (job.get("location") or "").lower()
    u_low = (job.get("job_url") or "").lower()
    d_low = (job.get("description") or "").lower()
    site = job.get("site", "")

    if re.search(r"-(?:[2-9]|[1-9]\d)-to-\d+-years-", u_low) or re.search(r"-1-to-(?:[3-9]|[1-9]\d)-years-", u_low):
        return False, "URL explicitly states >= 2 years experience"

    if any(kw in t_low for kw in SENIOR_TITLE_KEYWORDS) and "educational technology" not in t_low:
        return False, "Senior/Lead/Manager title"

    heavy_dev = [
        "software dev engineer", "sde", "full stack", "java developer",
        "react developer", "backend engineer", "pytorch", "tensorflow",
        "deep learning engineer", "c++ developer", ".net developer",
        "aws bedrock", "microservices", "kubernetes", "docker"
    ]
    if any(hd in t_low for hd in heavy_dev):
        return False, "Heavy coding/SDE title"

    role_keywords = [
        "analyst", "analytics", "prompt", "ai ", "artificial intelligence",
        "genai", "llm", "agentic", "workflow", "automation", "mis", "bi ",
        "business intelligence", "data", "kyc", "fraud", "reporting", "risk",
        "investigation", "pricing", "catalog", "etl", "power bi", "sql"
    ]
    combined_role_check = f"{t_low} {d_low[:250]}" if site == "Linkedin-Post" else t_low
    if not any(rk in combined_role_check for rk in role_keywords):
        return False, f"Title outside target DA/AI tracks: {job.get('title')}"

    loc_ok, loc_reason = check_location_rule(t_low, l_low, d_low if site in ("Linkedin-Post", "Direct-ATS") else "")
    if not loc_ok:
        return False, loc_reason

    return True, "OK"


def fetch_full_jd(job):
    job_url = job.get("job_url", "")
    site = job.get("site", "")
    if site == "Linkedin" and len(job.get("description", "")) < 300:
        try:
            id_match = re.search(r"(\d{8,12})", job_url)
            target_url = (
                f"https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{id_match.group(1)}"
                if id_match else job_url
            )
            resp = requests.get(target_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                desc = soup.select_one(
                    "div.show-more-less-html__markup, div.description__text, section.description"
                )
                if desc:
                    job["description"] = desc.get_text(" ", strip=True)[:4500]
        except Exception:
            pass
    elif site in ("Direct-ATS", "Naukri-Web") and len(job.get("description", "")) < 400:
        try:
            resp = requests.get(job_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                for tag in soup(["script", "style", "nav", "footer", "header"]):
                    tag.decompose()
                page_txt = soup.get_text(" ", strip=True)
                if len(page_txt) > 150:
                    job["description"] = page_txt[:4200]
        except Exception:
            pass
    elif site == "Linkedin-Post" and len(job.get("description", "")) < 350:
        try:
            resp = requests.get(job_url, headers=HEADERS, timeout=6)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")
                meta_desc = soup.find("meta", attrs={"name": "description"}) or soup.find("meta", property="og:description")
                if meta_desc and meta_desc.get("content"):
                    job["description"] = (job.get("description", "") + " | " + meta_desc["content"])[:4000]
        except Exception:
            pass
    return job


def passes_full_jd_filters(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    l_low = (job.get("location") or "").lower()
    d_low = (job.get("description") or "").lower()
    site = job.get("site", "")
    combined = f"{t_low} {l_low} {d_low}"

    loc_ok, loc_reason = check_location_rule(t_low, l_low, d_low)
    if not loc_ok:
        return False, loc_reason

    if any(old_kw in combined for old_kw in OLD_POST_KEYWORDS):
        return False, "Not posted in current window (2+ days/weeks/months old)"

    is_ai_title = any(k in t_low for k in ["ai ", "artificial intelligence", "prompt", "genai", "llm", "agentic"])
    if is_ai_title:
        if re.search(r"\b([1-9]|[1-9]\d)\s*(to|-|–)\s*\d+\s*(years|yrs)\b", combined):
            return False, "AI role requires 1+ years experience (strictly 0 YOE required)"
        if re.search(
            r"\b([1-9]|[1-9]\d)\s*\+?\s*(years|yrs)\s*(of\s+)?(hands-on\s+|relevant\s+|work\s+|industry\s+|professional\s+)?(experience|exp)\b",
            combined
        ):
            return False, "AI role requires 1+ years experience in JD/summary"
        if re.search(r"(experience|exp|minimum|min\.?|at least)\s*[:\-]?\s*([1-9]|[1-9]\d)\s*\+?\s*(year|yr)", combined):
            return False, "AI role requires minimum 1+ year experience"
    else:
        if re.search(r"\b([2-9]|[1-9]\d)\s*(to|-|–)\s*\d+\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 2+ to X years experience (not 0-1 fresher)"
        if re.search(r"\b1\s*(to|-|–)\s*([3-9]|[1-9]\d)\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 1-3+ years experience (not 0-1 fresher)"
        if re.search(
            r"\b([2-9]|[1-9]\d)\s*\+?\s*(years|yrs)\s*(of\s+)?(hands-on\s+|relevant\s+|work\s+|industry\s+|professional\s+)?(experience|exp)\b",
            combined
        ):
            return False, "JD/summary requires 2+ years experience (standalone multi-year requirement)"
        if re.search(r"\b([2-9]|[1-9]\d)\s*\+\s*(years|yrs)\b", combined):
            return False, "JD/summary requires 2+ years experience"
        if re.search(r"(experience|exp|minimum|min\.?|at least)\s*[:\-]?\s*([2-9]|[1-9]\d)\s*\+?\s*(year|yr)", combined):
            return False, "JD/summary states minimum >= 2 years experience"

    heavy_dev = [
        "software dev engineer", "sde", "full stack", "java developer",
        "react developer", "backend engineer", "pytorch", "tensorflow",
        "deep learning engineer", "c++ developer", ".net developer",
        "aws bedrock", "microservices", "kubernetes", "docker"
    ]
    if any(hd in combined for hd in heavy_dev):
        return False, "Heavy coding/SDE/Cloud-DevOps role in JD"

    if any(scam in f"{c_low} {d_low}" for scam in SCAM_AND_AGENCY_KEYWORDS):
        return False, "Scam/Fee/Staffing Agency/NGO flag in JD"

    if len(d_low.strip()) < 70 and site != "Linkedin-Post":
        if not any(ew in t_low for ew in ENTRY_TITLE_WHITELIST):
            return False, "Full JD unreadable/blocked and title does not explicitly state Fresher/Intern/Trainee/Associate"

    return True, "OK"


# --- CONCURRENT PORTAL SCRAPERS ---

def _fetch_linkedin_query(q, loc):
    params = {"keywords": q, "location": loc, "f_TPR": "r86400", "f_E": "1,2"}
    if loc == "India":
        params["f_WT"] = "2"
    url = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search?" + urllib.parse.urlencode(params)
    found = []
    try:
        resp = requests.get(url, headers=HEADERS, timeout=6)
        if resp.status_code != 200:
            return found
        soup = BeautifulSoup(resp.text, "html.parser")
        for card in soup.select("li"):
            title_el = card.select_one("h3.base-search-card__title")
            comp_el = card.select_one("h4.base-search-card__subtitle")
            loc_el = card.select_one("span.job-search-card__location")
            link_el = card.select_one("a.base-card__full-link")
            if not (title_el and comp_el and link_el):
                continue
            loc_val = loc_el.get_text(strip=True) if loc_el else ("Remote" if loc == "India" else loc)
            if loc == "India" and "remote" not in loc_val.lower():
                loc_val = f"Remote ({loc_val})"
            found.append({
                "title": title_el.get_text(strip=True),
                "company": comp_el.get_text(strip=True),
                "location": loc_val,
                "job_url": link_el["href"].split("?")[0],
                "site": "Linkedin",
                "description": ""
            })
    except Exception:
        pass
    return found


def scrape_linkedin_recent():
    grouped_queries = [
        "Data Analyst Fresher",
        "Associate Junior Data Analyst",
        "Business Analyst Fresher",
        "MIS Reporting BI Power BI Analyst",
        "Product Operations Analyst",
        "Financial Credit Risk Analyst",
        "Fraud KYC Investigation Analyst",
        "Marketing Growth Campaign Analyst",
        "Supply Chain Inventory Pricing Analyst",
        "Data Quality ETL SQL Analyst",
        "Prompt Engineer AI GenAI Analyst"
    ]
    tasks = [(q, loc) for q in grouped_queries for loc in ["Hyderabad", "Bengaluru", "India"]]
    jobs = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures = [ex.submit(_fetch_linkedin_query, q, loc) for q, loc in tasks]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def _fetch_ddg_dork(dork_query, site_label, default_company):
    found = []
    try:
        resp = requests.post(
            "https://html.duckduckgo.com/html/",
            data={"q": dork_query, "df": "d"},
            headers=HEADERS,
            timeout=7
        )
        if resp.status_code != 200:
            return found
        soup = BeautifulSoup(resp.text, "html.parser")
        for res in soup.select("div.result"):
            a_tag = res.select_one("a.result__a")
            snip_tag = res.select_one("a.result__snippet")
            if not a_tag:
                continue
            raw_href = a_tag.get("href", "")
            if "uddg=" in raw_href:
                parsed = urllib.parse.parse_qs(urllib.parse.urlparse(raw_href).query)
                job_url = parsed.get("uddg", [raw_href])[0]
            else:
                job_url = raw_href
            job_url = job_url.split("?")[0]

            title_txt = a_tag.get_text(" ", strip=True)
            snip_txt = snip_tag.get_text(" ", strip=True) if snip_tag else ""
            combined_txt = f"{title_txt} | {snip_txt}"

            emails = re.findall(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", combined_txt)
            email_note = f" | Recruiter Email: {', '.join(emails)}" if emails else ""

            comp_name = default_company
            host = urllib.parse.urlparse(job_url).netloc.lower()
            path_parts = [p for p in urllib.parse.urlparse(job_url).path.split("/") if p]
            if "darwinbox.in" in host or "zohorecruit" in host:
                comp_name = host.split(".")[0].replace("-", " ").title()
            elif site_label == "Direct-ATS" and path_parts:
                comp_name = path_parts[0].replace("-", " ").title()

            loc_detected = "Unspecified"
            for c in ["Hyderabad", "Bengaluru", "Bangalore", "Remote", "Work From Home", "WFH"]:
                if c.lower() in combined_txt.lower():
                    loc_detected = c
                    break

            title_prefix = "[Recruiter Post] " if site_label == "Linkedin-Post" else ""
            clean_title = title_txt.split(" - ")[0].split(" | ")[0][:105]

            found.append({
                "title": f"{title_prefix}{clean_title}",
                "company": comp_name,
                "location": loc_detected,
                "job_url": job_url,
                "site": site_label,
                "description": combined_txt + email_note
            })
    except Exception:
        pass
    return found


def scrape_linkedin_posts_and_naukri_web():
    post_dorks = [
        'site:linkedin.com/posts ("hiring" OR "looking for") ("data analyst" OR "business analyst" OR "MIS analyst" OR "BI analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("fresher" OR "0-1" OR "entry level")',
        'site:linkedin.com/posts ("hiring" OR "opening") ("product analyst" OR "operations analyst" OR "reporting analyst" OR "power bi analyst") ("Hyderabad" OR "Bengaluru" OR "Remote")',
        'site:linkedin.com/posts ("hiring" OR "looking for") ("risk analyst" OR "financial analyst" OR "KYC analyst" OR "fraud analyst" OR "pricing analyst") ("Hyderabad" OR "Bengaluru" OR "Remote")',
        'site:linkedin.com/posts ("hiring" OR "looking for") ("prompt engineer" OR "AI analyst" OR "GenAI" OR "AI workflow") ("Hyderabad" OR "Bengaluru" OR "Remote") ("fresher" OR "intern")'
    ]
    naukri_dorks = [
        'site:naukri.com/job-listings ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Reporting Analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("0 - 1" OR "0-1" OR "Fresher")',
        'site:naukri.com/job-listings ("Product Analyst" OR "Operations Analyst" OR "Risk Analyst" OR "KYC Analyst" OR "AI Analyst") ("Hyderabad" OR "Bengaluru" OR "Remote") ("0 - 1" OR "0-1" OR "Fresher")'
    ]
    jobs = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = (
            [ex.submit(_fetch_ddg_dork, d, "Linkedin-Post", "LinkedIn Recruiter Post") for d in post_dorks] +
            [ex.submit(_fetch_ddg_dork, d, "Naukri-Web", "Naukri Employer") for d in naukri_dorks]
        )
        for fut in as_completed(futures):
            for item in fut.result():
                if item["site"] == "Linkedin-Post" and ("linkedin.com/posts/" not in item["job_url"] and "linkedin.com/pulse/" not in item["job_url"]):
                    continue
                if item["site"] == "Naukri-Web" and "naukri.com/job-listings" not in item["job_url"]:
                    continue
                jobs.append(item)
    return jobs


def scrape_universal_company_ats():
    ats_dorks = [
        '(site:boards.greenhouse.io OR site:jobs.lever.co OR site:jobs.ashbyhq.com) ("Data Analyst" OR "Business Analyst" OR "Product Analyst" OR "Operations Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:boards.greenhouse.io OR site:jobs.lever.co OR site:jobs.ashbyhq.com) ("Prompt Engineer" OR "AI Analyst" OR "GenAI" OR "Risk Analyst" OR "Financial Analyst" OR "Fraud Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:apply.workable.com OR site:jobs.smartrecruiters.com) ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Reporting Analyst" OR "BI Analyst" OR "Pricing Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")',
        '(site:zohorecruit.in OR site:zohorecruit.com OR site:darwinbox.in) ("Data Analyst" OR "Business Analyst" OR "MIS Analyst" OR "Operations Analyst" OR "KYC Analyst") ("Hyderabad" OR "Bengaluru" OR "Bangalore" OR "Remote")'
    ]

    direct_gh = [
        "razorpay", "phonepe", "groww", "cred", "postman", "browserstack",
        "atlassian", "databricks", "uber", "rippling", "rubrik", "cohesity",
        "chargebee", "freshworks", "zscaler", "nutanix", "okta", "twilio",
        "stripe", "coursera", "scaleai", "agoda", "zomato", "swiggy", "zepto"
    ]
    direct_lever = [
        "meesho", "coindcx", "brightmoney", "licious", "jar", "kukufm",
        "mpl", "navi", "slice", "jupiter", "darwinbox", "highradius",
        "sprinto", "toplyne", "hasura", "atherenergy", "urbancompany"
    ]
    direct_ashby = [
        "perplexity", "replit", "linear", "notion", "vapi", "harvey",
        "elevenlabs", "runwayml", "posthog", "supabase", "deel", "ramp"
    ]

    def _fetch_gh(slug):
        found = []
        try:
            resp = requests.get(f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json().get("jobs", []):
                title = item.get("title", "")
                loc = item.get("location", {}).get("name", "")
                job_url = item.get("absolute_url", "").split("?")[0]
                desc = BeautifulSoup(item.get("content", "") or "", "html.parser").get_text(" ", strip=True)[:4200]
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Greenhouse",
                        "description": desc
                    })
        except Exception:
            pass
        return found

    def _fetch_lever(slug):
        found = []
        try:
            resp = requests.get(f"https://api.lever.co/v0/postings/{slug}?mode=json", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json():
                title = item.get("text", "")
                cats = item.get("categories", {})
                loc = cats.get("location", "") or ", ".join(cats.get("allLocations", []))
                job_url = item.get("hostedUrl", "").split("?")[0]
                desc_plain = item.get("descriptionPlain", "") or ""
                lists_txt = " ".join(
                    BeautifulSoup(l.get("content", ""), "html.parser").get_text(" ", strip=True)
                    for l in item.get("lists", [])
                )
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Lever",
                        "description": f"{desc_plain} {lists_txt}".strip()[:4200]
                    })
        except Exception:
            pass
        return found

    def _fetch_ashby(slug):
        found = []
        try:
            resp = requests.get(f"https://api.ashbyhq.com/posting-api/job-board/{slug}", headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            for item in resp.json().get("jobs", []):
                title = item.get("title", "")
                loc = item.get("location", "") or ("Remote" if item.get("isRemote") else "")
                if item.get("isRemote") and "remote" not in loc.lower():
                    loc = f"Remote ({loc})" if loc else "Remote"
                job_url = item.get("jobUrl", "").split("?")[0]
                if title and job_url:
                    found.append({
                        "title": title,
                        "company": slug.replace("-", " ").title(),
                        "location": loc,
                        "job_url": job_url,
                        "site": "Direct-Ashby",
                        "description": (item.get("descriptionPlain", "") or "")[:4200]
                    })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=12) as ex:
        futures = (
            [ex.submit(_fetch_ddg_dork, q, "Direct-ATS", "Direct Employer") for q in ats_dorks] +
            [ex.submit(_fetch_gh, s) for s in direct_gh] +
            [ex.submit(_fetch_lever, s) for s in direct_lever] +
            [ex.submit(_fetch_ashby, s) for s in direct_ashby]
        )
        for fut in as_completed(futures):
            jobs.extend(fut.result())

    return jobs


def _fetch_jobspy_batch(city, remote_flag, term):
    found = []
    try:
        df = scrape_jobs(
            site_name=["indeed", "naukri"],
            search_term=term,
            location=city,
            is_remote=remote_flag,
            results_wanted=15,
            hours_old=24,
            country_indeed="India"
        )
        if df is not None and not df.empty:
            for _, row in df.iterrows():
                exp_str = str(row.get("experience_range", "") or row.get("min_exp", ""))
                desc_str = str(row.get("description", ""))
                if exp_str and exp_str != "nan":
                    desc_str = f"Portal experience tag: {exp_str} years. " + desc_str
                loc_val = str(row.get("location", city))
                if remote_flag and "remote" not in loc_val.lower() and "work from home" not in loc_val.lower():
                    loc_val = f"Remote ({loc_val})"
                found.append({
                    "title": str(row.get("title", "")),
                    "company": str(row.get("company", "")),
                    "location": loc_val,
                    "job_url": str(row.get("job_url", "")).split("?")[0],
                    "site": str(row.get("site", "Naukri")).capitalize(),
                    "description": desc_str
                })
    except Exception:
        pass
    return found


def scrape_naukri_and_indeed_recent():
    terms = [
        "Data Analyst",
        "Business Analyst",
        "MIS Reporting BI Analyst",
        "Product Operations Risk KYC Analyst",
        "AI Prompt Analyst"
    ]
    targets = [("Hyderabad", False), ("Bengaluru", False), ("India", True)]
    tasks = [(city, rem, term) for city, rem in targets for term in terms]
    jobs = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        futures = [ex.submit(_fetch_jobspy_batch, c, r, t) for c, r, t in tasks]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def _fetch_unstop_term(term):
    found = []
    api_url = f"https://unstop.com/api/public/opportunity/search-result?opportunity=jobs&per_page=20&oppstatus=open&searchTerm={term}"
    try:
        resp = requests.get(api_url, headers=HEADERS, timeout=6)
        if resp.status_code == 200:
            items = resp.json().get("data", {}).get("data", [])
            for item in items:
                title = item.get("title", "")
                org = item.get("organisation", {}).get("name", "Unstop Employer")
                seo_url = item.get("seo_url", "")
                full_url = f"https://unstop.com/{seo_url}" if seo_url and not seo_url.startswith("http") else seo_url
                locs = [l.get("city", "") for l in item.get("jobDetail", {}).get("locations", []) if isinstance(l, dict) and l.get("city")]
                is_online = item.get("region") == "online"
                loc_str = ", ".join(locs) if locs else ("Remote" if is_online else "Unspecified")
                min_exp = item.get("jobDetail", {}).get("min_experience", 0)
                if min_exp and int(min_exp) >= 1:
                    continue
                raw_details = BeautifulSoup(item.get("details", "") or "", "html.parser").get_text(" ", strip=True)[:3000]
                found.append({
                    "title": title,
                    "company": org,
                    "location": loc_str,
                    "job_url": full_url.split("?")[0],
                    "site": "Unstop",
                    "description": f"{title} at {org} in {loc_str} | Min exp: {min_exp} | {raw_details}"
                })
    except Exception:
        pass
    return found


def scrape_unstop_recent():
    unstop_terms = [
        "data+analyst", "business+analyst", "mis+analyst",
        "bi+analyst", "product+analyst", "operations+analyst",
        "financial+analyst", "risk+analyst", "marketing+analyst",
        "supply+chain+analyst", "prompt+engineer", "ai+analyst"
    ]
    jobs = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futures = [ex.submit(_fetch_unstop_term, t) for t in unstop_terms]
        for fut in as_completed(futures):
            jobs.extend(fut.result())
    return jobs


def scrape_instahyre_recent():
    instahyre_headers = {
        **HEADERS,
        "Accept": "application/json",
        "Referer": "https://www.instahyre.com/search-jobs/"
    }

    def _fetch_loc(loc):
        found = []
        api_url = "https://www.instahyre.com/api/v1/job_search/?" + urllib.parse.urlencode({"experience": 0, "location": loc})
        try:
            resp = requests.get(api_url, headers=instahyre_headers, timeout=6)
            if resp.status_code == 200:
                for item in resp.json().get("objects", []):
                    title = item.get("title", "")
                    comp = item.get("employer", {}).get("company_name", "Instahyre Employer")
                    locs = ", ".join(item.get("locations", [])) or ("Remote" if loc == "Work From Home" else loc)
                    rel_url = item.get("public_url", "")
                    full_url = f"https://www.instahyre.com{rel_url}" if rel_url.startswith("/") else rel_url
                    min_exp = item.get("workex_min", 0)
                    if min_exp and int(min_exp) >= 1:
                        continue
                    skills = ", ".join(item.get("skills", []))
                    found.append({
                        "title": title,
                        "company": comp,
                        "location": locs,
                        "job_url": full_url.split("?")[0],
                        "site": "Instahyre",
                        "description": f"{title} at {comp} in {locs} | Min exp: {min_exp} | Skills: {skills}"
                    })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=3) as ex:
        for fut in as_completed([ex.submit(_fetch_loc, l) for l in ["Hyderabad", "Bangalore", "Work From Home"]]):
            jobs.extend(fut.result())
    return jobs


def scrape_wellfound_recent():
    urls = [
        "https://wellfound.com/role/l/data-analyst/bangalore",
        "https://wellfound.com/role/l/data-analyst/hyderabad",
        "https://wellfound.com/role/r/data-analyst",
        "https://wellfound.com/role/l/business-analyst/bangalore",
        "https://wellfound.com/role/l/business-analyst/hyderabad",
        "https://wellfound.com/role/r/business-analyst",
        "https://wellfound.com/role/l/product-analyst/bangalore",
        "https://wellfound.com/role/l/operations-analyst/bangalore",
        "https://wellfound.com/role/l/artificial-intelligence-engineer/bangalore",
        "https://wellfound.com/role/r/artificial-intelligence-engineer"
    ]

    def _fetch_wf(url):
        found = []
        try:
            resp = requests.get(url, headers=HEADERS, timeout=6)
            if resp.status_code != 200:
                return found
            soup = BeautifulSoup(resp.text, "html.parser")
            next_script = soup.find("script", id="__NEXT_DATA__")
            if next_script and next_script.string:
                data = json.loads(next_script.string)
                apollo = data.get("props", {}).get("pageProps", {}).get("apolloState", {}).get("data", {})
                for _, val in apollo.items():
                    if isinstance(val, dict) and val.get("__typename") == "JobListing":
                        title = val.get("title", "")
                        slug = val.get("slug", "")
                        jid = val.get("id", "")
                        loc_names = ", ".join(val.get("locationNames", [])) or ("Remote" if val.get("remote") else "India")
                        if val.get("remote") and "remote" not in loc_names.lower():
                            loc_names = f"Remote ({loc_names})"
                        desc = BeautifulSoup(val.get("description", ""), "html.parser").get_text(" ", strip=True)[:3500]
                        job_link = f"https://wellfound.com/jobs/{jid}-{slug}" if (jid and slug) else url
                        if title:
                            found.append({
                                "title": title,
                                "company": "Wellfound Startup",
                                "location": loc_names,
                                "job_url": job_link.split("?")[0],
                                "site": "Wellfound",
                                "description": desc or f"{title} startup role in {loc_names}"
                            })
        except Exception:
            pass
        return found

    jobs = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for fut in as_completed([ex.submit(_fetch_wf, u) for u in urls]):
            jobs.extend(fut.result())
    return jobs


def evaluate_job(job, rag_context):
    jd_text = (job.get("description") or "").strip()
    is_post_note = (
        "NOTE: This entry comes from a LinkedIn Recruiter Hiring Post. Extract the actual hiring company and role from the post text, and include any recruiter email or application instruction in company_trust_note."
        if job.get("site") == "Linkedin-Post" else ""
    )

    prompt = f"""
You are a senior career screener and company authenticity investigator for a 2025 B.Tech fresher in India.
{is_post_note}

RETRIEVED CANDIDATE PROFILE, RESUME VARIANTS & PROJECT EVIDENCE (VIA RAG):
{rag_context}

JOB DETAILS:
Title: {job['title']}
Company (Raw): {job['company']}
Location: {job['location']}
Source: {job['site']}
URL: {job['job_url']}
FULL JOB DESCRIPTION / POST TEXT (LENGTH: {len(jd_text)} chars):
{jd_text[:4200]}

STRICT AUDIT RULES (REJECT IF ANY FAIL):
1. ZERO-TOLERANCE EXPERIENCE CHECK:
   - For AI / Prompt / GenAI roles (AI_Workflow): MUST BE STRICTLY **0 EXPERIENCE** (Fresher / Intern / Entry-level). Reject if 1+ year experience is required.
   - For Analyst roles (Data, Business, MIS, BI, Power BI, Product, Operations, Financial, Credit, Risk, Fraud, KYC, Investigation, Marketing, Growth, Supply Chain, Pricing, Catalog, Data Quality, ETL, Graduate/Trainee Analyst): Must be **0-1 year** (Fresher / Intern / Entry-level / Associate). Reject if 2+ years or 1-3+ years experience is required. (Note: If a Naukri header says '0-2' or '1-2', only accept if the JD body explicitly allows 0-1 YOE freshers.)
2. LOCATION RULE (STRICT):
   - **Hyderabad / Telangana** OR **Bengaluru / Karnataka**: Allowed for **On-site, Hybrid, OR Remote**.
   - **Any other Indian city or state** (Pune, Mumbai, Delhi NCR, Chennai, Kolkata, etc.): Strictly allowed **ONLY IF 100% Remote / Work From Home**. Reject if on-site or hybrid outside Hyderabad/Bengaluru!
3. COMPANY AUTHENTICITY & ANTI-SCAM FILTER:
   - Reject third-party staffing agencies/consultancies, NGOs/Foundations, pay-for-training institutes, Google Form/WhatsApp fee funnels, or unpaid/low-stipend (< Rs 10,000/month) internships.
4. SKILL & RESUME VARIANT ROUTING:
   - Match against candidate's SQL, Python (Pandas, NumPy), Power BI (DAX, Power Query), Excel, ETL, and Gemini/RAG skills. Reject heavy SDE (Java/C++/Full Stack/DevOps) or ML model training from scratch.
   - Select the single best domain resume variant:
     * DA_BFSI (Gadusu_Pavan_DA_BFSI.pdf)
     * DA_Retail (Gadusu_Pavan_DA_Retail.pdf)
     * DA_Consulting (Gadusu_Pavan_DA_Consulting.pdf)
     * DA_Healthcare (Gadusu_Pavan_DA_Healthcare.pdf)
     * AI_Workflow (PAVAN_KUMAR_GADUSU_AI.pdf)

Return ONLY valid JSON:
{{
  "is_match": true or false,
  "verified_company": "Actual hiring company name",
  "company_trust_note": "1 short line verifying employer authenticity (and recruiter email if from a LinkedIn post)",
  "recommended_resume": "Exact resume variant & filename from the 5 options above",
  "ats_score": integer 0-100,
  "fit_reason": "2 crisp sentences explaining genuine fresher eligibility, Hyd/Blr/Remote location compliance, and skill alignment",
  "tailored_pitch": "1 punchy sentence referencing the candidate's exact retrieved project/metric or 'How I Work' trait",
  "missing_jd_skills": "Comma-separated JD skills not currently in his resume, or 'None - 100% covered'"
}}
"""
    models_to_try = [
        ("gemini-2.5-flash-lite", 3.0),
        ("gemini-2.5-flash", 4.0)
    ]
    for model_name, wait_sec in models_to_try:
        try:
            pace_gemini_call(min_interval=4.2)
            response = client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    temperature=0.15
                )
            )
            raw_json = (response.text or "").strip()
            raw_json = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_json, flags=re.MULTILINE)
            return json.loads(raw_json)
        except Exception as e:
            err_str = str(e)
            if "429" in err_str:
                time.sleep(wait_sec * 2)
            else:
                print(f"Model {model_name} error: {err_str[:160]}")
                time.sleep(1.0)
    return {"is_match": False, "api_error": True, "fit_reason": "API rate limit/error"}


def send_telegram_alert(job, ai_data):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        print("Skipping Telegram alert: missing bot token or chat ID.")
        return

    comp_name = ai_data.get("verified_company") or job["company"]
    trust_note = ai_data.get("company_trust_note", "Verified Employer")
    pitch = ai_data.get("tailored_pitch", "")
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    md_msg = (
        f"🎯 *{job['title']}* at *{comp_name}*\n"
        f"🛡️ Company Check: _{trust_note}_\n"
        f"📍 Location: {job['location']} ({job['site']})\n"
        f"📄 Use Resume: *{ai_data.get('recommended_resume', 'DA_Consulting')}*\n"
        f"📊 Match Score: *{ai_data['ats_score']}%*\n"
        f"💡 Fit: {ai_data['fit_reason']}\n"
        f"🚀 RAG Pitch: _{pitch}_\n"
        f"➕ Missing JD Skills: _{ai_data.get('missing_jd_skills', 'None')}_\n"
        f"🔗 [Apply / View Post]({job['job_url']})"
    )

    plain_msg = (
        f"🎯 {job['title']} at {comp_name}\n"
        f"🛡️ Company Check: {trust_note}\n"
        f"📍 Location: {job['location']} ({job['site']})\n"
        f"📄 Use Resume: {ai_data.get('recommended_resume', 'DA_Consulting')}\n"
        f"📊 Match Score: {ai_data['ats_score']}%\n"
        f"💡 Fit: {ai_data['fit_reason']}\n"
        f"🚀 RAG Pitch: {pitch}\n"
        f"➕ Missing JD Skills: {ai_data.get('missing_jd_skills', 'None')}\n"
        f"🔗 Link: {job['job_url']}"
    )

    for attempt in range(3):
        try:
            resp = requests.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": md_msg,
                    "parse_mode": "Markdown",
                    "disable_web_page_preview": True
                },
                timeout=12
            )
            if resp.status_code == 200:
                time.sleep(0.35)
                return
            resp_plain = requests.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": plain_msg,
                    "disable_web_page_preview": True
                },
                timeout=12
            )
            if resp_plain.status_code == 200:
                time.sleep(0.35)
                return
        except Exception as e:
            print(f"Telegram retry {attempt + 1}/3 failed: {e}")
            time.sleep(1.5 * (attempt + 1))


def process_single_job(job, rag_items):
    rag_context = retrieve_rag_context(rag_items, job["title"], job["description"], top_k=4)
    ai_data = evaluate_job(job, rag_context)
    return job, ai_data


def run():
    t0 = time.time()
    _, curr_ist = is_within_active_hours()

    cleanup_legacy_files()
    normalize_csv_tables()
    seen = load_seen()
    rag_items = get_or_build_rag_index()
    print(f"[{curr_ist}] Loaded {len(seen)} seen jobs | RAG chunks active: {len(rag_items)}")

    try:
        scrapers = [
            scrape_universal_company_ats,
            scrape_linkedin_recent,
            scrape_linkedin_posts_and_naukri_web,
            scrape_naukri_and_indeed_recent,
            scrape_unstop_recent,
            scrape_instahyre_recent,
            scrape_wellfound_recent
        ]
        all_jobs = []
        with ThreadPoolExecutor(max_workers=7) as executor:
            futures = [executor.submit(fn) for fn in scrapers]
            for fut in as_completed(futures):
                try:
                    all_jobs.extend(fut.result())
                except Exception as e:
                    print(f"Scraper thread error: {e}")

        portal_counts = {}
        for j in all_jobs:
            portal_counts[j["site"]] = portal_counts.get(j["site"], 0) + 1
        print(f"Raw fetched per portal ({time.time() - t0:.1f}s): {portal_counts}")

        unseen_jobs = []
        batch_urls = set()
        for job in all_jobs:
            url = job.get("job_url", "")
            if url and url not in seen and url not in batch_urls:
                batch_urls.add(url)
                unseen_jobs.append(job)

        print(f"Total raw fetched: {len(all_jobs)} | New unseen: {len(unseen_jobs)}")

        candidates_to_fetch = []
        rejected_count = 0
        silently_dropped = 0

        for job in unseen_jobs:
            if is_blacklisted_entity(job):
                seen[job["job_url"]] = True
                silently_dropped += 1
                continue

            ok, reason = pre_filter_before_fetch(job)
            if not ok:
                save_rejected_to_csv(job, "Pre-Filter", reason)
                seen[job["job_url"]] = True
                rejected_count += 1
            else:
                candidates_to_fetch.append(job)

        with ThreadPoolExecutor(max_workers=6) as executor:
            fetched_jobs = list(executor.map(fetch_full_jd, candidates_to_fetch))

        ai_candidates = []
        for job in fetched_jobs:
            ok, reason = passes_full_jd_filters(job)
            if not ok:
                save_rejected_to_csv(job, "JD Hard Filter", reason)
                seen[job["job_url"]] = True
                rejected_count += 1
            else:
                ai_candidates.append(job)

        # Cap per-run AI evaluations so free-tier RPM/RPD limits stay clean; remaining unseen jobs carry over to next 15-min run
        batch_to_eval = ai_candidates[:MAX_AI_JOBS_PER_RUN]
        if len(ai_candidates) > MAX_AI_JOBS_PER_RUN:
            print(f"Evaluating {len(batch_to_eval)} of {len(ai_candidates)} AI candidates this cycle (rest queued for next run).")

        sent_count = 0
        if batch_to_eval:
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(process_single_job, job, rag_items) for job in batch_to_eval]
                for fut in as_completed(futures):
                    job, ai_data = fut.result()
                    url = job["job_url"]
                    if ai_data.get("api_error"):
                        continue
                    seen[url] = True
                    score = ai_data.get("ats_score", 0)
                    if ai_data.get("is_match") and score >= 80:
                        send_telegram_alert(job, ai_data)
                        save_job_to_csv(job, ai_data)
                        sent_count += 1
                        print(f"Sent & Logged ({job['site']}): {job['title']} at {ai_data.get('verified_company', job['company'])}")
                    else:
                        save_rejected_to_csv(job, "AI Audit", ai_data.get("fit_reason", "Below 80% threshold or ineligible"), score)
                        rejected_count += 1

        rotate_and_send_csv_if_full(CSV_FILE, ACCEPTED_HEADERS, "Accepted Jobs Log (jobs_log.csv)")
        rotate_and_send_csv_if_full(REJECTED_CSV_FILE, REJECTED_HEADERS, "Rejected Jobs Audit Log (rejected_jobs_log.csv)")
        print(
            f"Run complete in {time.time() - t0:.1f}s. Sent & Logged: {sent_count} | "
            f"Rejected & Logged: {rejected_count} | "
            f"Silently Dropped (Blacklisted): {silently_dropped}"
        )
    finally:
        save_seen(seen)


if __name__ == "__main__":
    run()

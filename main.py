import os
import re
import csv
import json
import math
import time
import hashlib
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
import requests
from bs4 import BeautifulSoup
from jobspy import scrape_jobs
from google import genai
from google.genai import types

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

if not GEMINI_API_KEY:
    raise RuntimeError("Missing GEMINI_API_KEY environment variable.")

client = genai.Client(api_key=GEMINI_API_KEY)

SEEN_FILE = "seen_jobs.json"
CSV_FILE = "jobs_log.csv"
REJECTED_CSV_FILE = "rejected_jobs_log.csv"
HISTORICAL_CSV_FILE = "historical_seen_jobs.csv"
KB_FILE = "knowledge_base/profile.md"
RAG_INDEX_FILE = "rag_index.json"
MAX_CSV_BYTES = 512 * 1024  # 512 KB rotation threshold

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
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9"
}

TARGET_ROLES = [
    "Data Analyst",
    "Associate Data Analyst",
    "Business Analyst",
    "MIS Analyst",
    "Reporting Analyst",
    "Graduate Analyst",
    "Prompt Engineer",
    "AI Analyst",
    "AI Workflow"
]

ALLOWED_CITIES = [
    "bengaluru", "bangalore", "karnataka", "whitefield",
    "electronic city", "manyata", "bellandur", "marathahalli", "koramangala", "hsr",
    "hyderabad", "telangana", "secunderabad", "cyberabad", "hitech city", "gachibowli",
    "madhapur", "kondapur", "kukatpally", "banjara hills", "jubilee hills"
]

DISALLOWED_CITIES = [
    "pune", "mumbai", "navi mumbai", "thane",
    "delhi", "new delhi", "gurugram", "gurgaon", "noida", "greater noida",
    "chennai", "kolkata", "ahmedabad", "jaipur", "kochi", "chandigarh", "indore"
]

SCAM_AND_AGENCY_KEYWORDS = [
    # Generic Scam, Fee, Google Form & WhatsApp Funnel Signals
    "registration fee", "security deposit", "training fee", "pay for training",
    "refundable deposit", "unpaid internship", "no stipend", "without stipend",
    "pay after placement", "course fee", "enrollment fee", "laptop deposit",
    "whatsapp", "forms.gle", "docs.google.com/forms", "google form",
    "recruitment services", "placement consultancy", "manpower consultancy",
    "staffing consultancy", "staffing and workforce", "workforce solutions",
    "foundation", "ngo", "societies registration", "mentoria",
    # Third-Party Staffing & Recruiting Agencies
    "agnescole", "cbv & associates", "cornixe", "honhr", "hrm counsel",
    "iassess", "jobsphere", "lancesoft", "lineupx", "medinex",
    "net connect", "pipraiser", "pipraisers", "stovl consulting",
    "talent & sales consulting", "talentconnect",
    # EdTech, Virtual Internship Mills & Non-Corporate Funnels
    "accompany akki", "college kaksha", "ekstep", "future interns",
    "get set learn", "imarticus", "inamigos", "innoknowvex", "internovo",
    "milaap", "outlier", "queens of change", "she can foundation",
    "skillorbit", "smile foundation", "weintern", "zetheta",
    # Unverified Micro-Entities & Obscure Shell Names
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
    "architect", "vp ", "avp", "ii", "iii", "staff ", "specialist ii", "consultant ii"
]

ENTRY_TITLE_WHITELIST = [
    "fresher", "intern", "internship", "trainee", "apprentice",
    "graduate", "entry level", "entry-level", "junior", "jr.", "associate"
]

OLD_POST_KEYWORDS = [
    "1 day ago", "days ago", "1 week ago", "weeks ago",
    "1 month ago", "months ago", "1 year ago", "years ago", "yesterday"
]

FALLBACK_PROFILE_CONTEXT = """
CANDIDATE: 2025 B.Tech ECE Graduate | Hyderabad / Telangana, Bengaluru / Karnataka, or Remote Only
HOW I WORK: Root-cause auditing over blind deletion (separating accepted vs rejected audit tables), zero-cost automated system builder, strict relational schema enforcement, human-in-the-loop AI verification.
RESUME 1 — DATA & AI ANALYST (0-1 YOE): Data Analyst, Business Analyst, MIS, BI, Operations/Product Analyst | SQL (MySQL, Window Functions, CTEs), Python (Pandas, NumPy), Power BI (DAX), Excel | 525K+ Retail Sales Leakage, $435.7M Loan Risk Dashboard, AI Data Cleaning Agent (9,993 rows), Personal UPI Cash-Flow Analytics.
RESUME 2 — AI WORKFLOW & SYSTEMS BUILDER (Strictly 0 YOE): Prompt Engineer, AI Workflow Automation, GenAI Operations, AI Analyst | Gemini API (JSON, Function Calling), Hybrid RAG (gemini-embedding-001 + lexical scoring), GitHub Actions, Multi-threaded Python pipelines.
"""


def get_ist_now():
    ist = timezone(timedelta(hours=5, minutes=30))
    return datetime.now(ist).strftime("%Y-%m-%d %I:%M %p IST")


def is_within_active_hours():
    ist = timezone(timedelta(hours=5, minutes=30))
    now_dt = datetime.now(ist)
    if now_dt.hour < 8 or (now_dt.hour == 8 and now_dt.minute < 30):
        return False, now_dt.strftime("%I:%M %p IST")
    if now_dt.hour > 23 or (now_dt.hour == 23 and now_dt.minute > 20):
        return False, now_dt.strftime("%I:%M %p IST")
    return True, now_dt.strftime("%I:%M %p IST")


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


def cosine_sim(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    return dot / (norm_a * norm_b + 1e-9)


def get_or_build_rag_index():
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
        try:
            emb = client.models.embed_content(
                model="gemini-embedding-001",
                contents=ch
            ).embeddings[0].values
            items.append({"text": ch, "embedding": emb})
            time.sleep(0.1)
        except Exception as e:
            print(f"Embedding error: {e}")

    if items:
        with open(RAG_INDEX_FILE, "w", encoding="utf-8") as f:
            json.dump({"hash": kb_hash, "items": items}, f)
        print(f"Built & cached RAG index with {len(items)} chunks.")
    return items


def retrieve_rag_context(rag_items, job_title, job_desc, top_k=4):
    if not rag_items:
        return FALLBACK_PROFILE_CONTEXT
    try:
        query_text = f"{job_title}\n{job_desc[:1500]}"
        q_emb = client.models.embed_content(
            model="gemini-embedding-001",
            contents=query_text
        ).embeddings[0].values

        q_tokens = set(re.findall(r"[a-z0-9\+\#]+", query_text.lower()))
        scored = []
        for it in rag_items:
            sem = cosine_sim(q_emb, it["embedding"])
            c_tokens = set(re.findall(r"[a-z0-9\+\#]+", it["text"].lower()))
            lex = len(q_tokens & c_tokens) / (len(q_tokens) + 1.0)
            hybrid_score = 0.85 * sem + 0.15 * lex
            scored.append((hybrid_score, it["text"]))

        scored.sort(key=lambda x: x[0], reverse=True)
        hard_rules = rag_items[0]["text"]
        top_chunks = [t for _, t in scored[:top_k] if t != hard_rules]
        return hard_rules + "\n\n---\n\n" + "\n\n---\n\n".join(top_chunks[:top_k])
    except Exception as e:
        print(f"RAG retrieval fallback: {e}")
        return FALLBACK_PROFILE_CONTEXT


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
    recent_urls = list(seen_dict.keys())[-6000:]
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
        ai_data.get("recommended_resume", "DA Resume"),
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
        print(f"Skipping rotation for {file_path}: Telegram credentials missing.")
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
    except Exception as e:
        print(f"Timestamp read error for {file_path}: {e}")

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
                timeout=20
            )
        if resp.status_code == 200:
            os.remove(file_path)
            with open(file_path, "w", newline="", encoding="utf-8-sig") as f:
                csv.writer(f).writerow(headers)
            print(f"Rotated & archived {download_filename} to Telegram.")
        else:
            print(f"Telegram document upload failed ({resp.status_code}): {resp.text}")
    except Exception as e:
        print(f"CSV rotation error for {file_path}: {e}")


def is_blacklisted_entity(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    return any(scam in f"{c_low} {t_low}" for scam in SCAM_AND_AGENCY_KEYWORDS)


def pre_filter_before_fetch(job):
    t_low = (job.get("title") or "").lower()
    l_low = (job.get("location") or "").lower()
    u_low = (job.get("job_url") or "").lower()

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
        "business intelligence", "data"
    ]
    if not any(rk in t_low for rk in role_keywords):
        return False, f"Title outside target DA/AI tracks: {job.get('title')}"

    is_allowed_city = any(city in l_low for city in ALLOWED_CITIES)
    is_remote = any(w in f"{l_low} {t_low}" for w in ["remote", "work from home", "wfh"])
    has_other_city = any(dc in l_low for dc in DISALLOWED_CITIES)

    if has_other_city and not (is_allowed_city or is_remote):
        return False, f"Outside Hyd/Blr/Remote: {job.get('location')}"
    if not (is_allowed_city or is_remote):
        return False, f"Location not Hyd, Blr, or Remote: {job.get('location')}"

    return True, "OK"


def fetch_full_jd(job):
    job_url = job.get("job_url", "")
    site = job.get("site", "")
    if site != "Linkedin" or len(job.get("description", "")) >= 300:
        return job
    try:
        time.sleep(0.35)
        id_match = re.search(r"(\d{8,12})", job_url)
        target_url = (
            f"https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{id_match.group(1)}"
            if id_match else job_url
        )
        resp = requests.get(target_url, headers=HEADERS, timeout=8)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            desc = soup.select_one(
                "div.show-more-less-html__markup, div.description__text, section.description"
            )
            if desc:
                job["description"] = desc.get_text(" ", strip=True)[:4500]
    except Exception:
        pass
    return job


def passes_full_jd_filters(job):
    t_low = (job.get("title") or "").lower()
    c_low = (job.get("company") or "").lower()
    l_low = (job.get("location") or "").lower()
    d_low = (job.get("description") or "").lower()
    combined = f"{t_low} {l_low} {d_low}"

    if any(old_kw in combined for old_kw in OLD_POST_KEYWORDS):
        return False, "Not posted in current window (1+ day/week/month old)"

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

    if len(d_low.strip()) < 80:
        if not any(ew in t_low for ew in ENTRY_TITLE_WHITELIST):
            return False, "Full JD unreadable/blocked and title does not explicitly state Fresher/Intern/Trainee/Associate"

    return True, "OK"


def scrape_linkedin_recent():
    queries = [
        "Data Analyst Fresher", "Associate Data Analyst", "Business Analyst Fresher",
        "MIS Analyst", "Reporting Analyst", "Graduate Analyst",
        "Prompt Engineer", "AI Analyst", "AI Workflow"
    ]
    jobs = []
    for q in queries:
        for loc in ["Hyderabad", "Bengaluru", "India"]:
            params = {"keywords": q, "location": loc, "f_TPR": "r3600", "f_E": "1,2"}
            if loc == "India":
                params["f_WT"] = "2"
            url = "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search?" + urllib.parse.urlencode(params)
            try:
                resp = requests.get(url, headers=HEADERS, timeout=8)
                if resp.status_code != 200:
                    continue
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
                    jobs.append({
                        "title": title_el.get_text(strip=True),
                        "company": comp_el.get_text(strip=True),
                        "location": loc_val,
                        "job_url": link_el["href"].split("?")[0],
                        "site": "Linkedin",
                        "description": ""
                    })
                time.sleep(0.15)
            except Exception as e:
                print(f"LinkedIn error ({q}-{loc}): {e}")
    return jobs


def scrape_naukri_recent():
    jobs = []
    naukri_terms = [
        "Data Analyst",
        "Business Analyst",
        "MIS Analyst",
        "Reporting Analyst",
        "AI Analyst",
        "Prompt Engineer"
    ]
    search_targets = [
        ("Hyderabad", False),
        ("Bengaluru", False),
        ("Work From Home", True)
    ]
    for city, remote_flag in search_targets:
        for term in naukri_terms:
            try:
                df = scrape_jobs(
                    site_name=["naukri"],
                    search_term=term,
                    location=city,
                    is_remote=remote_flag,
                    results_wanted=20,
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
                        jobs.append({
                            "title": str(row.get("title", "")),
                            "company": str(row.get("company", "")),
                            "location": loc_val,
                            "job_url": str(row.get("job_url", "")).split("?")[0],
                            "site": "Naukri",
                            "description": desc_str
                        })
                time.sleep(1.5)
            except Exception as e:
                print(f"Naukri error ({city}-{term}): {e}")
                time.sleep(2.0)
    return jobs


def scrape_unstop_recent():
    jobs = []
    unstop_terms = [
        "data+analyst", "business+analyst", "mis+analyst",
        "reporting+analyst", "prompt+engineer", "ai+analyst"
    ]
    for term in unstop_terms:
        api_url = f"https://unstop.com/api/public/opportunity/search-result?opportunity=jobs&per_page=15&oppstatus=open&searchTerm={term}"
        try:
            resp = requests.get(api_url, headers=HEADERS, timeout=8)
            if resp.status_code == 200:
                data = resp.json()
                items = data.get("data", {}).get("data", [])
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
                    jobs.append({
                        "title": title,
                        "company": org,
                        "location": loc_str,
                        "job_url": full_url.split("?")[0],
                        "site": "Unstop",
                        "description": f"{title} at {org} in {loc_str} | Min exp: {min_exp} | Fresher eligibility verified via Unstop API."
                    })
        except Exception as e:
            print(f"Unstop error ({term}): {e}")
    return jobs


def scrape_instahyre_recent():
    jobs = []
    instahyre_headers = {
        **HEADERS,
        "Accept": "application/json",
        "Referer": "https://www.instahyre.com/search-jobs/"
    }
    locations = ["Hyderabad", "Bangalore", "Work From Home"]
    for loc in locations:
        params = {"experience": 0, "location": loc}
        api_url = "https://www.instahyre.com/api/v1/job_search/?" + urllib.parse.urlencode(params)
        try:
            resp = requests.get(api_url, headers=instahyre_headers, timeout=8)
            if resp.status_code == 200:
                data = resp.json()
                for item in data.get("objects", []):
                    title = item.get("title", "")
                    comp = item.get("employer", {}).get("company_name", "Instahyre Employer")
                    locs = ", ".join(item.get("locations", [])) or ("Remote" if loc == "Work From Home" else loc)
                    rel_url = item.get("public_url", "")
                    full_url = f"https://www.instahyre.com{rel_url}" if rel_url.startswith("/") else rel_url
                    min_exp = item.get("workex_min", 0)
                    if min_exp and int(min_exp) >= 1:
                        continue
                    skills = ", ".join(item.get("skills", []))
                    jid = item.get("id")
                    desc_text = f"{title} at {comp} in {locs} | Min exp: {min_exp} | Skills: {skills}"
                    if jid:
                        try:
                            d_resp = requests.get(
                                f"https://www.instahyre.com/api/v1/employer_public_jobs/{jid}",
                                headers=instahyre_headers,
                                timeout=6
                            )
                            if d_resp.status_code == 200:
                                raw_html = d_resp.json().get("description", "")
                                if raw_html:
                                    desc_text += " | " + BeautifulSoup(raw_html, "html.parser").get_text(" ", strip=True)[:3500]
                        except Exception:
                            pass
                    jobs.append({
                        "title": title,
                        "company": comp,
                        "location": locs,
                        "job_url": full_url.split("?")[0],
                        "site": "Instahyre",
                        "description": desc_text
                    })
        except Exception as e:
            print(f"Instahyre error ({loc}): {e}")
    return jobs


def scrape_wellfound_recent():
    jobs = []
    urls = [
        "https://wellfound.com/role/l/data-analyst/bangalore",
        "https://wellfound.com/role/l/data-analyst/hyderabad",
        "https://wellfound.com/role/r/data-analyst",
        "https://wellfound.com/role/l/business-analyst/bangalore",
        "https://wellfound.com/role/l/business-analyst/hyderabad",
        "https://wellfound.com/role/r/business-analyst",
        "https://wellfound.com/role/l/artificial-intelligence-engineer/bangalore",
        "https://wellfound.com/role/r/artificial-intelligence-engineer"
    ]
    for url in urls:
        try:
            resp = requests.get(url, headers=HEADERS, timeout=8)
            if resp.status_code != 200:
                continue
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
                            jobs.append({
                                "title": title,
                                "company": "Wellfound Startup",
                                "location": loc_names,
                                "job_url": job_link.split("?")[0],
                                "site": "Wellfound",
                                "description": desc or f"{title} startup role in {loc_names}"
                            })
        except Exception as e:
            print(f"Wellfound error ({url}): {e}")
    return jobs


def evaluate_job(job, rag_context):
    jd_text = (job.get("description") or "").strip()
    prompt = f"""
You are a senior career screener and company authenticity investigator for a 2025 B.Tech fresher in India.

RETRIEVED CANDIDATE PROFILE, HOW I WORK & PROJECT EVIDENCE (VIA RAG):
{rag_context}

JOB DETAILS:
Title: {job['title']}
Company (Raw): {job['company']}
Location: {job['location']}
Source: {job['site']}
URL: {job['job_url']}
FULL JOB DESCRIPTION & SUMMARY (LENGTH: {len(jd_text)} chars):
{jd_text[:4200]}

STRICT AUDIT RULES (REJECT IF ANY FAIL):
1. ZERO-TOLERANCE EXPERIENCE CHECK (READ EVERY BULLET IN SUMMARY & JD):
   - For AI / Prompt / GenAI roles (Track B): MUST BE STRICTLY **0 EXPERIENCE** (Fresher / Intern / Entry-level). If the JD or summary mentions 1+ year, 1-2 years, or prior industry experience, set is_match = false!
   - For Data / Business / MIS Analyst roles (Track A): Must be **0-1 year** (Fresher / Intern / Entry-level). Reject if JD or summary requires "2 years", "3 years", "5 years of hands-on experience", "1-3 years", or any 2+ years requirement! (Note: If a Naukri header says '0-2' or '1-2', only accept if the JD body explicitly allows 0-1 YOE freshers.)
2. LOCATION RULE (STRICT):
   - Must be On-site/Hybrid in **Hyderabad / Telangana** OR **Bengaluru / Karnataka**, OR **100% Remote / Work From Home**.
   - Reject on-site/hybrid jobs in Pune, Mumbai, Delhi, Gurugram, Noida, Chennai, Kolkata, etc.
3. COMPANY AUTHENTICITY & ANTI-SCAM FILTER:
   - Reject third-party staffing agencies/consultancies (e.g., LanceSoft, JobSPhere, TalentConnect, manpower firms), NGOs/Foundations, pay-for-training institutes, Google Form/WhatsApp funnels, or unpaid/low-stipend (< Rs 10,000/month) internships.
4. ROLE FIT (TWO TRACKS):
   - Track A (DA Resume -> Gadusu_Pavan_Resume_AI_DA.pdf): Data Analyst, Business Analyst, MIS Analyst, Reporting Analyst, Operations Analyst, BI Analyst, Product Analyst using SQL, Python, Power BI, Excel.
   - Track B (AI Resume -> PAVAN KUMAR GADUSU AI.pdf): Prompt Engineer, AI Workflow Specialist, GenAI Operations, AI Analyst. MUST NOT require heavy DSA, Java/C++, backend software engineering, or training ML/DL models from scratch!

Return ONLY valid JSON:
{{
  "is_match": true or false,
  "verified_company": "Actual company name",
  "company_trust_note": "1 short line verifying why this company is genuine",
  "recommended_resume": "DA Resume (Gadusu_Pavan_Resume_AI_DA.pdf)" or "AI Workflow Resume (PAVAN KUMAR GADUSU AI.pdf)",
  "ats_score": integer 0-100,
  "fit_reason": "2 crisp sentences explaining genuine fresher eligibility from full JD/summary, Hyderabad/Bengaluru/Remote location, and zero heavy coding",
  "tailored_pitch": "1 punchy sentence referencing the candidate's exact retrieved project/metric or 'How I Work' trait that best proves fit for this JD",
  "missing_jd_skills": "Comma-separated JD skills not currently in his resume, or 'None - 100% covered'"
}}
"""
    models_to_try = [
        ("gemini-3.5-flash-lite", 1.5),
        ("gemini-3.5-flash-lite", 3.0),
        ("gemini-3-flash-preview", 2.0),
        ("gemini-3.5-flash", 2.0)
    ]
    for model_name, wait_sec in models_to_try:
        try:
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
            print(f"Model {model_name} error: {e}")
            time.sleep(wait_sec)
    return {"is_match": False, "api_error": True, "fit_reason": "API timeout/error"}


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
        f"📄 Use Resume: *{ai_data.get('recommended_resume', 'DA Resume')}*\n"
        f"📊 Match Score: *{ai_data['ats_score']}%*\n"
        f"💡 Fit: {ai_data['fit_reason']}\n"
        f"🚀 RAG Pitch: _{pitch}_\n"
        f"➕ Missing JD Skills: _{ai_data.get('missing_jd_skills', 'None')}_\n"
        f"🔗 [Apply Directly Here]({job['job_url']})"
    )
    resp = requests.post(
        url,
        json={
            "chat_id": TELEGRAM_CHAT_ID,
            "text": md_msg,
            "parse_mode": "Markdown",
            "disable_web_page_preview": True
        },
        timeout=15
    )
    if resp.status_code != 200:
        plain_msg = (
            f"🎯 {job['title']} at {comp_name}\n"
            f"🛡️ Company Check: {trust_note}\n"
            f"📍 Location: {job['location']} ({job['site']})\n"
            f"📄 Use Resume: {ai_data.get('recommended_resume', 'DA Resume')}\n"
            f"📊 Match Score: {ai_data['ats_score']}%\n"
            f"💡 Fit: {ai_data['fit_reason']}\n"
            f"🚀 RAG Pitch: {pitch}\n"
            f"➕ Missing JD Skills: {ai_data.get('missing_jd_skills', 'None')}\n"
            f"🔗 Apply: {job['job_url']}"
        )
        fallback_resp = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": plain_msg,
                "disable_web_page_preview": True
            },
            timeout=15
        )
        if fallback_resp.status_code != 200:
            print(f"Telegram send error: {fallback_resp.status_code} - {fallback_resp.text}")


def process_single_job(job, rag_items):
    rag_context = retrieve_rag_context(rag_items, job["title"], job["description"], top_k=4)
    ai_data = evaluate_job(job, rag_context)
    return job, ai_data


def run():
    active, curr_ist = is_within_active_hours()
    if not active:
        print(f"Outside active hours (8:30 AM - 11:20 PM IST). Current IST: {curr_ist}. Exiting immediately.")
        return

    cleanup_legacy_files()
    normalize_csv_tables()
    seen = load_seen()
    rag_items = get_or_build_rag_index()
    print(f"[{curr_ist}] Loaded {len(seen)} seen jobs | RAG chunks active: {len(rag_items)}")

    scrapers = [
        scrape_linkedin_recent,
        scrape_naukri_recent,
        scrape_unstop_recent,
        scrape_instahyre_recent,
        scrape_wellfound_recent
    ]
    all_jobs = []
    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(fn) for fn in scrapers]
        for fut in as_completed(futures):
            try:
                all_jobs.extend(fut.result())
            except Exception as e:
                print(f"Scraper thread error: {e}")

    portal_counts = {}
    for j in all_jobs:
        portal_counts[j["site"]] = portal_counts.get(j["site"], 0) + 1
    print(f"Raw fetched per portal: {portal_counts}")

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

    with ThreadPoolExecutor(max_workers=4) as executor:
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

    sent_count = 0
    if ai_candidates:
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(process_single_job, job, rag_items) for job in ai_candidates]
            for fut in as_completed(futures):
                job, ai_data = fut.result()
                url = job["job_url"]
                if ai_data.get("api_error"):
                    print(f"Skipping seen-mark due to temporary Gemini 503 for: {job['title']}")
                    continue
                seen[url] = True
                score = ai_data.get("ats_score", 0)
                if ai_data.get("is_match") and score >= 80:
                    send_telegram_alert(job, ai_data)
                    save_job_to_csv(job, ai_data)
                    sent_count += 1
                    print(f"Sent & Logged (RAG): {job['title']} at {ai_data.get('verified_company', job['company'])}")
                else:
                    save_rejected_to_csv(job, "AI Audit", ai_data.get("fit_reason", "Below 80% threshold or ineligible"), score)
                    rejected_count += 1

    rotate_and_send_csv_if_full(CSV_FILE, ACCEPTED_HEADERS, "Accepted Jobs Log (jobs_log.csv)")
    rotate_and_send_csv_if_full(REJECTED_CSV_FILE, REJECTED_HEADERS, "Rejected Jobs Audit Log (rejected_jobs_log.csv)")
    save_seen(seen)
    print(
        f"Run complete. Sent & Logged: {sent_count} | "
        f"Rejected & Logged: {rejected_count} | "
        f"Silently Dropped (Blacklisted): {silently_dropped}"
    )


if __name__ == "__main__":
    run()

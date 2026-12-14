"""
HTV Brand Dashboard — FastAPI Backend
Queries BigQuery live data and serves per-manufacturer dashboards.

★ DEAL TERMS CONFIG — To update fee terms for any manufacturer,
  edit the MANUFACTURER_FEES dict below. No other code changes needed.
"""

import os, json, hashlib, hmac, logging, asyncio, time, secrets, re, ast
from datetime import datetime, timedelta, date, timezone
from zoneinfo import ZoneInfo
from fastapi import FastAPI, Request, HTTPException, Query, Form
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware
from google.cloud import bigquery
from google.api_core import exceptions as gcp_exceptions
from google.oauth2 import service_account

logger = logging.getLogger("brand-dashboard")

# ============================================================
# IN-MEMORY CACHE — entries stay valid until the next DWH refresh.
# The warehouse only refreshes at fixed Berlin hours, so data cannot
# change between refreshes; anything cached after the last refresh
# boundary is still current. The ⟳ button (nocache=1) always bypasses.
# ============================================================
BERLIN_TZ = ZoneInfo("Europe/Berlin")
DWH_REFRESH_HOURS = (7, 9, 11, 13, 15, 17, 19, 21, 23)
DWH_GRACE_MIN = 10  # refresh output lands shortly after the hour
_cache: dict[str, tuple[float, any]] = {}


def _last_refresh_epoch() -> float:
    """Epoch of the most recent DWH refresh boundary (refresh hour + grace,
    Berlin). Cache entries written before this are stale."""
    now = datetime.now(BERLIN_TZ)
    best = None
    for d in (0, 1):
        day = (now - timedelta(days=d)).date()
        for h in DWH_REFRESH_HOURS:
            t = datetime(day.year, day.month, day.day, h, DWH_GRACE_MIN, tzinfo=BERLIN_TZ)
            if t <= now and (best is None or t > best):
                best = t
    return best.timestamp() if best else 0.0


def _next_refresh_dt() -> datetime:
    """Berlin datetime of the next DWH refresh boundary (+grace)."""
    now = datetime.now(BERLIN_TZ)
    nxt = None
    for d in (0, 1):
        day = (now + timedelta(days=d)).date()
        for h in DWH_REFRESH_HOURS:
            t = datetime(day.year, day.month, day.day, h, DWH_GRACE_MIN, tzinfo=BERLIN_TZ)
            if t > now and (nxt is None or t < nxt):
                nxt = t
    return nxt


def cache_key(endpoint: str, **kwargs) -> str:
    """Build a deterministic cache key from endpoint + params."""
    parts = sorted(f"{k}={v}" for k, v in kwargs.items() if v)
    # Product kickbacks come from the procurement portal; a new set of terms
    # must not be served from results cached under the old one.
    return f"{endpoint}|pv={_portal_terms['version']}|{'|'.join(parts)}"


def cache_get(key: str):
    """Return cached value if written after the last DWH refresh, else None."""
    entry = _cache.get(key)
    if entry and entry[0] >= _last_refresh_epoch():
        return entry[1]
    return None


def cache_set(key: str, value):
    """Store a value in cache with current timestamp."""
    _cache[key] = (time.time(), value)


class BigQueryError(Exception):
    """Raised when BigQuery returns an error we want to surface gracefully."""
    def __init__(self, message: str, status_code: int = 503):
        self.message = message
        self.status_code = status_code
        super().__init__(message)


app = FastAPI(title="HTV Brand Dashboard")

# Per-process token the in-app cache warmer uses to call its own endpoints
# without a login session. Random each start — never leaves this process.
WARM_TOKEN = secrets.token_hex(16)


def _recon_authed(request: Request) -> bool:
    """True for a logged-in recon session or the internal cache warmer."""
    return bool(request.session.get("recon_auth")) or \
        request.headers.get("x-warm-token") == WARM_TOKEN
templates = Jinja2Templates(directory="templates")

# Mount static files (logos, etc.)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ============================================================
# URL RANDOMIZATION — Brand hash prefixes
# ============================================================
BRAND_HASHES = {
    "cannamedical": "c7a3f1",
    "four20": "d9e2b4",
    "aurora": "a1f8c6",
    "demecan": "b5d7e9",
    "enua": "e3c9a2",
    "alephsana": "f6b1d8",
    "iuvo": "a8e4c3",
    "sanitygroup": "d2f7b6",
    "cantourage": "b4c8d1",
    "montu": "e7a2f5",
    "novacana": "c3d9b7",
    "kineo": "f1e8a4",
    "dunbar": "d8f3a9",
}

# Reverse lookup: hashed_slug → slug
HASH_TO_SLUG = {f"{h}-{slug}": slug for slug, h in BRAND_HASHES.items()}

def resolve_slug(hashed_slug: str) -> str:
    """Resolve a hashed slug like 'c7a3f1-cannamedical' to 'cannamedical'."""
    slug = HASH_TO_SLUG.get(hashed_slug)
    if not slug:
        raise HTTPException(status_code=404, detail="Brand not found")
    return slug


# ============================================================
# BRAND CONFIG — colours + logo paths per manufacturer
# ============================================================
BRAND_CONFIG = {
    "cannamedical": {"color": "#2D6A24", "logo": "https://cannamedical.com/wp-content/uploads/2025/05/Cannamedical_Pharma_Logo_4c.svg", "name": "Cannamedical", "logo_invert": True},
    "four20":       {"color": "#016269", "logo": "https://cdn.prod.website-files.com/67cb2220ad02e7e2eeec6827/67cb2220ad02e7e2eeec6ae5_420Pharma-logo-schrift-weiss.svg", "name": "Four 20 Pharma", "logo_invert": False},
    "aurora":       {"color": "#052155", "logo": "https://images.ctfassets.net/g2i7xgi5mblj/5XTALMrsJhZHlWJ97YLUxh/d2616352d029c27dff86242a0eb06c71/Aurora_Europe_Primary_Logo_Blue_4x.png", "name": "Aurora", "logo_invert": True},
    "demecan":      {"color": "#002D4E", "logo": "https://www.demecan.de/wp-content/uploads/2023/06/demecan_logo_w.svg", "name": "Demecan", "logo_invert": False},
    "enua":         {"color": "#193032", "logo": "/static/logos/enua.svg", "name": "enua", "logo_invert": False},
    "alephsana":    {"color": "#103C3A", "logo": "https://www.alephsana.com/wp-content/uploads/2023/02/AlephSana_Logo_Lockup_Stacked_alephGreen.svg", "name": "AlephSana", "logo_invert": True, "logo_height": 48},
    "iuvo":         {"color": "#000000", "logo": "https://cdn.prod.website-files.com/64231bdbeac474fbfe4ff7c7/642323c0d6586d71c14b9bda_IUVO-Logo.svg", "name": "IUVO", "logo_invert": False},
    "sanitygroup":        {"color": "#181A1B", "logo": "/static/logos/sanitygroup.svg", "name": "Sanity Group", "logo_invert": True, "logo_height": 30, "logo_gap": 10, "logo_header_padding": 16, "subtitle_margin_top": 0},
    "cantourage":         {"color": "#1B365D", "logo": "/static/logos/cantourage.svg", "name": "Cantourage", "logo_invert": False, "logo_height": 30, "logo_gap": 10, "show_name": True},
    "montu":              {"color": "#1A1A2E", "logo": "/static/logos/montu.svg", "name": "Montu", "logo_invert": False},
    "novacana":           {"color": "#2D5F2D", "logo": "/static/logos/novacana.svg", "name": "Novacana", "logo_invert": False},
    "kineo":              {"color": "#4A2C6E", "logo": "", "name": "Kineo"},
    "dunbar":             {"color": "#2C3E50", "logo": "", "name": "Dunbar Pharma"},
}

# ============================================================
# SESSION & SECURITY CONFIG
# ============================================================
SESSION_SECRET = os.getenv("SESSION_SECRET", secrets.token_hex(32))
PASSWORD_EXPIRY_DAYS = int(os.getenv("PASSWORD_EXPIRY_DAYS", "90"))

app.add_middleware(
    SessionMiddleware,
    secret_key=SESSION_SECRET,
    session_cookie="htv_session",
    max_age=8 * 3600,        # Session expires after 8 hours
    same_site="lax",
    https_only=os.getenv("RENDER", "") != "",  # HTTPS-only on Render
)

# ============================================================
# RATE LIMITING (in-memory, per-IP)
# ============================================================
_login_attempts: dict[str, list[float]] = {}
MAX_LOGIN_ATTEMPTS = 5
LOCKOUT_SECONDS = 900  # 15 minutes


def check_rate_limit(ip: str) -> bool:
    """Return True if IP is allowed to attempt login, False if locked out."""
    now = time.time()
    attempts = _login_attempts.get(ip, [])
    # Keep only attempts within the lockout window
    attempts = [t for t in attempts if now - t < LOCKOUT_SECONDS]
    _login_attempts[ip] = attempts
    return len(attempts) < MAX_LOGIN_ATTEMPTS


def record_failed_attempt(ip: str):
    """Record a failed login attempt for rate limiting."""
    _login_attempts.setdefault(ip, []).append(time.time())


@app.exception_handler(BigQueryError)
async def bigquery_error_handler(request: Request, exc: BigQueryError):
    """Return a clean JSON error instead of a 500 traceback."""
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": exc.message, "status": "unavailable"},
    )

@app.exception_handler(Exception)
async def general_error_handler(request: Request, exc: Exception):
    """Catch-all: log the traceback but return a safe generic message."""
    import traceback
    tb = traceback.format_exc()
    logger.error("Unhandled error: %s\n%s", exc, tb)
    return JSONResponse(
        status_code=500,
        content={"error": "An unexpected error occurred. Please try again later."},
    )

# ============================================================
# BIGQUERY CONNECTION
# Supports three auth modes (checked in order):
#  1. GOOGLE_SA_KEY_JSON env var (for Render / external hosting)
#  2. sa-key.json file in project root (for local development)
#  3. Application Default Credentials (for Cloud Run)
# ============================================================
SA_KEY_JSON = os.getenv("GOOGLE_SA_KEY_JSON", "")
SA_KEY_FILE = os.path.join(os.path.dirname(__file__), "sa-key.json")

if SA_KEY_JSON:
    sa_info = json.loads(SA_KEY_JSON)
    credentials = service_account.Credentials.from_service_account_info(
        sa_info, scopes=["https://www.googleapis.com/auth/bigquery"]
    )
    bq_client = bigquery.Client(credentials=credentials, project=sa_info.get("project_id"))
elif os.path.exists(SA_KEY_FILE):
    credentials = service_account.Credentials.from_service_account_file(
        SA_KEY_FILE, scopes=["https://www.googleapis.com/auth/bigquery"]
    )
    bq_client = bigquery.Client(credentials=credentials, project=credentials.project_id)
else:
    bq_client = bigquery.Client()

PROJECT_DATASET = os.getenv("BQ_DATASET", "htv-data-foundation-prod.datamarts")

# Order-scope filter applied at every live query site.
#
# Until 2026-09-04 this excluded voided/refunded/cancelled orders
# ("Klar-style net orders"). That deleted an order from EVERY historical
# figure the moment it was refunded, so past periods kept shrinking for weeks
# (Aug 1-4 2026 lost 5.9% of its orders, older months 7-9%) while their revenue
# stayed put (cancelled lines are already zero in the *_after_cancellations_*
# columns) - which inflated AOV on old windows and faked MoM deltas.
#
# Now: keep the sale in the period it was placed (Shopify's convention) and let
# the *_after_cancellations_* columns carry the reversal. Order/patient counts
# match Shopify's "Orders" exactly; revenue and volume are unchanged.
NET_ORDER_FILTER = ""
# The old exclusion, kept only for the /api/debug/* endpoints' voided= toggle.
LEGACY_NET_ORDER_FILTER = "AND o.payment_status NOT IN ('voided', 'refunded') AND o.is_cancelled = FALSE"

# ============================================================
# ★ MANUFACTURER AUTH
# Each manufacturer has a password (stored in env vars).
# Passwords are compared using constant-time hmac to prevent
# timing attacks. Set PASSWORD_SET_<SLUG> env vars to track
# when passwords were last rotated (format: YYYY-MM-DD).
# ============================================================
MANUFACTURER_PASSWORDS = {
    "cannamedical":  os.getenv("TOKEN_CANNAMEDICAL",  "Cn8#xR4mWq2026"),
    "four20":        os.getenv("TOKEN_FOUR20",         "Xp7#mK9vQ2wL"),
    "aurora":        os.getenv("TOKEN_AURORA",          "Nt4$hR8jF6bZ"),
    "demecan":       os.getenv("TOKEN_DEMECAN",         "Wy3@cL5nG9mP"),
    "enua":          os.getenv("TOKEN_ENUA",            "Kf6#pV2xJ8sT"),
    "alephsana":     os.getenv("TOKEN_ALEPHSANA",       "Bq9$wM4rH7nC"),
    "iuvo":          os.getenv("TOKEN_IUVO",            "Zj5@tN8kD3vR"),
    "sanitygroup":         os.getenv("TOKEN_SANITYGROUP",     "Lm7#gX2cF9pW"),
    "cantourage":          os.getenv("TOKEN_CANTOURAGE",      "Ht9#qW3mK7vP"),
    "montu":               os.getenv("TOKEN_MONTU",           "Xr6#bN4wJ9mT"),
    "novacana":            os.getenv("TOKEN_NOVACANA",        "Kp8$vC2hL5qR"),
    "dunbar":              os.getenv("TOKEN_DUNBAR",          "Dm4#hT7nR2wK"),
}

# Password set dates — used for 90-day expiry. Default = today (first deploy).
_today_str = datetime.now().strftime("%Y-%m-%d")
MANUFACTURER_PASSWORD_SET = {
    slug: os.getenv(f"PASSWORD_SET_{slug.upper()}", _today_str)
    for slug in MANUFACTURER_PASSWORDS
}

# Slug → actual BigQuery product_manufacturer_name
# Use a list to combine multiple BQ manufacturer names into one dashboard
# (e.g. company rebranding where old data still uses the old name).
MANUFACTURER_BQ_NAMES = {
    "cannamedical":  "Cannamedical",
    "four20":        ["Four 20 Pharma", "Four 20 pharma"],
    "aurora":        "Aurora",
    "demecan":       "Demecan",
    "enua":          "enua",
    "alephsana":     "AlephSana",
    "iuvo":          "IUVO",
    "sanitygroup":   ["Sanity Group", "avaay Medical", "Vayamed"],
    "cantourage":    "Cantourage",
    "montu":         "Montu",
    "novacana":      {
        "multi_source": True,
        "manufacturers": ["Remexian", "Novacana"],   # all products from Remexian or Novacana (as manufacturer)
        "include_category": "vape",             # all vapes...
        "exclude_vape_manufacturers": ["Four 20 Pharma", "Four 20 pharma"],  # ...except Curaleaf
        "brand_names": ["Novacana"],            # auto-include any product with brand_name = "Novacana"
        # Per-product attribution with optional date cutoffs.
        # product_like: SQL LIKE pattern for oi.product_name
        # from_date (optional): only count orders from this date onward
        "product_rules": [
            {"product_like": "A+ Kineo Craft No. 1%", "from_date": "2026-04-25"},  # Hash Burger: after Cantourage's initial 3000g batch on Apr 24
            {"product_like": "A+ Kineo Jungelzzz%"},                                 # Wedding Cake: all dates
            {"product_like": "Aleph Amber 22/1%", "from_date": "2026-05-01"},        # Mango Kush: from May (previously direct AlephSana)
            {"product_like": "Nice 33/1%"},                                           # Lotus Punch: 3rd party from Cansativa
            {"product_like": "HiDealz 24/1%"},                                       # Honeydew Haze: 3rd party from Remexian
            {"product_like": "Gripon420 24/1%"},                                      # MAC-3: backup if brand field empty
            {"product_like": "Kana Craft 30/1%"},                                     # Banana Cake: backup if brand field empty
        ],
    },
    "dunbar":        {"manufacturer": "AlephSana", "product_filter": "Kapseln"},
}


def mfg_clause(mfg_name):
    """Build manufacturer WHERE clause and query params.

    Handles both single name (str) and multiple names (list).
    When a list is provided, uses IN UNNEST() to match any of the names,
    which merges data from multiple BQ manufacturer entries into one view.
    When mfg_name is None (all-brands view), returns a no-op TRUE clause.

    Special dict form: {"manufacturer": "X", "product_filter": "Y"}
    filters by manufacturer AND product_name LIKE '%Y%'. Used for sub-brand
    dashboards (e.g. Dunbar sees only AlephSana capsules).
    """
    if mfg_name is None:
        return ("TRUE", [])
    if isinstance(mfg_name, dict):
        # --- Multi-brand selection from recon dashboard (comma-separated slugs) ---
        if mfg_name.get("__multi_slugs__"):
            return resolve_multi_brand_mfg(mfg_name["__multi_slugs__"])
        # --- Multi-source: composite brand spanning multiple manufacturers + category + product rules ---
        if mfg_name.get("multi_source"):
            or_parts = []
            params = []
            # 1) Full manufacturer attribution (all products, all dates)
            mfrs = mfg_name.get("manufacturers", [])
            if mfrs:
                or_parts.append("oi.product_manufacturer_name IN UNNEST(@mfg_names)")
                params.append(bigquery.ArrayQueryParameter("mfg_names", "STRING", mfrs))
            # 2) Category-level rule (e.g. all vapes except certain manufacturers)
            cat = mfg_name.get("include_category")
            excl = mfg_name.get("exclude_vape_manufacturers", [])
            if cat:
                if excl:
                    or_parts.append(
                        f"(({CATEGORY_EXPR}) = @incl_cat"
                        f" AND oi.product_manufacturer_name NOT IN UNNEST(@excl_mfgs))"
                    )
                    params.append(bigquery.ScalarQueryParameter("incl_cat", "STRING", cat))
                    params.append(bigquery.ArrayQueryParameter("excl_mfgs", "STRING", excl))
                else:
                    or_parts.append(f"({CATEGORY_EXPR}) = @incl_cat")
                    params.append(bigquery.ScalarQueryParameter("incl_cat", "STRING", cat))
            # 3) Brand-name attribution (e.g. any product with brand = "Novacana")
            bnames = mfg_name.get("brand_names", [])
            if bnames:
                or_parts.append("oi.product_brand_name IN UNNEST(@brand_names)")
                params.append(bigquery.ArrayQueryParameter("brand_names", "STRING", bnames))
            # 4) Per-product rules with optional date cutoffs
            for i, pr in enumerate(mfg_name.get("product_rules", [])):
                pname = f"@pr_{i}_name"
                params.append(bigquery.ScalarQueryParameter(f"pr_{i}_name", "STRING", pr["product_like"]))
                if pr.get("from_date"):
                    or_parts.append(f"(oi.product_name LIKE {pname} AND DATE(o.created_at, 'Europe/Berlin') >= @pr_{i}_from)")
                    params.append(bigquery.ScalarQueryParameter(f"pr_{i}_from", "DATE", pr["from_date"]))
                else:
                    or_parts.append(f"oi.product_name LIKE {pname}")
            return ("(" + " OR ".join(or_parts) + ")", params)

        # --- Sub-brand filter: manufacturer + product name contains keyword ---
        clauses = []
        params = []
        mfr = mfg_name.get("manufacturer")
        if isinstance(mfr, list):
            clauses.append("oi.product_manufacturer_name IN UNNEST(@mfg_names)")
            params.append(bigquery.ArrayQueryParameter("mfg_names", "STRING", mfr))
        else:
            clauses.append("oi.product_manufacturer_name = @mfg")
            params.append(bigquery.ScalarQueryParameter("mfg", "STRING", mfr))
        pf = mfg_name.get("product_filter")
        if pf:
            clauses.append("LOWER(oi.product_name) LIKE LOWER(@product_filter)")
            params.append(bigquery.ScalarQueryParameter("product_filter", "STRING", f"%{pf}%"))
        return (" AND ".join(clauses), params)
    if isinstance(mfg_name, list):
        return (
            "oi.product_manufacturer_name IN UNNEST(@mfg_names)",
            [bigquery.ArrayQueryParameter("mfg_names", "STRING", mfg_name)],
        )
    return (
        "oi.product_manufacturer_name = @mfg",
        [bigquery.ScalarQueryParameter("mfg", "STRING", mfg_name)],
    )


def resolve_multi_brand_mfg(slugs: list[str]):
    """Resolve a list of brand slugs into a combined mfg_name suitable for mfg_clause.

    When multiple brands are selected on the recon dashboard, we need a single
    WHERE clause that matches any of them. We build a combined OR clause with
    uniquely-prefixed parameters to avoid name collisions.

    Returns (where_sql, params) — same contract as mfg_clause.
    """
    if not slugs:
        return ("TRUE", [])

    or_parts = []
    params = []

    for idx, s in enumerate(slugs):
        bqn = MANUFACTURER_BQ_NAMES.get(s)
        if bqn is None:
            continue

        pfx = f"mb{idx}_"  # unique prefix per slug

        if isinstance(bqn, str):
            or_parts.append(f"oi.product_manufacturer_name = @{pfx}mfg")
            params.append(bigquery.ScalarQueryParameter(f"{pfx}mfg", "STRING", bqn))
        elif isinstance(bqn, list):
            or_parts.append(f"oi.product_manufacturer_name IN UNNEST(@{pfx}mfgs)")
            params.append(bigquery.ArrayQueryParameter(f"{pfx}mfgs", "STRING", bqn))
        elif isinstance(bqn, dict) and bqn.get("multi_source"):
            sub_parts = []
            mfrs = bqn.get("manufacturers", [])
            if mfrs:
                sub_parts.append(f"oi.product_manufacturer_name IN UNNEST(@{pfx}mfgs)")
                params.append(bigquery.ArrayQueryParameter(f"{pfx}mfgs", "STRING", mfrs))
            cat = bqn.get("include_category")
            excl = bqn.get("exclude_vape_manufacturers", [])
            if cat:
                if excl:
                    sub_parts.append(
                        f"(({CATEGORY_EXPR}) = @{pfx}cat"
                        f" AND oi.product_manufacturer_name NOT IN UNNEST(@{pfx}excl))"
                    )
                    params.append(bigquery.ScalarQueryParameter(f"{pfx}cat", "STRING", cat))
                    params.append(bigquery.ArrayQueryParameter(f"{pfx}excl", "STRING", excl))
                else:
                    sub_parts.append(f"({CATEGORY_EXPR}) = @{pfx}cat")
                    params.append(bigquery.ScalarQueryParameter(f"{pfx}cat", "STRING", cat))
            bnames = bqn.get("brand_names", [])
            if bnames:
                sub_parts.append(f"oi.product_brand_name IN UNNEST(@{pfx}brands)")
                params.append(bigquery.ArrayQueryParameter(f"{pfx}brands", "STRING", bnames))
            for j, pr in enumerate(bqn.get("product_rules", [])):
                pn = f"@{pfx}pr{j}"
                params.append(bigquery.ScalarQueryParameter(f"{pfx}pr{j}", "STRING", pr["product_like"]))
                if pr.get("from_date"):
                    sub_parts.append(f"(oi.product_name LIKE {pn} AND DATE(o.created_at, 'Europe/Berlin') >= @{pfx}pr{j}d)")
                    params.append(bigquery.ScalarQueryParameter(f"{pfx}pr{j}d", "DATE", pr["from_date"]))
                else:
                    sub_parts.append(f"oi.product_name LIKE {pn}")
            if sub_parts:
                or_parts.append("(" + " OR ".join(sub_parts) + ")")
        elif isinstance(bqn, dict):
            mfr = bqn.get("manufacturer")
            if isinstance(mfr, list):
                or_parts.append(f"oi.product_manufacturer_name IN UNNEST(@{pfx}mfgs)")
                params.append(bigquery.ArrayQueryParameter(f"{pfx}mfgs", "STRING", mfr))
            else:
                sub = [f"oi.product_manufacturer_name = @{pfx}mfg"]
                params.append(bigquery.ScalarQueryParameter(f"{pfx}mfg", "STRING", mfr))
                pf = bqn.get("product_filter")
                if pf:
                    sub.append(f"LOWER(oi.product_name) LIKE LOWER(@{pfx}pf)")
                    params.append(bigquery.ScalarQueryParameter(f"{pfx}pf", "STRING", f"%{pf}%"))
                or_parts.append("(" + " AND ".join(sub) + ")")

    if not or_parts:
        return ("TRUE", [])
    return ("(" + " OR ".join(or_parts) + ")", params)


# ============================================================
# ★ DEAL TERMS — EASY TO EDIT ★
# To change deal terms in the future, only edit this dict.
# type options: 'per_gram', 'percentage', 'fixed', 'advance'
# ============================================================
MANUFACTURER_FEES = {
    "cannamedical": {
        "type": "percentage", "rate": 0.0625,
        "label": "6.25%", "desc": "Percentage of net revenue",
        "effective_date": "2024-06-01",
        "notes": "Renegotiated Jun 2024",
    },
    "four20": {
        "type": "per_gram", "rate": 0.40,
        "fixed_monthly": 44000, "fixed_until": "2026-11-30",
        # From 1 Dec 2026 (confirmed by Four 20, Jure 2026-11-24): €0.20/g if
        # the product's PUC ON THE ORDER DATE is €1.90 or below, €0.40/g above
        # €1.90 - all flowers & extracts, Super Value included; replaces the
        # €0.40/g standard, the SV rate and the product kickbacks for Four 20.
        # Extracts are EXCLUDED from 1 Dec: no kickback on them at all
        # (Adaora 2026-11-25) - only flowers pay the PUC tiers.
        "puc_tiers": {"from": "2026-12-01", "threshold": 1.90, "below": 0.20, "at_or_above": 0.40,
                      "categories": ["flower"]},
        "label": "€0.20 / €0.40 per g by PUC (from Dec 2026)",
        "desc": "Until 30 Nov 2026: fixed €44,000/month (per-gram fee calculated for comparison). From 1 Dec 2026: flowers €0.20/g if the product's PUC on the order date is €1.90 or below, €0.40/g above €1.90 (Super Value included); extracts no kickback",
        "effective_date": "2025-01-01",
        "notes": "Fixed €44,000/month until 30 Nov 2026 (per Adaora 2026-11-03/24). From 1 Dec 2026 PUC tiers per Four 20's confirmation (Jure, Slack 2026-11-24); PUC history read from the procurement portal (/api/v1/puc-history).",
    },
    "aurora": {
        "type": "per_gram", "rate": 0.90,
        "label": "€0.90 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2024-01-01",
        "notes": "",
    },
    "demecan": {
        "type": "per_gram", "rate": 0.83,
        "fixed_monthly": 50000,
        "label": "€50,000 / month (fixed)", "desc": "Fixed €50,000 per month; the per-gram fee (€0.83/g on flowers & extracts, Super Value €0.20/g or the product's own kickback) is still calculated for comparison",
        "effective_date": "2024-03-01",
        "notes": "Fixed monthly amount per Adaora 2026-11-03 (= €150k/quarter in the Q4 Super Value sheet). Calculated fee shown alongside, never invoiced.",
    },
    "enua": {
        "type": "per_gram", "rate": 0.50,
        "label": "€0.50 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2025-01-01",
        "notes": "",
    },
    "alephsana": {
        "type": "per_gram", "rate": 0.90,
        "label": "€0.90 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2024-09-01",
        "notes": "",
    },
    "iuvo": {
        "type": "per_gram", "rate": 0.90,
        "label": "€0.90 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2025-03-01",
        "notes": "",
    },
    "sanitygroup": {
        "type": "per_gram", "rate": 0.30,
        "rate_schedule": [{"from": "2027-01-01", "rate": 0.40}],
        "label": "€0.30 / g (2026) → €0.40 / g (2027)",
        "desc": "1,150 kg one-time free (used up end of Jul 2026); from 1 Sep 2026 another 50 kg free on regular flowers (not Super Value, not Tubitti Frubitti 31/1), with no standard kickback until it is used; then €0.30/g in 2026 and €0.40/g from 2027. Super Value flowers pay €0.20/g (or their own kickback) from the first gram",
        "effective_date": "2026-04-01",
        "notes": "Replaces advance deal from Apr 2026. 1,150 kg one-time free (800 original + 350 additional) on all flowers & extracts, counted from Sanity's first sale (reached end of July 2026). From 1 Sep 2026 a further 50 kg free on every Sanity flower except Tannenbusch 31/1 TF \"Tubitti Frubitti\" (originally Coffee Cake only; widened by Sven 2026-11-04), and NO kickback is charged on any Sanity product until those 50 kg are used (Tubitti 31/1 is free meanwhile but does not count toward them). After that: €0.30/g for the rest of 2026, €0.40/g from Jan 2027; Super Value flowers €0.20/g. Per Adaora 2026-11-03.",
        "allowances": [
            # 1,150 kg on everything, from the first sale; ran out end of Jul 2026.
            {"name": "1,150 kg bundle", "free_kg": 1150,
             "scope_sql": "TRUE", "to_date": "2026-08-31"},
            # 50 kg from 1 Sep 2026 on every flower EXCEPT Tannenbusch 31/1
            # Tubitti Frubitti (Sven, 2026-11-04). While it lasts NO kickback
            # is charged on any Sanity product (Tubitti 31/1 included - it is
            # free but does not use up the 50 kg).
            # Super Value flowers are outside it AND pay their SV kickback
            # from the first gram even while it runs (Adaora 2026-11-04).
            {"name": "50 kg flowers (excl. Super Value & Tubitti Frubitti 31/1)", "free_kg": 50,
             "gates_all": True, "gate_exempt_sv": True,
             "from_date": "2026-09-01",
             "scope_sql": "(({CATEGORY}) = 'flower' AND NOT {SV} AND NOT (LOWER(oi.product_name) LIKE '%tannenbusch 31/1%' AND LOWER(oi.product_name) LIKE '%tubitti%'))"},
        ],
    },
    "cantourage": {
        "type": "per_gram", "rate": 0.40,
        "label": "€0.40 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2026-01-01",
        "notes": "",
    },
    "montu": {
        "type": "per_gram", "rate": 0.50,
        "label": "€0.50 / g", "desc": "Per-gram transaction fee",
        "effective_date": "2026-01-01",
        "notes": "",
    },
    "novacana": {
        "type": "per_gram", "rate": 0.30,
        "label": "€0.30 / g (own Nova strains only)", "desc": "Kickback only on Novacana's own \"Nova\" strains: first 100 kg free, then €0.30/g (Super Value €0.20/g); third-party products attributed to Novacana carry no kickback",
        "effective_date": "2026-01-01",
        "notes": "100 kg one-time free on Novacana's own strains only (brand = Novacana AND product name starts with \"Nova\"), counted from their first sale. Third-party products attributed to Novacana (Remexian, Kineo, Aleph Amber, Nice, vapes, ...) carry NO kickback at all (Adaora 2026-12-14; until then they were charged €0.30/g / SV €0.20/g).",
        "charge_only_buckets": True,
        "allowances": [
            {"name": "Nova strains", "free_kg": 100,
             "scope_sql": "(LOWER(oi.product_brand_name) = 'novacana' AND LOWER(oi.product_name) LIKE 'nova %')"},
        ],
    },
    "kineo": {
        "type": "per_gram", "rate": 0.00,
        "label": "TBD", "desc": "Fee terms to be confirmed",
        "effective_date": "2026-01-01",
        "notes": "Pending contract finalisation",
    },
}

# ============================================================
# ★ QUARTERLY VOLUME TARGETS (kg) — Easy to update each quarter
# Keys are "YYYY-QN" (e.g. "2026-Q1"). Values map slug → target_kg.
# Only brands with targets need entries; missing = no target.
# A quarter with NO entry uses the previous quarter's targets (Adaora,
# 2026-11-29: "use the same as the previous quarter whenever i don't provide
# any") - see quarterly_targets_filled().
# ============================================================
QUARTERLY_TARGETS = {
    "2026-Q1": {
        "four20": 330, "sanitygroup": 330, "demecan": 180, "cannamedical": 160,
        "aurora": 135, "enua": 100, "alephsana": 60, "iuvo": 30,
    },
    "2026-Q2": {
        "four20": 350, "sanitygroup": 350, "demecan": 180, "cannamedical": 160,
        "aurora": 115, "enua": 170, "alephsana": 55, "novacana": 60,
        "cantourage": 60, "montu": 50,
    },
    "2026-Q3": {
        "four20": 350, "sanitygroup": 350, "demecan": 180, "cannamedical": 160,
        "aurora": 115, "enua": 170, "novacana": 180, "cantourage": 60,
        "montu": 50,
    },
}
# ============================================================


def quarterly_targets_filled() -> dict:
    """QUARTERLY_TARGETS with every missing quarter filled from the previous
    one, from the first defined quarter up to 4 quarters after today."""
    if not QUARTERLY_TARGETS:
        return {}
    def parse(k):
        y, q = k.split("-Q")
        return int(y), int(q)
    y, q = min(parse(k) for k in QUARTERLY_TARGETS)
    today = datetime.now(BERLIN_TZ).date()
    end_y, end_q = today.year + 1, (today.month - 1) // 3 + 1
    out, last, last_key = {}, None, None
    while (y, q) <= (end_y, end_q):
        k = f"{y}-Q{q}"
        if k in QUARTERLY_TARGETS:
            last, last_key = QUARTERLY_TARGETS[k], k
            out[k] = dict(last)
        elif last is not None:
            out[k] = {**last, "_carried_from": last_key}
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return out


# ── Quarter outlook: where each brand lands + what an extra gram earns ──
# (Jure 2026-12: "where we'll land" + "a short ranking of commitments - where
# do we earn more if we hit the targets / how much for each incremental g".)
# Targets are pure volume commitments: earnings depend only on grams sold
# (Adaora 2026-12-14), so:
#   projected volume  = quarter-to-date volume / days elapsed x days in quarter
#   projected fee     = fee earned so far + fixed fee for the rest of the
#                       quarter (if any) + remaining fee grams x € per gram
#   € per extra gram  = the fee per fee-eligible gram over the last 28 days,
#                       calculated with ALL current rules (SV, portal
#                       kickbacks, PUC tiers, free allowances), but never
#                       before the brand's current deal started; €0 while a
#                       fixed monthly fee applies (volume doesn't change it)
# Data runs to yesterday (today is still incomplete).
def _quarter_bounds(d: date) -> tuple[date, date]:
    qs = date(d.year, ((d.month - 1) // 3) * 3 + 1, 1)
    nm, ny = qs.month + 3, qs.year
    if nm > 12:
        nm, ny = nm - 12, ny + 1
    return qs, date(ny, nm, 1) - timedelta(days=1)


def _deal_regime_start(fee: dict, today: date):
    """Start of the deal currently in force (so the €/gram is not mixed with
    an older deal), or None."""
    c = []
    if fee.get("fixed_until") and date.fromisoformat(fee["fixed_until"]) < today:
        c.append(date.fromisoformat(fee["fixed_until"]) + timedelta(days=1))
    t = fee.get("puc_tiers")
    if t and date.fromisoformat(t["from"]) <= today:
        c.append(date.fromisoformat(t["from"]))
    for x in fee.get("rate_schedule") or []:
        if date.fromisoformat(x["from"]) <= today:
            c.append(date.fromisoformat(x["from"]))
    return max(c) if c else None


def _fixed_active_on(fee: dict, d: date) -> bool:
    if not fee.get("fixed_monthly"):
        return False
    u = fee.get("fixed_until")
    return (not u) or d <= date.fromisoformat(u)


async def _flower_volume_g(slug: str, start: str, end: str, store: str = "nordleaf") -> float:
    """Net flower grams sold for a brand in [start, end] - the measure the
    brand commitments use (Adaora 2026-12-14: targets = flowers only,
    NordLeaf only)."""
    ck = cache_key("flower_vol", slug=slug, s=start, e=end, store=store)
    cached = cache_get(ck)
    if cached is not None:
        return cached
    mfg_where, mfg_p = _brand_where(slug, store)
    _DS = store_cfg(store)["dataset"]
    sql = f"""
    SELECT SUM(oi.quantity_after_cancellations) AS g
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {NET_ORDER_FILTER} AND ({CATEGORY_EXPR}) = 'flower'
      AND DATE(o.created_at, 'Europe/Berlin') BETWEEN DATE(@fv_s) AND DATE(@fv_e)
    """
    rows = await run_query_async(sql, mfg_p + [
        bigquery.ScalarQueryParameter("fv_s", "DATE", start),
        bigquery.ScalarQueryParameter("fv_e", "DATE", end)])
    g = float((rows[0].get("g") if rows else 0) or 0)
    cache_set(ck, g)
    return g


async def _get_outlook(store: str = "nordleaf") -> dict:
    today = datetime.now(BERLIN_TZ).date()
    qs, qe = _quarter_bounds(today)
    asof = max(qs, today - timedelta(days=1))
    qkey = f"{qs.year}-Q{(qs.month - 1) // 3 + 1}"
    ck = cache_key("outlook", q=qkey, asof=str(asof), store=store)
    cached = cache_get(ck)
    if cached:
        return cached
    targets = quarterly_targets_filled().get(qkey, {})
    elapsed = (asof - qs).days + 1
    total = (qe - qs).days + 1
    rem_days = (qe - asof).days
    rem_start = asof + timedelta(days=1)
    slugs = [x for x in MANUFACTURER_BQ_NAMES if x in MANUFACTURER_FEES and x != "dunbar"]

    async def one(slug):
        fee = MANUFACTURER_FEES[slug]
        mfg = MANUFACTURER_BQ_NAMES[slug]
        regime = _deal_regime_start(fee, today)
        win_start = asof - timedelta(days=27)
        if regime and regime > win_start:
            win_start = min(regime, asof)
        q_sum, w_sum, flower_g = await asyncio.gather(
            _get_summary(mfg, slug, str(qs), str(asof), store=store),
            _get_summary(mfg, slug, str(win_start), str(asof), store=store),
            _flower_volume_g(slug, str(qs), str(asof), store))
        qc, qf, wf = q_sum.get("current", {}), q_sum.get("fee", {}), w_sum.get("fee", {})
        vol_g = flower_g          # targets are flower commitments
        fee_g = float(qf.get("std_volume_g") or 0) + float(qf.get("sv_volume_g") or 0)
        fee_to_date = float(qf.get("amount") or 0)
        w_g = float(wf.get("std_volume_g") or 0) + float(wf.get("sv_volume_g") or 0)
        w_calc = wf.get("calculated")
        w_calc = float(w_calc if w_calc is not None else (wf.get("amount") or 0))
        nominal = float(fee.get("rate") or 0) if fee.get("type") == "per_gram" else 0.0
        m_calc = (w_calc / w_g) if w_g else nominal       # € per fee gram under the current rules
        fixed_now = _fixed_active_on(fee, today)
        eur_per_g = 0.0 if fixed_now else m_calc

        fixed_rem = (fixed_fee_total(fee, str(rem_start), str(qe)) or 0.0) if rem_days > 0 else 0.0
        if fee.get("fixed_monthly"):
            u = fee.get("fixed_until")
            if not u:
                calc_days = 0
            else:
                cf = max(rem_start, date.fromisoformat(u) + timedelta(days=1))
                calc_days = max(0, (qe - cf).days + 1)
        else:
            calc_days = rem_days
        pace_vol = vol_g / elapsed if elapsed else 0.0
        pace_fee_g = fee_g / elapsed if elapsed else 0.0
        proj_vol = vol_g + pace_vol * rem_days
        proj_fee = fee_to_date + fixed_rem + pace_fee_g * calc_days * m_calc

        t_kg = targets.get(slug)
        row = {"slug": slug, "name": get_display_name(slug),
               "so_far_kg": vol_g / 1000, "projected_kg": proj_vol / 1000,
               "target_kg": t_kg, "projected_pct": (proj_vol / (t_kg * 1000) * 100) if t_kg else None,
               "fee_to_date": fee_to_date, "projected_fee": proj_fee,
               "eur_per_g": eur_per_g, "fixed_monthly": fee.get("fixed_monthly") if fixed_now else None,
               "rate_basis_from": str(win_start), "at_target_fee": None, "target_reached": False,
               "needed_kg_per_day": None}
        if t_kg:
            t_g = t_kg * 1000
            if vol_g >= t_g:
                row["target_reached"] = True
            else:
                extra = t_g - vol_g
                fee_share = 1.0       # the missing grams are flowers, all fee-eligible
                calc_share = (calc_days / rem_days) if rem_days else 0.0
                row["at_target_fee"] = fee_to_date + fixed_rem + extra * fee_share * calc_share * m_calc
                row["needed_kg_per_day"] = (extra / rem_days / 1000) if rem_days else None
        return row

    results = await asyncio.gather(*(one(x) for x in slugs), return_exceptions=True)
    rows = []
    for x, r in zip(slugs, results):
        if isinstance(r, Exception):
            logger.warning("outlook failed for %s: %s", x, r)
            continue
        rows.append(r)
    rows.sort(key=lambda r: (r["eur_per_g"] or 0), reverse=True)
    out = {"quarter": qkey, "quarter_start": str(qs), "quarter_end": str(qe), "data_to": str(asof),
           "days_elapsed": elapsed, "days_total": total, "rows": rows}
    cache_set(ck, out)
    return out


def verify_password(slug: str, password: str) -> bool:
    """Check password using constant-time comparison."""
    expected = MANUFACTURER_PASSWORDS.get(slug)
    if not expected:
        return False
    return hmac.compare_digest(password, expected)


def is_password_expired(slug: str) -> bool:
    """Check if the manufacturer's password has exceeded the rotation period."""
    set_date_str = MANUFACTURER_PASSWORD_SET.get(slug, "")
    if not set_date_str:
        return False
    try:
        set_date = datetime.strptime(set_date_str, "%Y-%m-%d")
        return (datetime.now() - set_date).days > PASSWORD_EXPIRY_DAYS
    except ValueError:
        return False


def verify_session(request: Request, slug: str) -> str:
    """Check session cookie and return BQ manufacturer name, or raise 403."""
    session_slug = request.session.get("slug")
    if session_slug != slug:
        raise HTTPException(status_code=403, detail="Not authenticated")
    return MANUFACTURER_BQ_NAMES[slug]


def get_display_name(slug: str) -> str:
    """Return user-facing brand name (from BRAND_CONFIG), falling back to BQ name."""
    cfg = BRAND_CONFIG.get(slug)
    if cfg and cfg.get("name"):
        return cfg["name"]
    return MANUFACTURER_BQ_NAMES.get(slug, slug)


def calc_fee(fee_info: dict, volume_g, revenue, months: int = 1) -> float:
    """Calculate fee based on deal terms."""
    if not fee_info or "type" not in fee_info:
        return 0
    t = fee_info["type"]
    r = fee_info["rate"]
    vol = float(volume_g or 0)
    rev = float(revenue or 0)
    if t == "per_gram":
        # Free-gram allowances are cumulative across periods and handled by
        # apply_allowances() (they used to be subtracted here per period,
        # which re-granted the whole allowance in every window viewed).
        return vol * r
    elif t == "percentage":
        return rev * r
    elif t == "fixed":
        return r * months
    elif t == "advance":
        return vol * r
    return 0


def run_query(sql: str, params: list = None):
    """Execute a parameterized BigQuery query and return rows as dicts."""
    job_config = bigquery.QueryJobConfig(query_parameters=params or [])
    try:
        result = bq_client.query(sql, job_config=job_config).result()
        return [dict(row) for row in result]
    except gcp_exceptions.Forbidden as exc:
        logger.error("BigQuery permission denied: %s", exc)
        raise BigQueryError(
            "Data temporarily unavailable — BigQuery access is being configured. "
            "Please contact your HTV administrator.",
            status_code=503,
        )
    except gcp_exceptions.NotFound as exc:
        logger.error("BigQuery resource not found: %s", exc)
        raise BigQueryError(
            "The requested data source could not be found. "
            "Please contact your HTV administrator.",
            status_code=404,
        )
    except gcp_exceptions.BadRequest as exc:
        logger.error("BigQuery bad request: %s", exc)
        raise BigQueryError(
            "There was a problem with the data query. "
            "Please adjust your filters or contact support.",
            status_code=400,
        )
    except Exception as exc:
        logger.error("Unexpected BigQuery error: %s", exc)
        raise BigQueryError(
            "An unexpected error occurred while fetching data. "
            "Please try again later or contact support.",
            status_code=500,
        )


async def run_query_async(sql: str, params: list = None):
    """Run a BigQuery query on a thread so multiple can execute in parallel."""
    return await asyncio.to_thread(run_query, sql, params)


# Remap product_vertical for new categories not yet tagged in BQ.
# Products with "Kapseln"/"Kapsel" in the name → 'capsule', "Spray" → 'spray',
# "Tropfen" (droppers, e.g. AlephSana Dronabinol Tropfen) → 'drops'.
# Each rule self-retires once the data team tags product_vertical in BQ.
CATEGORY_EXPR = """CASE
  WHEN LOWER(oi.product_name) LIKE '%kapseln%' OR LOWER(oi.product_name) LIKE '%kapsel%' THEN 'capsule'
  WHEN LOWER(oi.product_name) LIKE '%spray%' THEN 'spray'
  WHEN LOWER(oi.product_name) LIKE '%tropfen%' THEN 'drops'
  ELSE oi.product_vertical
END"""

# Categories that count toward fee calculation (flowers and extracts only)
FEE_ELIGIBLE_CATEGORIES = ("flower", "extract")
_fee_cat_list = ", ".join(f"'{c}'" for c in FEE_ELIGIBLE_CATEGORIES)
FEE_CAT_FILTER = f"({CATEGORY_EXPR}) IN ({_fee_cat_list})"

# ── "Super Value" collection filter ──────────────────────────
# Super Value = a FLOWER line sold at €2.00–€3.99 per unit (gram), judged by
# the price on the order line itself (unit price before discounts, incl.
# VAT) — i.e. the price the patient actually paid at the time of sale.
#
# Until 2026-10-12 membership came from the product's CURRENT Shopify price,
# which back-dated every price change: UPSTATE 24/1 RZ "Rozay" sold at €5.49
# all September, dropped to €3.99 around 9 Oct, and its September grams were
# then counted (and invoiced) as Super Value. Using the order-line price keeps
# history fixed: a product counts as SV only for the sales made at SV prices,
# and keeps its SV history if it later leaves the SV range.
_SOURCE_SHOPIFY_DATASET = PROJECT_DATASET.split(".")[0] + ".source_shopify"
SUPER_VALUE_MIN_PRICE = 2.00
SUPER_VALUE_MAX_PRICE = 3.99

# Internal tokens used on the wire: the recon frontend sends
# collection=super-value (or excl-super-value), which is folded into the
# category parameter as these tokens so the existing filter pipeline
# applies them everywhere.
SUPER_VALUE_TOKEN = "__super_value__"
SUPER_VALUE_EXCL_TOKEN = "__excl_super_value__"
SUPER_VALUE_FILTER_EXPR = (
    f"(({CATEGORY_EXPR}) = 'flower' AND COALESCE(oi.unit_price_before_discounts_including_vat_eur, 0) "
    f"BETWEEN {SUPER_VALUE_MIN_PRICE} AND {SUPER_VALUE_MAX_PRICE})"
)
SUPER_VALUE_EXCLUDE_EXPR = f"(NOT {SUPER_VALUE_FILTER_EXPR})"


def fold_collection(category: str, collection: str) -> str:
    """Fold a collection choice (super-value / excl-super-value) into the
    category parameter as a token, so every query helper applies it.
    Used by both the sales (recon) API and the brand dashboard API."""
    if collection in ("super-value", "super_value"):
        return f"{category},{SUPER_VALUE_TOKEN}" if category else SUPER_VALUE_TOKEN
    if collection in ("excl-super-value", "exclude-super-value", "excl_super_value"):
        return f"{category},{SUPER_VALUE_EXCL_TOKEN}" if category else SUPER_VALUE_EXCL_TOKEN
    return category

# ── Super Value fee (reconciliation) ─────────────────────────
# Super Value flowers carry their own per-gram fee for EVERY brand,
# replacing the brand's normal deal (incl. percentage deals) on those grams.
# Standard rate €0.20/g; a few products can be €0.40/g - list them in
# SUPER_VALUE_FEE_OVERRIDES as {"<product name LIKE pattern>": rate}.
SUPER_VALUE_FEE_RATE = 0.20
SUPER_VALUE_FEE_OVERRIDES: dict[str, float] = {
    # pattern is matched case-insensitively against the product name
    '%upstate 24/1 rz%rozay%': 0.40,   # UPSTATE 24/1 RZ "Rozay" - per Adaora 2026-09-25 (not yet in stock)
}

# ── Product kickbacks from the procurement portal ────────────
# The BRAND rules live here (MANUFACTURER_FEES); the PRODUCT exceptions - a
# product whose kickback differs from the standard, e.g. Rozay €0.40/g - are
# entered in the procurement portal (product page → deal) and read from its
# read-only API (GET /api/v1/deal-terms) at every DWH refresh. Per Adaora
# (2026-11-03) a product kickback applies to that product's SUPER VALUE grams
# only (replacing the €0.20 SV rate from the deal's start date); its grams
# at normal prices keep following the brand deal. If the portal cannot be
# reached the last successfully fetched terms stay in force; before the
# first successful fetch SUPER_VALUE_FEE_OVERRIDES (below) is the fallback.
PORTAL_URL = os.getenv("PORTAL_URL", "https://portal.nordleaf.de").rstrip("/")
PORTAL_API_KEY = os.getenv("PORTAL_API_KEY", "")
_portal_terms: dict = {"rules": None, "version": 0, "fetched_at": None, "ok": False,
                       "count": 0, "error": "", "standard_sv": None}


def _rules_from_portal(items: list) -> list:
    """Portal deal-terms items → [{name, rate, from, to, ref}] - one rule per
    history segment that carries a kickback of its own (a blank kickback in a
    segment means 'back to the standard' and needs no rule)."""
    rules = []
    for it in items or []:
        name = (it.get("name") or "").strip()
        if not name:
            continue
        hist = it.get("history") or []
        if not hist and it.get("kickback") is not None:
            hist = [{"start": it.get("from"), "kickback": it.get("kickback"), "ref": it.get("ref")}]
        hist = sorted(hist, key=lambda h: (h.get("start") is not None, h.get("start") or ""))
        for i, h in enumerate(hist):
            rate = h.get("kickback")
            if rate is None:
                continue
            nxt = hist[i + 1]["start"] if i + 1 < len(hist) else None
            rules.append({"name": name, "rate": float(rate), "from": h.get("start"),
                          "to": nxt, "ref": h.get("ref") or ""})
    return rules


def refresh_portal_terms() -> None:
    """Fetch the product deal terms from the portal (sync; run in a thread)."""
    if not PORTAL_API_KEY:
        _portal_terms["error"] = "PORTAL_API_KEY not set"
        return
    import requests as _rq
    try:
        resp = _rq.get(f"{PORTAL_URL}/api/v1/deal-terms",
                       headers={"X-API-Key": PORTAL_API_KEY}, timeout=20)
        resp.raise_for_status()
        body = resp.json()
        rules = _rules_from_portal(body.get("items", []))
        if rules != _portal_terms["rules"]:
            _portal_terms["version"] += 1
        _portal_terms.update(rules=rules, ok=True, error="", count=len(rules),
                             fetched_at=datetime.now(BERLIN_TZ).strftime("%Y-%m-%d %H:%M"),
                             standard_sv=body.get("standard_supervalue_kickback"))
        logger.info("portal deal terms: %d product rules (v%d)", len(rules), _portal_terms["version"])
    except Exception as exc:
        _portal_terms["error"] = str(exc)[:200]
        logger.warning("portal deal terms fetch failed: %s", exc)


# ── PUC tiers (Four 20 from Dec 2026) ───────────────────────
# The procurement portal holds every product's PUC with its full change
# history (GET /api/v1/puc-history). A deal with "puc_tiers" charges per
# gram by the PUC valid on the ORDER DATE, so a later PUC change never
# rewrites a closed month. Products are matched by name to the names the
# brand actually sold. A product without a known PUC is NOT guessed: its
# grams carry no fee and are reported as a warning (puc_unknown_g).
_puc_state: dict = {"items": None, "ok": False, "error": "", "fetched_at": None,
                    "count": 0, "tiers": {}}


def fetch_puc_history() -> None:
    """GET /api/v1/puc-history from the portal (sync; run in a thread)."""
    if not PORTAL_API_KEY:
        _puc_state["error"] = "PORTAL_API_KEY not set"
        return
    import requests as _rq
    try:
        resp = _rq.get(f"{PORTAL_URL}/api/v1/puc-history",
                       headers={"X-API-Key": PORTAL_API_KEY}, timeout=30)
        resp.raise_for_status()
        items = resp.json().get("items", [])
        _puc_state.update(items=items, ok=True, error="", count=len(items),
                          fetched_at=datetime.now(BERLIN_TZ).strftime("%Y-%m-%d %H:%M"))
    except Exception as exc:
        _puc_state["error"] = str(exc)[:200]
        logger.warning("portal PUC history fetch failed: %s", exc)


def _norm_name(x: str) -> str:
    x = re.sub(r"\s*\|\s*nur rezept\s*$", "", (x or "").strip().lower())
    return re.sub(r"\s+", " ", x)


def _puc_segments(item: dict) -> list:
    """[(from_date|None, to_date|None (exclusive), puc|None)] for one portal
    product, from its PUC history."""
    hist = [h for h in (item.get("history") or []) if h.get("effective_on")]
    hist.sort(key=lambda h: h["effective_on"])
    if not hist:
        return [(None, None, item.get("puc"))]
    segs = [(None, hist[0]["effective_on"], hist[0].get("old_puc"))]
    for i, h in enumerate(hist):
        nxt = hist[i + 1]["effective_on"] if i + 1 < len(hist) else None
        segs.append((h["effective_on"], nxt, h.get("new_puc")))
    return segs


def _match_portal_item(sold: str, by_norm: dict, items: list):
    n = _norm_name(sold)
    if n in by_norm:
        return by_norm[n]
    best = None
    for it in items:
        pn = _norm_name(it.get("name"))
        if pn and (n.startswith(pn) or pn.startswith(n)):
            if best is None or len(pn) > len(_norm_name(best.get("name"))):
                best = it
    return best


def _brand_where(slug: str, store: str = "nordleaf"):
    mfg_where, mfg_p = mfg_clause(MANUFACTURER_BQ_NAMES.get(slug, slug))
    _cfg = store_cfg(store)
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)
    return mfg_where, mfg_p


async def refresh_puc_tiers() -> None:
    """Rebuild the PUC-tier SQL of every deal with puc_tiers from the
    portal's PUC history and the product names the brand sold."""
    items = _puc_state.get("items")
    for slug, fee in MANUFACTURER_FEES.items():
        t = fee.get("puc_tiers")
        if not t:
            continue
        if items is None:
            continue        # never fetched: keep whatever we had (nothing = all unknown)
        try:
            mfg_where, mfg_p = _brand_where(slug)
            _DS = store_cfg("nordleaf")["dataset"]
            sql = f"""
            SELECT DISTINCT oi.product_name AS name
            FROM `{_DS}.order_items` oi
            JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
            WHERE {mfg_where} {NET_ORDER_FILTER} AND {FEE_CAT_FILTER}
              {("AND (" + CATEGORY_EXPR + ") IN (" + ", ".join(repr(c) for c in t["categories"]) + ")") if t.get("categories") else ""}
              AND DATE(o.created_at, 'Europe/Berlin') >= LEAST(DATE(@tier_from),
                  DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL 60 DAY))
            """
            rows = await run_query_async(sql, mfg_p + [
                bigquery.ScalarQueryParameter("tier_from", "DATE", t["from"])])
        except Exception as exc:
            logger.warning("PUC tier name lookup failed for %s: %s", slug, exc)
            continue
        by_norm = {_norm_name(it.get("name")): it for it in items}
        thr, lo_r, hi_r = float(t["threshold"]), float(t["below"]), float(t["at_or_above"])
        whens, unmatched, preview = [], [], []
        for row in sorted(rows, key=lambda r: r["name"] or ""):
            sold = row["name"] or ""
            it = _match_portal_item(sold, by_norm, items)
            puc_now = it.get("puc") if it else None
            preview.append({"name": sold, "portal_name": it.get("name") if it else None,
                            "puc_now": puc_now,
                            "tier_now": (None if puc_now is None else (lo_r if puc_now <= thr else hi_r))})
            if not it:
                unmatched.append(sold)
                continue
            any_rate = False
            for lo, hi, puc in _puc_segments(it):
                if puc is None:
                    continue
                if hi and hi <= t["from"]:
                    continue        # segment ends before the tiers start
                cond = f"LOWER(oi.product_name) = LOWER('{_sql_str(sold)}')"
                if lo and lo > t["from"]:
                    cond += f" AND DATE(o.created_at, 'Europe/Berlin') >= DATE('{lo}')"
                if hi:
                    cond += f" AND DATE(o.created_at, 'Europe/Berlin') < DATE('{hi}')"
                whens.append(f"WHEN {cond} THEN {lo_r if float(puc) <= thr else hi_r}")
                any_rate = True
            if not any_rate:
                unmatched.append(sold)
        expr = f"(CASE {' '.join(whens)} ELSE NULL END)" if whens else "CAST(NULL AS FLOAT64)"
        new = {"sql": expr, "unmatched": unmatched, "preview": preview,
               "built_at": datetime.now(BERLIN_TZ).strftime("%Y-%m-%d %H:%M")}
        old = _puc_state["tiers"].get(slug)
        if not old or old["sql"] != expr:
            _portal_terms["version"] += 1      # new terms -> fresh cache keys
        _puc_state["tiers"][slug] = new
        logger.info("PUC tiers for %s: %d rules, %d unmatched", slug, len(whens), len(unmatched))


def _slug_of_fee(fee_info: dict):
    for k, v in MANUFACTURER_FEES.items():
        if v is fee_info:
            return k
    return None


def _tier_wrap(fee_info: dict, base_sql: str) -> str:
    """From the tier start date use the PUC-tier rate, before it base_sql."""
    t = (fee_info or {}).get("puc_tiers")
    if not t:
        return base_sql
    st = _puc_state["tiers"].get(_slug_of_fee(fee_info))
    expr = st["sql"] if st else "CAST(NULL AS FLOAT64)"
    cats = t.get("categories")
    if cats:
        # categories outside the tiers pay nothing from the start date
        cat_list = ", ".join(f"'{c}'" for c in cats)
        expr = f"(CASE WHEN ({CATEGORY_EXPR}) IN ({cat_list}) THEN {expr} ELSE 0 END)"
    return (f"(CASE WHEN DATE(o.created_at, 'Europe/Berlin') >= DATE('{t['from']}') "
            f"THEN {expr} ELSE {base_sql} END)")


def puc_unknown_col(fee_info: dict, indent: str) -> str:
    t = (fee_info or {}).get("puc_tiers")
    if not t:
        return f"{indent}0 AS puc_unknown_g"
    return (f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} AND DATE(o.created_at, 'Europe/Berlin') >= DATE('{t['from']}') "
            f"AND {_tier_wrap(fee_info, '0')} IS NULL THEN oi.quantity_after_cancellations ELSE 0 END) AS puc_unknown_g")


def _sql_str(x: str) -> str:
    return x.replace("\\", "\\\\").replace("'", "''")


def _sv_rate_sql() -> str:
    """SQL for the Super Value €/g rate of an order line: the portal's
    product kickback where one applies on that order's date, else the
    standard SV rate."""
    rules = _portal_terms["rules"]
    whens = []
    if rules is None:
        for pat, rate in SUPER_VALUE_FEE_OVERRIDES.items():
            whens.append(f"WHEN LOWER(oi.product_name) LIKE LOWER('{_sql_str(pat)}') THEN {float(rate)}")
    else:
        for ru in rules:
            cond = f"LOWER(oi.product_name) LIKE LOWER('{_sql_str(ru['name'])}%')"
            if ru.get("from"):
                cond += f" AND DATE(o.created_at, 'Europe/Berlin') >= DATE('{ru['from']}')"
            if ru.get("to"):
                cond += f" AND DATE(o.created_at, 'Europe/Berlin') < DATE('{ru['to']}')"
            whens.append(f"WHEN {cond} THEN {ru['rate']}")
    if not whens:
        return str(SUPER_VALUE_FEE_RATE)
    return f"(CASE {' '.join(whens)} ELSE {SUPER_VALUE_FEE_RATE} END)"


def _std_rate_sql(fee_info: dict) -> str:
    """Per-gram standard rate as SQL - a constant, or a CASE over order date
    when the deal has a rate_schedule ([{from: 'YYYY-MM-DD', rate}, ...])."""
    if not fee_info or fee_info.get("type") != "per_gram":
        return "0"
    base = float(fee_info.get("rate") or 0)
    sched = sorted(fee_info.get("rate_schedule") or [], key=lambda x: x["from"], reverse=True)
    if not sched:
        return _tier_wrap(fee_info, str(base))
    whens = " ".join(f"WHEN DATE(o.created_at, 'Europe/Berlin') >= DATE('{x['from']}') THEN {float(x['rate'])}"
                     for x in sched)
    return _tier_wrap(fee_info, f"(CASE {whens} ELSE {base} END)")


def fee_split_cols(store: str, indent: str = "      ", fee_info: dict = None) -> str:
    """Extra SELECT columns splitting the fee base (flowers & extracts) into
    standard (brand deal) and Super Value parts. Stores without fees or
    without the Super Value collection get zero SV columns."""
    net = "(oi.total_price_after_cancellations_and_discounts_including_vat_eur - COALESCE(oi.vat_amount_after_cancellations_eur,0))"
    has_sv = store_cfg(store)["features"].get("collections") and store_cfg(store)["features"].get("fees")
    if not has_sv:
        return (f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} THEN oi.quantity_after_cancellations ELSE 0 END) AS std_fee_volume_g,\n"
                f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} THEN {net} ELSE 0 END) AS std_fee_net_revenue_eur,\n"
                f"{indent}COALESCE(SUM(CASE WHEN {FEE_CAT_FILTER} THEN oi.quantity_after_cancellations * {_std_rate_sql(fee_info)} ELSE 0 END), 0) AS std_fee_eur,\n"
                f"{indent}0 AS sv_fee_volume_g, 0 AS sv_fee_net_revenue_eur, 0 AS sv_fee_eur,\n"
                + puc_unknown_col(fee_info, indent))
    sv = SUPER_VALUE_FILTER_EXPR
    return (f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} AND NOT {sv} THEN oi.quantity_after_cancellations ELSE 0 END) AS std_fee_volume_g,\n"
            f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} AND NOT {sv} THEN {net} ELSE 0 END) AS std_fee_net_revenue_eur,\n"
            f"{indent}COALESCE(SUM(CASE WHEN {FEE_CAT_FILTER} AND NOT {sv} THEN oi.quantity_after_cancellations * {_std_rate_sql(fee_info)} ELSE 0 END), 0) AS std_fee_eur,\n"
            f"{indent}SUM(CASE WHEN {sv} THEN oi.quantity_after_cancellations ELSE 0 END) AS sv_fee_volume_g,\n"
            f"{indent}SUM(CASE WHEN {sv} THEN {net} ELSE 0 END) AS sv_fee_net_revenue_eur,\n"
            f"{indent}COALESCE(SUM(CASE WHEN {sv} THEN oi.quantity_after_cancellations * {_tier_wrap(fee_info, _sv_rate_sql())} ELSE 0 END), 0) AS sv_fee_eur,\n"
            + puc_unknown_col(fee_info, indent))


def sv_units_col(store: str) -> str:
    """SELECT column: units sold that are Super Value flowers (0 where the
    store has no Super Value collection)."""
    if not store_cfg(store)["features"].get("collections"):
        return "0 AS sv_units"
    return f"SUM(CASE WHEN {SUPER_VALUE_FILTER_EXPR} THEN oi.quantity_after_cancellations ELSE 0 END) AS sv_units"


def calc_fee_split(fee_info: dict, r: dict) -> tuple[float, float, float]:
    """(total, standard, super_value) fee for a row carrying fee_split_cols."""
    if fee_info and fee_info.get("type") == "per_gram" and r.get("std_fee_eur") is not None:
        std = float(r.get("std_fee_eur") or 0)   # rate applied per order date in SQL
    else:
        std = calc_fee(fee_info, r.get("std_fee_volume_g", 0), r.get("std_fee_net_revenue_eur", 0))
    sv = float(r.get("sv_fee_eur") or 0) if fee_info else 0.0
    return std + sv, std, sv


# ── FREE ALLOWANCES (cumulative free grams) ──────────────────
# Some deals start with a one-time bundle of free grams (Sanity: 1,150 kg,
# Coffee Cake: 50 kg, Novacana's own "Nova" strains: 100 kg). A bundle is
# used up ACROSS periods, so whether a given month is free depends on
# everything sold before it - like a prepaid allowance. For every period
# we therefore (1) count the grams each bucket consumed before the period
# started (one small query, cached like everything else) and (2) walk the
# period's grams against what is left. Standard and Super Value grams both
# draw from the bucket; once it is empty the standard rate and the SV rate
# apply. When a bucket runs out mid-period the billable share is applied
# pro-rata to standard and SV grams of that period.
#
# fee_info["allowances"] = [ {name, free_kg, scope_sql | scope:"rest", from_date?}, ... ]
#   scope_sql : SQL predicate on oi.* selecting the bucket's products
#   "rest"    : every fee-eligible gram not claimed by an earlier bucket
#   from_date : only grams sold on/after this date count (default: all)

# ── Fixed monthly fees (Four 20, Demecan) ───────────────────
# Some brands pay a fixed amount per month whatever the volume. The
# per-gram fee is still CALCULATED like for every other brand (so the two
# can be compared), but the fixed amount is what counts as the fee. A
# partial month (e.g. month-to-date) carries the fixed amount pro-rata by
# calendar days.
def _month_fraction(period: str, start_date: str, end_date: str) -> float:
    """Share of calendar month `period` (YYYY-MM) covered by [start, end]."""
    y, m = int(period[:4]), int(period[5:7])
    first = date(y, m, 1)
    last = (date(y + (m == 12), m % 12 + 1, 1) - timedelta(days=1))
    lo = max(first, date.fromisoformat(start_date)) if start_date else first
    hi = min(last, date.fromisoformat(end_date)) if end_date else last
    if hi < lo:
        return 0.0
    return ((hi - lo).days + 1) / ((last - first).days + 1)


def _months_between(start_date: str, end_date: str) -> list:
    s = date.fromisoformat(start_date) if start_date else date(2020, 1, 1)
    e = date.fromisoformat(end_date) if end_date else datetime.now(BERLIN_TZ).date()
    out, y, m = [], s.year, s.month
    while (y, m) <= (e.year, e.month):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def _fixed_end(fee_info: dict, end_date: str) -> str:
    """end_date clamped to the deal's fixed_until (last day of the fixed fee)."""
    until = (fee_info or {}).get("fixed_until")
    if not until:
        return end_date
    if not end_date:
        return until
    return min(end_date, until)


def fixed_fee_total(fee_info: dict, start_date: str, end_date: str) -> float | None:
    fixed = (fee_info or {}).get("fixed_monthly")
    if not fixed:
        return None
    end = _fixed_end(fee_info, end_date)
    if start_date and end and end < start_date:
        return 0.0
    return sum(float(fixed) * _month_fraction(p, start_date, end)
               for p in _months_between(start_date, end))


def _allowances(fee_info: dict) -> list:
    return list((fee_info or {}).get("allowances") or [])


def _allowance_scope(a: dict, named: list) -> str:
    """SQL predicate for a bucket. "{CATEGORY}" in a scope_sql is replaced
    by CATEGORY_EXPR (which is defined after the fee table)."""
    if a.get("scope") == "rest":
        others = [n["scope_sql"] for n in named]
        sql = "(NOT (" + " OR ".join(others) + "))" if others else "TRUE"
    else:
        sql = a["scope_sql"]
    return sql.replace("{SV}", SUPER_VALUE_FILTER_EXPR).replace("{CATEGORY}", CATEGORY_EXPR)


def _allowance_since(a: dict) -> str:
    """Date window of a bucket: from_date / to_date (both inclusive, optional)."""
    out = ""
    if a.get("from_date"):
        out += f" AND DATE(o.created_at, 'Europe/Berlin') >= DATE('{a['from_date']}')"
    if a.get("to_date"):
        out += f" AND DATE(o.created_at, 'Europe/Berlin') <= DATE('{a['to_date']}')"
    return out


def allowance_cols(fee_info: dict, store: str, indent: str = "      ") -> str:
    """Extra SELECT columns: per allowance bucket, the period's standard and
    Super Value grams and the SV fee those grams would carry at full rate."""
    alw = _allowances(fee_info)
    if not alw:
        return ""
    has_sv = store_cfg(store)["features"].get("collections") and store_cfg(store)["features"].get("fees")
    sv = SUPER_VALUE_FILTER_EXPR if has_sv else "FALSE"
    named = [a for a in alw if a.get("scope") != "rest"]
    cols = []
    for i, a in enumerate(alw):
        scope = _allowance_scope(a, named) + _allowance_since(a)
        cols.append(
            f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} AND NOT {sv} AND {scope} THEN oi.quantity_after_cancellations ELSE 0 END) AS alw{i}_std_g,\n"
            f"{indent}SUM(CASE WHEN {FEE_CAT_FILTER} AND NOT {sv} AND {scope} THEN oi.quantity_after_cancellations * {_std_rate_sql(fee_info)} ELSE 0 END) AS alw{i}_std_fee,\n"
            f"{indent}SUM(CASE WHEN {sv} AND {scope} THEN oi.quantity_after_cancellations ELSE 0 END) AS alw{i}_sv_g,\n"
            f"{indent}SUM(CASE WHEN {sv} AND {scope} THEN oi.quantity_after_cancellations * {_sv_rate_sql()} ELSE 0 END) AS alw{i}_sv_fee")
    return ",\n" + ",\n".join(cols)


async def allowance_prior_usage(fee_info: dict, mfg_where: str, mfg_p: list,
                                store: str, before_date: str) -> list:
    """Grams each allowance bucket consumed BEFORE before_date (all
    categories/collections, i.e. independent of the dashboard filters)."""
    alw = _allowances(fee_info)
    if not alw:
        return []
    if not before_date:
        return [0.0] * len(alw)
    ck = cache_key("alw_prior", mfg=mfg_where, store=store, before=before_date,
                   cfg=json.dumps(alw, sort_keys=True))
    cached = cache_get(ck)
    if cached is not None:
        return list(cached)
    _DS = store_cfg(store)["dataset"]
    named = [a for a in alw if a.get("scope") != "rest"]
    cols = ",\n".join(
        f"      SUM(CASE WHEN {FEE_CAT_FILTER} AND {_allowance_scope(a, named)}{_allowance_since(a)} "
        f"THEN oi.quantity_after_cancellations ELSE 0 END) AS alw{i}_g"
        for i, a in enumerate(alw))
    sql = f"""
    SELECT
{cols}
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {NET_ORDER_FILTER}
      AND DATE(o.created_at, 'Europe/Berlin') < DATE(@alw_before)
    """
    params = mfg_p + [bigquery.ScalarQueryParameter("alw_before", "DATE", before_date)]
    rows = await run_query_async(sql, params)
    r = rows[0] if rows else {}
    used = [float(r.get(f"alw{i}_g") or 0) for i in range(len(alw))]
    cache_set(ck, used)
    return used


def apply_allowances(fee_info: dict, r: dict, used: list) -> tuple[float, float, float, list]:
    """Fee for one row (period) of a deal with free allowances.
    `used` holds grams consumed per bucket before this row and is UPDATED in
    place so consecutive rows (months) draw from the same bundles.
    A bucket flagged gates_all (Sanity's Coffee Cake) keeps EVERY gram of
    the brand free while it still has free grams left.
    Returns (total, standard, super_value, bucket_details)."""
    alw = _allowances(fee_info)
    # Grams outside every bucket (e.g. Novacana's third-party products) pay
    # the normal rates from the first gram.
    other_std_fee = float(r.get("std_fee_eur") or 0)
    other_sv_fee = float(r.get("sv_fee_eur") or 0)
    if fee_info.get("charge_only_buckets"):
        # Only products inside a bucket carry a kickback at all (Novacana:
        # its own Nova strains); everything else attributed to the brand is
        # free. Setting "other" to the buckets' own fees makes the remainder
        # computed below exactly zero.
        other_std_fee = sum(float(r.get(f"alw{i}_std_fee") or 0) for i in range(len(alw)))
        other_sv_fee = sum(float(r.get(f"alw{i}_sv_fee") or 0) for i in range(len(alw)))
    for i, a in enumerate(alw):
        other_std_fee -= float(r.get(f"alw{i}_std_fee") or 0)
        other_sv_fee -= float(r.get(f"alw{i}_sv_fee") or 0)

    # First pass: each bucket against its own bundle.
    rows = []
    for i, a in enumerate(alw):
        std_g = float(r.get(f"alw{i}_std_g") or 0)
        sv_g = float(r.get(f"alw{i}_sv_g") or 0)
        total_g = std_g + sv_g
        free_cap = float(a.get("free_kg") or 0) * 1000
        remaining = max(0.0, free_cap - used[i])
        free_g = min(total_g, remaining)
        used_before = used[i]
        used[i] += total_g
        rows.append({"a": a, "used_before": used_before, "std_g": std_g, "sv_g": sv_g, "total_g": total_g, "free_g": free_g,
                     "std_fee_full": float(r.get(f"alw{i}_std_fee") or 0),
                     "sv_fee_full": float(r.get(f"alw{i}_sv_fee") or 0),
                     "remaining_before": remaining, "remaining_after": max(0.0, free_cap - used[i])})

    # Gate: while a gates_all bucket still has free grams, nothing is
    # charged. In the period it runs out, the share of the period that was
    # still gated follows that bucket's own free share.
    gate_free_frac = 0.0
    for x in rows:
        if x["a"].get("gates_all") and x["remaining_before"] > 0:
            frac = (x["free_g"] / x["total_g"]) if x["total_g"] else 1.0
            gate_free_frac = max(gate_free_frac, frac)
    gate_bill = 1.0 - gate_free_frac
    # A gate may leave Super Value grams out: they then pay from the first gram.
    sv_gate = 1.0 if any(a.get("gates_all") and a.get("gate_exempt_sv") for a in alw) else gate_bill

    std_fee = max(0.0, other_std_fee) * gate_bill
    sv_fee = max(0.0, other_sv_fee) * sv_gate
    details = []
    for x in rows:
        own_bill = ((x["total_g"] - x["free_g"]) / x["total_g"]) if x["total_g"] else 0.0
        # The gating bucket's own free grams ARE the gate - applying the gate
        # to it again would discount it twice.
        is_gate = bool(x["a"].get("gates_all"))
        bill = own_bill if is_gate else own_bill * gate_bill
        bill_sv = own_bill if is_gate else own_bill * sv_gate
        std_fee += x["std_fee_full"] * bill
        sv_fee += x["sv_fee_full"] * bill_sv
        details.append({
            "name": x["a"].get("name"), "free_kg": x["a"].get("free_kg"),
            "gates_all": bool(x["a"].get("gates_all")),
            "gate_exempt_sv": bool(x["a"].get("gate_exempt_sv")),
            "billable_sv_g": x["sv_g"] * bill_sv,
            "used_before_g": x["used_before"],
            "period_g": x["total_g"],
            "free_g": x["total_g"] - (x["std_g"] * bill + x["sv_g"] * bill_sv),
            "billable_g": x["std_g"] * bill + x["sv_g"] * bill_sv,
            "remaining_g": x["remaining_after"],
        })
    return std_fee + sv_fee, std_fee, sv_fee, details


def _split_category_param(category: str) -> tuple[list, bool, bool, list]:
    """Split a (possibly comma-separated) category string into plain
    categories, flags for the Super Value / Excl. Super Value tokens,
    and any journey collection ids carried via the __journeys__ token
    (format: __journeys__:id1|id2|...)."""
    cats = [c.strip() for c in category.split(",") if c.strip()]
    super_value = SUPER_VALUE_TOKEN in cats
    super_value_excl = SUPER_VALUE_EXCL_TOKEN in cats
    journey_ids = []
    for c in cats:
        if c.startswith("__journeys__:"):
            journey_ids = [j for j in c.split(":", 1)[1].split("|") if j.isdigit()]
    cats = [c for c in cats
            if c not in (SUPER_VALUE_TOKEN, SUPER_VALUE_EXCL_TOKEN)
            and not c.startswith("__journeys__:")]
    return cats, super_value, super_value_excl, journey_ids


# ── Canonical product names ──────────────────────────────────
# Products get renamed in Shopify; order_items keeps the name at order
# time, which splits one product into several rows. We therefore group
# by product_id and display the CURRENT Shopify title (latest sync
# snapshot), so any future rename automatically folds all history into
# the updated name. A " | Nur Rezept" suffix is stripped so Rezept-only
# duplicates merge with their base product when the names align, and
# PRODUCT_NAME_OVERRIDES allows explicit manual merges (key = the name
# as it would be displayed, value = the name to merge it into).
CANON_PRODUCTS_CTE = f"""canon_products AS (
      SELECT CAST(id AS STRING) AS product_id, title AS current_title
      FROM `{_SOURCE_SHOPIFY_DATASET}.products`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1
    )"""

PRODUCT_NAME_OVERRIDES: dict = {
    # "Old or duplicate display name": "Name to merge into",
}


def _canonical_name_expr() -> str:
    """SQL expression for the canonical product name. Requires the query
    to LEFT JOIN canon_products cn ON cn.product_id = oi.product_id."""
    base = "COALESCE(cn.current_title, oi.product_name)"
    base = f"REGEXP_REPLACE({base}, r'\\s*\\|\\s*Nur Rezept$', '')"
    if PRODUCT_NAME_OVERRIDES:
        def esc(s: str) -> str:
            return s.replace("\\", "\\\\").replace("'", "\\'")
        whens = " ".join(
            f"WHEN {base} = '{esc(k)}' THEN '{esc(v)}'"
            for k, v in PRODUCT_NAME_OVERRIDES.items()
        )
        return f"(CASE {whens} ELSE {base} END)"
    return f"({base})"


CANONICAL_NAME_EXPR = _canonical_name_expr()


# ── Multi-store support (HTV Sales Dashboard) ────────────────
# Each store has its own datamart + Shopify source dataset and its own
# feature set. "nordleaf" keeps the original behaviour exactly.
_BQ_PROJECT = PROJECT_DATASET.split(".")[0]
STORES = {
    "nordleaf": {
        "label": "NORDLEAF",
        "dataset": PROJECT_DATASET,
        "shop_where": "",  # single-store dataset, no shop_id column
        "source_shopify": _SOURCE_SHOPIFY_DATASET,
        "features": {"categories": True, "collections": True, "journeys": False,
                     "targets": True, "fees": True, "config_brands": True,
                     "variant_detail": False},
    },
    "prio-one": {
        "label": "PRIO ONE",
        "dataset": f"{_BQ_PROJECT}.datamarts_unified",
        "shop_where": "AND o.shop_id = 'prio_one'",
        "source_shopify": f"{_BQ_PROJECT}.source_shopify_prio_one",
        # variant_detail: pharmacy products come in pack sizes (126 St., 63 St.)
        # with their own PZN — the products table breaks down by variant and
        # shows pack size + PZN in place of the (empty) category column.
        "features": {"categories": False, "collections": False, "journeys": True,
                     "targets": False, "fees": False, "config_brands": False,
                     "variant_detail": True},
    },
}


def store_cfg(store: str) -> dict:
    """Resolve a store key to its config, defaulting to nordleaf."""
    return STORES.get(store if store in STORES else "nordleaf")


# ── Manufacturer fallbacks ───────────────────────────────────
# Some products aren't tagged with a manufacturer in Shopify yet (they land
# in "Unknown"). Per-store fallback rules map them by product-name prefix.
# COALESCE order = the Shopify value wins as soon as it's filled in, so this
# fix retires itself once the store data is corrected.
MANUFACTURER_FALLBACKS = {
    "prio-one": [
        ("Dilaya", "NextGen Pharma"),
        ("Junaya", "NextGen Pharma"),
        ("Lyviana", "NextGen Pharma"),
    ],
}


def manufacturer_expr(store: str) -> str:
    """SQL expression for the manufacturer name incl. per-store fallbacks."""
    rules = MANUFACTURER_FALLBACKS.get(store)
    if not rules:
        return "oi.product_manufacturer_name"

    def esc(s: str) -> str:
        return s.replace("\\", "\\\\").replace("'", "\\'")

    whens = " ".join(
        f"WHEN STARTS_WITH(oi.product_name, '{esc(prefix)}') THEN '{esc(mfg)}'"
        for prefix, mfg in rules
    )
    return (
        "COALESCE(NULLIF(TRIM(oi.product_manufacturer_name), ''), "
        f"CASE {whens} ELSE NULL END)"
    )


def canon_products_cte(store: str = "nordleaf") -> str:
    """canon_products CTE against the given store's Shopify source dataset."""
    src = store_cfg(store)["source_shopify"]
    return f"""canon_products AS (
      SELECT CAST(id AS STRING) AS product_id, title AS current_title
      FROM `{src}.products`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1
    )"""


# ── "Journeys" filter (Prio One) ─────────────────────────────
# Prio One's Shopify collections are therapy areas / patient journeys
# (Menopause, GLP-1, Kinderwunsch, ...). The menu lists them live from
# the source data; the filter matches order items whose product belongs
# to ANY selected collection (membership via the `collects` table).
JOURNEYS_TOKEN = "__journeys__"
# Per Adaora (2026-08-28): only these three stay hidden from the Journeys
# menu. Do NOT add new collections here — new Shopify collections should
# always appear in the menu automatically.
JOURNEY_EXCLUDE_TITLES = {"apo.com products", "PayPal Excluded", "Sets"}


def _smart_collection_specs(store: str) -> dict:
    """id → {"disjunctive": bool, "rules": [dict]} for the store's smart
    collections (latest snapshot). Rules arrive as stringified dicts in the
    source data; parsed with ast.literal_eval. Cached."""
    ck = cache_key("smart_specs", store=store)
    cached = cache_get(ck)
    if cached is not None:
        return cached
    src = store_cfg(store)["source_shopify"]
    sql = f"""
    SELECT CAST(id AS STRING) AS id,
           LOWER(CAST(disjunctive AS STRING)) AS disj,
           TO_JSON_STRING(rules) AS rules
    FROM `{src}.smart_collections`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1
    """
    out = {}
    for r in run_query(sql, []):
        try:
            raw = json.loads(r["rules"] or "[]")
            rules = []
            for item in raw:
                if isinstance(item, str):
                    item = ast.literal_eval(item)
                if isinstance(item, dict):
                    rules.append(item)
            out[r["id"]] = {"disjunctive": r["disj"] == "true", "rules": rules}
        except Exception:
            out[r["id"]] = {"disjunctive": False, "rules": None}
    cache_set(ck, out)
    return out


def _smart_rule_sql(store: str, rule: dict):
    """Translate one Shopify smart-collection rule into SQL over the latest
    products snapshot (alias p). Returns None for unsupported rules."""
    src = store_cfg(store)["source_shopify"]

    def esc(s: str) -> str:
        return str(s).replace("\\", "\\\\").replace("'", "\\'")

    col, rel = rule.get("column"), rule.get("relation")
    cond = str(rule.get("condition", ""))
    if col == "variant_price" and rel in ("less_than", "greater_than", "equals"):
        try:
            val = float(cond)
        except ValueError:
            return None
        op = {"less_than": "<", "greater_than": ">", "equals": "="}[rel]
        return (f"EXISTS (SELECT 1 FROM (SELECT * FROM `{src}.product_variants` "
                "QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1) v "
                f"WHERE v.product_id = p.id AND SAFE_CAST(v.price AS FLOAT64) {op} {val})")
    if col == "title" and rel in ("contains", "not_contains", "equals"):
        if rel == "equals":
            return f"p.title = '{esc(cond)}'"
        neg = "= 0" if rel == "not_contains" else "> 0"
        return f"STRPOS(LOWER(p.title), LOWER('{esc(cond)}')) {neg}"
    if col in ("type", "product_type") and rel in ("equals", "contains", "not_contains"):
        if rel == "equals":
            return f"COALESCE(p.product_type, '') = '{esc(cond)}'"
        neg = "= 0" if rel == "not_contains" else "> 0"
        return f"STRPOS(LOWER(COALESCE(p.product_type, '')), LOWER('{esc(cond)}')) {neg}"
    if col == "vendor" and rel == "equals":
        return f"p.vendor = '{esc(cond)}'"
    if col == "tag" and rel in ("equals", "not_equals"):
        pat = re.escape(cond).replace("'", "\\'")
        expr = f"REGEXP_CONTAINS(COALESCE(p.tags, ''), r'(^|,)\\s*{pat}\\s*($|,)')"
        return f"NOT {expr}" if rel == "not_equals" else expr
    return None


def _smart_membership_sql(store: str, spec: dict):
    """Subquery returning product ids matching a smart collection's rules,
    or None if any rule is unsupported."""
    if not spec or not spec.get("rules"):
        return None
    src = store_cfg(store)["source_shopify"]
    parts = [_smart_rule_sql(store, r) for r in spec["rules"]]
    if any(p is None for p in parts):
        return None
    joiner = " OR " if spec["disjunctive"] else " AND "
    return (f"SELECT CAST(p.id AS STRING) FROM (SELECT * FROM `{src}.products` "
            "QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1) p "
            f"WHERE UPPER(p.status) = 'ACTIVE' AND ({joiner.join(parts)})")


def _journeys_filter_sql(journey_ids: list, param_name: str = "journey_ids") -> tuple[str, list]:
    """Filter order items to products in ANY of the given Prio One collections.
    Custom collections match via `collects`; smart collections via their rules."""
    store = "prio-one"
    src = store_cfg(store)["source_shopify"]
    specs = _smart_collection_specs(store)
    smart_ids = [str(j) for j in journey_ids if str(j) in specs]
    custom_ids = [int(j) for j in journey_ids if str(j) not in specs]
    ors, params = [], []
    if custom_ids:
        ors.append(f"oi.product_id IN (SELECT CAST(product_id AS STRING) "
                   f"FROM `{src}.collects` WHERE collection_id IN UNNEST(@{param_name}))")
        params.append(bigquery.ArrayQueryParameter(param_name, "INT64", custom_ids))
    for sid in smart_ids:
        msql = _smart_membership_sql(store, specs.get(sid))
        if msql:
            ors.append(f"oi.product_id IN ({msql})")
    if not ors:
        return "TRUE", []
    return "(" + " OR ".join(ors) + ")", params


def _cat_filter_sql(category: str, param_name: str = "category") -> tuple[str, list]:
    """Build category filter SQL clause + params from a (possibly comma-separated) category string.

    Returns (sql_fragment, params) where sql_fragment is empty string if no filter,
    or 'AND (<category_expr>) = @<param>' / 'AND (<category_expr>) IN UNNEST(@<param>s)'.
    """
    if not category:
        return "", []
    cats, super_value, super_value_excl, journey_ids = _split_category_param(category)
    frags, params = [], []
    if len(cats) == 1:
        frags.append(f"AND ({CATEGORY_EXPR}) = @{param_name}")
        params.append(bigquery.ScalarQueryParameter(param_name, "STRING", cats[0]))
    elif cats:
        arr_name = f"{param_name}s"
        frags.append(f"AND ({CATEGORY_EXPR}) IN UNNEST(@{arr_name})")
        params.append(bigquery.ArrayQueryParameter(arr_name, "STRING", cats))
    if super_value:
        frags.append(f"AND {SUPER_VALUE_FILTER_EXPR}")
    if super_value_excl:
        frags.append(f"AND {SUPER_VALUE_EXCLUDE_EXPR}")
    if journey_ids:
        # NOTE: fixed param name "journey_ids" so this fragment stays compatible
        # with the params emitted by date_params() (helpers reuse the SQL
        # fragment while taking the parameters from date_params).
        j_sql, j_p = _journeys_filter_sql(journey_ids)
        frags.append(f"AND {j_sql}")
        params.extend(j_p)
    return " ".join(frags), params


def _product_line_sql(product_line: str, is_novacana: bool = False) -> tuple[str, list]:
    """Build product-line filter SQL + params.

    ``product_line`` may be comma-separated for multi-select.
    ``is_novacana``: when True, match on both product_brand_name AND
    product_manufacturer_name (because Novacana swaps brand↔manufacturer).
    Returns (sql_fragment, params) where sql_fragment starts with 'AND'.
    """
    if not product_line:
        return "", []
    lines = [l.strip() for l in product_line.split(",") if l.strip()]
    if is_novacana:
        if len(lines) == 1:
            return (
                "AND (oi.product_brand_name = @product_line OR oi.product_manufacturer_name = @product_line)",
                [bigquery.ScalarQueryParameter("product_line", "STRING", lines[0])],
            )
        return (
            "AND (oi.product_brand_name IN UNNEST(@product_lines) OR oi.product_manufacturer_name IN UNNEST(@product_lines))",
            [bigquery.ArrayQueryParameter("product_lines", "STRING", lines)],
        )
    if len(lines) == 1:
        return (
            "AND oi.product_brand_name = @product_line",
            [bigquery.ScalarQueryParameter("product_line", "STRING", lines[0])],
        )
    return (
        "AND oi.product_brand_name IN UNNEST(@product_lines)",
        [bigquery.ArrayQueryParameter("product_lines", "STRING", lines)],
    )


def _slug_has_novacana(slug: str) -> bool:
    """Check if a slug (possibly comma-separated) includes novacana."""
    if not slug:
        return False
    return "novacana" in [s.strip() for s in slug.split(",")]


def _data_max_ts(store: str):
    """Latest order timestamp present in a store's data (cached until the next
    DWH refresh). The warehouse only loads every 2h, so the current day is
    always partial — this is where it actually stops."""
    ck = cache_key("data_max_ts", store=store)
    c = cache_get(ck)
    if c is not None:
        return c.get("mx")
    cfg = store_cfg(store)
    sql = f"SELECT MAX(o.created_at) AS mx FROM `{cfg['dataset']}.orders` o WHERE TRUE {cfg['shop_where']}"
    try:
        rows = run_query(sql, [])
        mx = rows[0].get("mx") if rows else None
    except Exception as exc:
        logger.warning("data_max_ts lookup failed: %s", exc)
        mx = None
    cache_set(ck, {"mx": mx})
    return mx


def _comp_window(start: str, end: str, comp_start: str, comp_end: str,
                 start_time: str, end_time: str, store: str):
    """Shopify-style like-for-like comparison window.

    The current period is usually cut short by the warehouse cutoff (e.g. "Sep
    1-4" really ends 09:10 on the 4th). Comparing that against a COMPLETE
    previous period makes every delta look negative. So when the current window
    is truncated, shorten the comparison window by the same amount and compare
    equal elapsed spans — which is what Shopify's own comparisons do.

    Returns (comp_ts_start, comp_ts_end, truncated).
    """
    def _ts(d: str, t: str):
        return datetime.strptime(f"{d} {t}", "%Y-%m-%d %H:%M").replace(tzinfo=BERLIN_TZ)

    st = start_time or "00:00"
    et = end_time or "23:59"
    cur_s, cur_e = _ts(start, st), _ts(end, et)
    cs_ts, ce_ts = _ts(comp_start, st), _ts(comp_end, et)
    truncated = False

    # Which END of the comparison window to trim depends on what it represents.
    # A CONTIGUOUS "previous period" (comp_end is the day right before start)
    # ends at a real boundary, so the meaningful sub-window is the LAST
    # `elapsed` of it -> trim the START (end-anchored). This is what Shopify
    # does. An OFFSET comparison (MoM / WoW / YoY: the window sits a whole
    # month/week/year back and BEGINS at the equivalent point) must instead
    # trim the END, so "Sep 1-4 to 09:10" is read against "Aug 1-4 to 09:10".
    # Exception: a window of exactly 1 day or a whole number of weeks whose
    # "previous period" is the day / week(s) right before it is ALSO an offset
    # comparison (today vs yesterday, this week vs last week). Weekday and
    # time-of-day alignment matter more there than the period boundary, so
    # treat those as offset (start-anchored). Verified 2026-09-04: the old rule
    # compared "Sep 4 00:00-13:11" with "Sep 3 10:48-23:59" (-55% orders).
    try:
        _s = datetime.strptime(start, "%Y-%m-%d").date()
        _e = datetime.strptime(end, "%Y-%m-%d").date()
        _cs = datetime.strptime(comp_start, "%Y-%m-%d").date()
        _ce = datetime.strptime(comp_end, "%Y-%m-%d").date()
        cur_days = (_e - _s).days + 1
        same_len = (_ce - _cs).days + 1 == cur_days
        contiguous = _ce == _s - timedelta(days=1)
        if contiguous and same_len and (cur_days == 1 or cur_days % 7 == 0):
            contiguous = False
    except Exception:
        contiguous = False

    mx = _data_max_ts(store)
    if mx is not None:
        mx_b = mx.astimezone(BERLIN_TZ) if mx.tzinfo else mx.replace(tzinfo=timezone.utc).astimezone(BERLIN_TZ)
        if cur_s < mx_b < cur_e:
            elapsed = mx_b - cur_s
            if contiguous:
                capped = ce_ts - elapsed
                if capped > cs_ts:
                    cs_ts, truncated = capped, True
            else:
                capped = cs_ts + elapsed
                if capped < ce_ts:
                    ce_ts, truncated = capped, True
    return cs_ts, ce_ts, truncated


def date_params(start_date: str, end_date: str, category: str = "", product_line: str = "", is_novacana: bool = False,
                start_time: str = "", end_time: str = ""):
    """Build date + category + product_line filter SQL + params.

    ``category`` may be a single value or comma-separated list.
    ``product_line`` filters by product_brand_name (+ manufacturer for Novacana).
    ``start_time``/``end_time`` ("HH:MM", Europe/Berlin) optionally narrow the
    range to a time-of-day window (Shopify-style). Without them the legacy
    whole-day DATE() boundaries apply unchanged.
    """
    clauses, params = [], []
    if start_date:
        params.append(bigquery.ScalarQueryParameter("start_date", "DATE", start_date))
        if start_time:
            # Loose DATE guard keeps partition pruning; the precise bound is the timestamp.
            clauses.append("DATE(o.created_at, 'Europe/Berlin') >= DATE_SUB(@start_date, INTERVAL 1 DAY)")
            clauses.append("o.created_at >= TIMESTAMP(DATETIME(@start_date, @start_time), 'Europe/Berlin')")
            params.append(bigquery.ScalarQueryParameter("start_time", "TIME", start_time + ":00"))
        else:
            clauses.append("DATE(o.created_at, 'Europe/Berlin') >= @start_date")
    if end_date:
        params.append(bigquery.ScalarQueryParameter("end_date", "DATE", end_date))
        if end_time:
            clauses.append("DATE(o.created_at, 'Europe/Berlin') <= DATE_ADD(@end_date, INTERVAL 1 DAY)")
            clauses.append("o.created_at <= TIMESTAMP(DATETIME(@end_date, @end_time), 'Europe/Berlin')")
            params.append(bigquery.ScalarQueryParameter("end_time", "TIME", end_time + ":59"))
        else:
            clauses.append("DATE(o.created_at, 'Europe/Berlin') <= @end_date")
    if category:
        cats, super_value, super_value_excl, journey_ids = _split_category_param(category)
        if len(cats) == 1:
            clauses.append(f"({CATEGORY_EXPR}) = @category")
            params.append(bigquery.ScalarQueryParameter("category", "STRING", cats[0]))
        elif cats:
            clauses.append(f"({CATEGORY_EXPR}) IN UNNEST(@categories)")
            params.append(bigquery.ArrayQueryParameter("categories", "STRING", cats))
        if super_value:
            clauses.append(SUPER_VALUE_FILTER_EXPR)
        if super_value_excl:
            clauses.append(SUPER_VALUE_EXCLUDE_EXPR)
        if journey_ids:
            j_sql, j_p = _journeys_filter_sql(journey_ids)
            clauses.append(j_sql)
            params.extend(j_p)
    if product_line:
        pl_sql, pl_p = _product_line_sql(product_line, is_novacana=is_novacana)
        # pl_sql starts with "AND", strip it for clauses list
        clauses.append(pl_sql.lstrip("AND "))
        params.extend(pl_p)
    where = (" AND " + " AND ".join(clauses)) if clauses else ""
    return where, params


# ============================================================
# PAGE ROUTES — Login + Dashboard
# ============================================================
@app.get("/brand/{hashed_slug}", response_class=HTMLResponse)
async def brand_page(request: Request, hashed_slug: str):
    """Show dashboard if logged in, otherwise redirect to login."""
    slug = resolve_slug(hashed_slug)

    # Check session
    if request.session.get("slug") != slug:
        return templates.TemplateResponse("login.html", {
            "request": request,
            "slug": slug,
            "hashed_slug": hashed_slug,
            "manufacturer_name": get_display_name(slug),
            "error": "",
        })

    fee = MANUFACTURER_FEES.get(slug, {})
    brand = BRAND_CONFIG.get(slug, {"color": "#1e293b", "logo": "", "name": slug})
    return templates.TemplateResponse("dashboard.html", {
        "request": request,
        "slug": slug,
        "hashed_slug": hashed_slug,
        "manufacturer_name": get_display_name(slug),
        "fee": fee,
        "brand": brand,
    })


@app.post("/brand/{hashed_slug}/login")
async def brand_login(request: Request, hashed_slug: str, password: str = Form(...)):
    """Handle login form submission."""
    slug = resolve_slug(hashed_slug)
    display_name = get_display_name(slug)
    client_ip = request.client.host if request.client else "unknown"

    # Rate limiting
    if not check_rate_limit(client_ip):
        return templates.TemplateResponse("login.html", {
            "request": request, "slug": slug, "hashed_slug": hashed_slug,
            "manufacturer_name": display_name,
            "error": "Too many login attempts. Please try again in 15 minutes.",
        }, status_code=429)

    # Check password expiry
    if is_password_expired(slug):
        return templates.TemplateResponse("login.html", {
            "request": request, "slug": slug, "hashed_slug": hashed_slug,
            "manufacturer_name": display_name,
            "error": "Your password has expired. Please contact HTV for a new password.",
        }, status_code=403)

    # Verify password
    if not verify_password(slug, password):
        record_failed_attempt(client_ip)
        return templates.TemplateResponse("login.html", {
            "request": request, "slug": slug, "hashed_slug": hashed_slug,
            "manufacturer_name": display_name,
            "error": "Invalid password. Please try again.",
        }, status_code=401)

    # Success — set session
    request.session["slug"] = slug
    request.session["login_time"] = datetime.now().isoformat()
    return RedirectResponse(url=f"/brand/{hashed_slug}", status_code=303)


@app.get("/brand/{hashed_slug}/logout")
async def brand_logout(request: Request, hashed_slug: str):
    """Clear session and redirect to login."""
    request.session.clear()
    return RedirectResponse(url=f"/brand/{hashed_slug}", status_code=303)


# ============================================================
# API HELPER FUNCTIONS — DRY query logic for brand and recon APIs
# ============================================================
async def _get_summary(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", compare_start: str = "", compare_end: str = "",
    product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for summary query, used by both brand and recon APIs."""

    # Check cache first
    ck = cache_key("summary", slug=slug, s=start_date, e=end_date, cat=category,
                   cs=compare_start, ce=compare_end, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, category, product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    cat_sql, _cat_p = _cat_filter_sql(category)  # standalone fragment for prev CTEs (params already in date_p)
    pl_sql, _pl_p = _product_line_sql(product_line, is_novacana=_nova)  # standalone fragment for prev CTEs

    # If the frontend doesn't supply explicit compare dates, fall back to
    # the "previous period" logic (same-length window before start_date).
    s = start_date or "2020-01-01"
    e = end_date or datetime.now().strftime("%Y-%m-%d")
    cs = compare_start or ""
    ce = compare_end or ""

    # Build comparison WHERE clause
    comp_extra_p = []
    if cs and ce:
        # Frontend sent explicit comparison dates. Build the window from exact
        # timestamps and cap it to the same elapsed span as the current period
        # (see _comp_window) so the deltas are like-for-like, as in Shopify.
        _cts, _cte, _trunc = _comp_window(s, e, cs, ce, start_time, end_time, store)
        compare_clause = (
            "o.created_at >= @comp_ts_start AND o.created_at <= @comp_ts_end "
            "AND DATE(o.created_at, 'Europe/Berlin') >= DATE_SUB(DATE(@comp_start), INTERVAL 1 DAY) "
            "AND DATE(o.created_at, 'Europe/Berlin') <= DATE_ADD(DATE(@comp_end), INTERVAL 1 DAY)"
        )
        comp_extra_p = [
            bigquery.ScalarQueryParameter("comp_ts_start", "TIMESTAMP", _cts),
            bigquery.ScalarQueryParameter("comp_ts_end", "TIMESTAMP", _cte),
        ]
        _comp_info = {"truncated": _trunc,
                      "start": _cts.strftime("%Y-%m-%d %H:%M"),
                      "end": _cte.strftime("%Y-%m-%d %H:%M")}
    else:
        # Default: mirror-length window right before the current start
        compare_clause = (
            "DATE(o.created_at, 'Europe/Berlin') >= DATE_SUB(DATE(@comp_start), "
            "INTERVAL DATE_DIFF(DATE(@comp_end), DATE(@comp_start), DAY) DAY) "
            "AND DATE(o.created_at, 'Europe/Berlin') < DATE(@comp_start)"
        )
        cs = s
        ce = e
        _comp_info = {"truncated": False}

    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)

    sql = f"""
    WITH curr AS (
      SELECT
        COUNT(DISTINCT o.order_id) AS prescriptions,
        SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur) AS revenue_eur,
        SUM(oi.quantity_after_cancellations) AS sales_volume_g,
        (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur,
        -- Shopify "Net sales" equivalent: products ex VAT after discounts + the
        -- Rx fee after its own discounts (Rezeptgebühr is taxed at 0%, so no VAT
        -- to strip). Still order-date based, so reversals differ from Shopify.
        (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)
         + COALESCE(SUM(oi.prescription_fees.allocated_value_after_cancellations_and_discounts_eur),0)) AS net_sales_fee_eur,
        SAFE_DIVIDE(SUM(oi.cancelled_quantity), SUM(oi.quantity_before_cancellations)) AS cancellation_rate,
        SAFE_DIVIDE(SUM(oi.quantity_after_cancellations), COUNT(DISTINCT o.order_id)) AS avg_g_per_prescription,
        SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), NULLIF(SUM(oi.quantity_after_cancellations),0)) AS avg_eur_per_g,
        SAFE_DIVIDE(COUNT(oi.order_item_id), COUNT(DISTINCT o.order_id)) AS avg_products_per_order,
        COUNT(DISTINCT o.customer_id) AS total_patients,
        SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), COUNT(DISTINCT o.order_id)) AS avg_order_value,
        SUM(CASE WHEN {FEE_CAT_FILTER} THEN oi.quantity_after_cancellations ELSE 0 END) AS fee_volume_g,
        SUM(CASE WHEN {FEE_CAT_FILTER} THEN (oi.total_price_after_cancellations_and_discounts_including_vat_eur - COALESCE(oi.vat_amount_after_cancellations_eur,0)) ELSE 0 END) AS fee_net_revenue_eur,
{fee_split_cols(store, "        ", MANUFACTURER_FEES.get(slug, {}))}{allowance_cols(MANUFACTURER_FEES.get(slug, {}), store, "        ")}
      FROM `{_DS}.order_items` oi
      JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
      WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    ),
    repeat_stats AS (
      SELECT
        SAFE_DIVIDE(
          COUNTIF(lifetime_orders >= 2),
          COUNT(*)
        ) AS repeat_purchase_rate
      FROM (
        -- Get customers who ordered in the selected period
        SELECT DISTINCT o.customer_id
        FROM `{_DS}.order_items` oi
        JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
        WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
      ) period_customers
      JOIN (
        -- Count LIFETIME orders per customer (no date filter)
        SELECT o.customer_id, COUNT(DISTINCT o.order_id) AS lifetime_orders
        FROM `{_DS}.order_items` oi
        JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
        WHERE {mfg_where} {NET_ORDER_FILTER}
        GROUP BY 1
      ) lifetime ON period_customers.customer_id = lifetime.customer_id
    ),
    prev AS (
      SELECT
        COUNT(DISTINCT o.order_id) AS prescriptions,
        SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur) AS revenue_eur,
        SUM(oi.quantity_after_cancellations) AS sales_volume_g,
        (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur,
        -- Shopify "Net sales" equivalent: products ex VAT after discounts + the
        -- Rx fee after its own discounts (Rezeptgebühr is taxed at 0%, so no VAT
        -- to strip). Still order-date based, so reversals differ from Shopify.
        (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)
         + COALESCE(SUM(oi.prescription_fees.allocated_value_after_cancellations_and_discounts_eur),0)) AS net_sales_fee_eur,
        COUNT(DISTINCT o.customer_id) AS total_patients,
        SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), NULLIF(SUM(oi.quantity_after_cancellations),0)) AS avg_eur_per_g,
        SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), COUNT(DISTINCT o.order_id)) AS avg_order_value,
        SAFE_DIVIDE(SUM(oi.quantity_after_cancellations), COUNT(DISTINCT o.order_id)) AS avg_g_per_prescription
      FROM `{_DS}.order_items` oi
      JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
      WHERE {mfg_where} {NET_ORDER_FILTER}
        AND {compare_clause}
        {cat_sql} {pl_sql}
    ),
    prev_repeat AS (
      SELECT
        SAFE_DIVIDE(COUNTIF(lifetime_orders >= 2), COUNT(*)) AS repeat_purchase_rate
      FROM (
        SELECT DISTINCT o.customer_id
        FROM `{_DS}.order_items` oi
        JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
        WHERE {mfg_where} {NET_ORDER_FILTER}
          AND {compare_clause}
          {cat_sql} {pl_sql}
      ) prev_customers
      JOIN (
        SELECT o.customer_id, COUNT(DISTINCT o.order_id) AS lifetime_orders
        FROM `{_DS}.order_items` oi
        JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
        WHERE {mfg_where} {NET_ORDER_FILTER}
        GROUP BY 1
      ) lifetime ON prev_customers.customer_id = lifetime.customer_id
    )
    SELECT
      c.*, p.prescriptions AS prev_rx, p.revenue_eur AS prev_rev,
      p.sales_volume_g AS prev_vol, p.net_revenue_eur AS prev_net,
      p.net_sales_fee_eur AS prev_net_sales_fee,
      p.total_patients AS prev_patients, p.avg_eur_per_g AS prev_epg,
      p.avg_order_value AS prev_aov, p.avg_g_per_prescription AS prev_gpo,
      rp.repeat_purchase_rate, pr.repeat_purchase_rate AS prev_repeat_rate
    FROM curr c, prev p, repeat_stats rp, prev_repeat pr
    """

    params = mfg_p + [
        bigquery.ScalarQueryParameter("comp_start", "DATE", cs),
        bigquery.ScalarQueryParameter("comp_end", "DATE", ce),
        *comp_extra_p,
    ] + date_p

    rows = await run_query_async(sql, params)
    r = rows[0] if rows else {}
    fee = MANUFACTURER_FEES.get(slug, {})
    alw_detail = []
    if _allowances(fee):
        # Free bundles are walked MONTH BY MONTH (a gate that closes in
        # September must not discount August), so the period total is the
        # sum of the monthly rows, never one big pro-rata over the range.
        tr = await _get_trends(mfg_name, slug, start_date, end_date, category, product_line,
                               start_time, end_time, store)
        months = tr.get("data", [])
        fee_std = sum(float(x.get("fee_std") or 0) for x in months)
        fee_sv = sum(float(x.get("fee_sv") or 0) for x in months)
        fee_amount = fee_std + fee_sv
        alw_detail = []
        for i in range(len(_allowances(fee))):
            per = [x["allowances"][i] for x in months if x.get("allowances")]
            if not per:
                continue
            alw_detail.append({
                **per[0],
                "used_before_g": per[0]["used_before_g"],
                "period_g": sum(p["period_g"] for p in per),
                "free_g": sum(p["free_g"] for p in per),
                "billable_g": sum(p["billable_g"] for p in per),
                "billable_sv_g": sum(p.get("billable_sv_g", 0) for p in per),
                "remaining_g": per[-1]["remaining_g"],
            })
    else:
        fee_amount, fee_std, fee_sv = calc_fee_split(fee, r)
    fee_calc = fee_amount
    fee_fixed = fixed_fee_total(fee, start_date, end_date)
    if fee_fixed is not None:
        if fee.get("fixed_until"):
            # Fixed up to fixed_until, calculated after it: the period total
            # is the sum of the monthly rows (each carries the right one).
            tr = await _get_trends(mfg_name, slug, start_date, end_date, category, product_line,
                                   start_time, end_time, store)
            months = tr.get("data", [])
            fee_amount = sum(float(x.get("fee_amount") or 0) for x in months)
        else:
            fee_amount = fee_fixed

    def safe_growth(curr, prev):
        if curr is None or prev is None or prev == 0:
            return None
        return (curr - prev) / prev

    result = {
        "current": {
            "prescriptions": r.get("prescriptions"),
            "revenue_eur": r.get("revenue_eur"),
            "sales_volume_g": r.get("sales_volume_g"),
            "net_revenue_eur": r.get("net_revenue_eur"),
            "net_sales_fee_eur": r.get("net_sales_fee_eur"),
            "cancellation_rate": r.get("cancellation_rate"),
            "avg_g_per_prescription": r.get("avg_g_per_prescription"),
            "avg_eur_per_g": r.get("avg_eur_per_g"),
            "avg_products_per_order": r.get("avg_products_per_order"),
            "total_patients": r.get("total_patients"),
            "avg_order_value": r.get("avg_order_value"),
            "repeat_purchase_rate": r.get("repeat_purchase_rate"),
        },
        "previous": {
            "prescriptions": r.get("prev_rx"),
            "revenue_eur": r.get("prev_rev"),
            "sales_volume_g": r.get("prev_vol"),
            "net_revenue_eur": r.get("prev_net"),
            "net_sales_fee_eur": r.get("prev_net_sales_fee"),
            "total_patients": r.get("prev_patients"),
            "avg_eur_per_g": r.get("prev_epg"),
            "avg_order_value": r.get("prev_aov"),
            "avg_g_per_prescription": r.get("prev_gpo"),
            "repeat_purchase_rate": r.get("prev_repeat_rate"),
        },
        "growth": {
            "prescriptions": safe_growth(r.get("prescriptions"), r.get("prev_rx")),
            "revenue": safe_growth(r.get("revenue_eur"), r.get("prev_rev")),
            "volume": safe_growth(r.get("sales_volume_g"), r.get("prev_vol")),
            "net_revenue": safe_growth(r.get("net_revenue_eur"), r.get("prev_net")),
            "net_sales_fee": safe_growth(r.get("net_sales_fee_eur"), r.get("prev_net_sales_fee")),
            "total_patients": safe_growth(r.get("total_patients"), r.get("prev_patients")),
            "avg_eur_per_g": safe_growth(r.get("avg_eur_per_g"), r.get("prev_epg")),
            "avg_order_value": safe_growth(r.get("avg_order_value"), r.get("prev_aov")),
            "avg_g_per_prescription": safe_growth(r.get("avg_g_per_prescription"), r.get("prev_gpo")),
            "repeat_purchase_rate": safe_growth(r.get("repeat_purchase_rate"), r.get("prev_repeat_rate")),
        },
        "fee": {"amount": fee_amount, "standard": fee_std, "super_value": fee_sv,
                "calculated": fee_calc, "fixed": fee_fixed, "fixed_monthly": fee.get("fixed_monthly"),
                "puc_unknown_g": float(r.get("puc_unknown_g") or 0),
                "puc_unmatched": (_puc_state["tiers"].get(slug) or {}).get("unmatched", []) if fee.get("puc_tiers") else [],
                "std_volume_g": r.get("std_fee_volume_g", 0), "sv_volume_g": r.get("sv_fee_volume_g", 0),
                "allowances": alw_detail},
        "comp": _comp_info,
    }
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/summary")
async def api_summary(
    request: Request, hashed_slug: str, start_date: str = "", end_date: str = "",
    category: str = "", compare_start: str = "", compare_end: str = "",
    product_line: str = "", collection: str = "",
):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    res = dict(await _get_summary(mfg_name, slug, start_date, end_date, category, compare_start, compare_end, product_line))
    # Fee / kickback figures are internal (sales dashboard only); a brand
    # dashboard never carries them, not even the brand's own.
    res.pop("fee", None)
    return res


# ============================================================
# API: Monthly Trends (Helper)
# ============================================================
async def _get_trends(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for trends query, used by both brand and recon APIs."""

    ck = cache_key("trends", slug=slug, s=start_date, e=end_date, cat=category, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, category, product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)

    sql = f"""
    SELECT
      FORMAT_DATE('%Y-%m', DATE(o.created_at, 'Europe/Berlin')) AS period,
      COUNT(DISTINCT o.order_id) AS prescriptions,
      SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur) AS revenue_eur,
      SUM(oi.quantity_after_cancellations) AS sales_volume_g,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur,
      SAFE_DIVIDE(SUM(oi.cancelled_quantity), SUM(oi.quantity_before_cancellations)) AS cancellation_rate,
      SUM(oi.refund_amount_including_vat_eur) AS refund_eur,
      SAFE_DIVIDE(SUM(oi.refund_amount_including_vat_eur), NULLIF(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur),0)) AS refund_rate,
      SUM(CASE WHEN {FEE_CAT_FILTER} THEN oi.quantity_after_cancellations ELSE 0 END) AS fee_volume_g,
      SUM(CASE WHEN {FEE_CAT_FILTER} THEN (oi.total_price_after_cancellations_and_discounts_including_vat_eur - COALESCE(oi.vat_amount_after_cancellations_eur,0)) ELSE 0 END) AS fee_net_revenue_eur,
{fee_split_cols(store, fee_info=MANUFACTURER_FEES.get(slug, {}))}{allowance_cols(MANUFACTURER_FEES.get(slug, {}), store)}
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY period ORDER BY period
    """
    params = mfg_p + date_p
    rows = await run_query_async(sql, params)

    fee = MANUFACTURER_FEES.get(slug, {})
    if _allowances(fee):
        # Months are walked in order, each drawing on what the earlier ones
        # (and everything before start_date) left in the free bundles.
        used = list(await allowance_prior_usage(fee, mfg_where, mfg_p, store, start_date))
        for r in rows:
            r["fee_amount"], r["fee_std"], r["fee_sv"], r["allowances"] = apply_allowances(fee, r, used)
    else:
        for r in rows:
            r["fee_amount"], r["fee_std"], r["fee_sv"] = calc_fee_split(fee, r)
    for r in rows:
        r["fee_calc"] = r["fee_amount"]
        until = fee.get("fixed_until")
        if fee.get("fixed_monthly") and (not until or r["period"] <= until[:7]):
            r["fee_fixed"] = float(fee["fixed_monthly"]) * _month_fraction(
                r["period"], start_date, _fixed_end(fee, end_date))
            r["fee_amount"] = r["fee_fixed"]

    result = {"data": rows}
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/trends")
async def api_trends(request: Request, hashed_slug: str, start_date: str = "", end_date: str = "", category: str = "", product_line: str = "", collection: str = ""):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    return await _get_trends(mfg_name, slug, start_date, end_date, category, product_line)


# ============================================================
# API: Products (with region, brand, category, origin filters) (Helper)
# ============================================================
async def _get_products(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    region: str = "", brand: str = "", category: str = "", origin: str = "",
    product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for products query, used by both brand and recon APIs."""

    ck = cache_key("products", slug=slug, s=start_date, e=end_date,
                   region=region, brand=brand, category=category, origin=origin, pl=product_line,
                   st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, product_line=product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)

    extra_where = ""
    extra_params = []

    if region:
        extra_where += " AND o.shipping_address.region = @region"
        extra_params.append(bigquery.ScalarQueryParameter("region", "STRING", region))
    if brand:
        extra_where += " AND oi.product_brand_name = @brand"
        extra_params.append(bigquery.ScalarQueryParameter("brand", "STRING", brand))
    if category:
        cat_frag, cat_p = _cat_filter_sql(category)
        extra_where += f" {cat_frag}"
        extra_params.extend(cat_p)
    if origin:
        extra_where += " AND oi.product_country_or_origin = @origin"
        extra_params.append(bigquery.ScalarQueryParameter("origin", "STRING", origin))

    # Pharmacy stores (variant_detail): break the table down by pack size —
    # the "category" field carries the variant title (e.g. "126 St."), plus
    # the PZN from the Shopify variant SKU when present.
    if store_cfg(store)["features"].get("variant_detail"):
        _src = store_cfg(store)["source_shopify"]
        _cat_expr = ("CASE WHEN oi.product_variant_name IS NULL "
                     "OR TRIM(oi.product_variant_name) IN ('', 'Default Title') "
                     "THEN NULL ELSE TRIM(oi.product_variant_name) END")
        _variant_join = (f"LEFT JOIN (SELECT * FROM `{_src}.product_variants` "
                         "QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1) sv "
                         "ON CAST(sv.id AS STRING) = oi.product_variant_id")
        _pzn_select = "MAX(sv.sku) AS pzn,"
    else:
        _cat_expr = f"({CATEGORY_EXPR})"
        _variant_join = ""
        _pzn_select = ""

    sql = f"""
    WITH {canon_products_cte(store)}
    SELECT
      {CANONICAL_NAME_EXPR} AS product_name,
      MAX(oi.product_brand_name) AS product_brand_name,
      MAX({_mfg_x}) AS product_manufacturer_name,
      {_pzn_select}
      {_cat_expr} AS category,
      oi.product_country_or_origin AS origin,
      COUNT(DISTINCT o.order_id) AS prescriptions,
      SUM(oi.quantity_after_cancellations) AS volume_g,
      SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur) AS revenue_eur,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur,
      SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), NULLIF(SUM(oi.quantity_after_cancellations),0)) AS avg_eur_per_g,
      SAFE_DIVIDE(SUM(oi.quantity_after_cancellations), COUNT(DISTINCT o.order_id)) AS avg_g_per_rx
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    LEFT JOIN canon_products cn ON cn.product_id = oi.product_id
    {_variant_join}
    WHERE {mfg_where} {date_where} {extra_where} {NET_ORDER_FILTER}
    GROUP BY product_name, category, origin
    ORDER BY revenue_eur DESC
    """
    params = mfg_p + date_p + extra_params
    rows = await run_query_async(sql, params)

    # Infer brand name from product name when BQ brand & manufacturer are both empty
    _brand_prefixes = [
        ("A+ Kineo", "Kineo"), ("HiDealz", "Remexian Pharma"),
        ("Greenseal", "Remexian Pharma"), ("Aleph Amber", "AlephSana"),
        ("Nice ", "Cansativa"), ("Gripon420", "Novacana"), ("Kana Craft", "Novacana"),
    ]
    for r in rows:
        if not r.get("product_brand_name"):
            pn = r.get("product_name", "")
            for prefix, brand_name in _brand_prefixes:
                if pn.startswith(prefix):
                    r["product_brand_name"] = brand_name
                    break

    # Novacana brand swap: when brand_name == 'Novacana' but manufacturer is
    # something else (Cansativa, Remexian, etc.), show the manufacturer as the
    # product line. When manufacturer IS 'Novacana', normal logic applies.
    for r in rows:
        if (r.get("product_brand_name") or "").lower() == "novacana":
            mfr = (r.get("product_manufacturer_name") or "").strip()
            if mfr and mfr.lower() != "novacana":
                r["product_brand_name"] = mfr

    result = {"data": rows}
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/products")
async def api_products(
    request: Request, hashed_slug: str, start_date: str = "", end_date: str = "",
    region: str = "", brand: str = "", category: str = "", origin: str = "",
    product_line: str = "", collection: str = "",
):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    return await _get_products(mfg_name, slug, start_date, end_date, region, brand, category, origin, product_line)


# ============================================================
# API: Breakdowns (category, origin, price tier, products/order, brand) (Helper)
# ============================================================
async def _get_breakdowns(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for breakdowns query, used by both brand and recon APIs."""

    # Check cache first
    ck = cache_key("breakdowns", slug=slug, s=start_date, e=end_date, cat=category, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, category, product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)
    base_params = mfg_p + date_p

    cat_sql = f"""
    SELECT ({CATEGORY_EXPR}) AS category,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY net_revenue_eur DESC
    """
    ori_sql = f"""
    SELECT oi.product_country_or_origin AS origin,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY net_revenue_eur DESC
    """
    pt_sql = f"""
    SELECT
      CASE
        WHEN SAFE_DIVIDE(oi.total_price_after_cancellations_before_discounts_including_vat_eur, NULLIF(oi.quantity_after_cancellations,0)) < 6 THEN '< €6/g'
        WHEN SAFE_DIVIDE(oi.total_price_after_cancellations_before_discounts_including_vat_eur, NULLIF(oi.quantity_after_cancellations,0)) < 8 THEN '€6–8/g'
        WHEN SAFE_DIVIDE(oi.total_price_after_cancellations_before_discounts_including_vat_eur, NULLIF(oi.quantity_after_cancellations,0)) < 10 THEN '€8–10/g'
        WHEN SAFE_DIVIDE(oi.total_price_after_cancellations_before_discounts_including_vat_eur, NULLIF(oi.quantity_after_cancellations,0)) < 14 THEN '€10–14/g'
        ELSE '> €14/g'
      END AS price_tier,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY 1
    """
    ppo_sql = f"""
    SELECT items AS products_per_order, COUNT(*) AS order_count
    FROM (
      SELECT o.order_id, LEAST(COUNT(oi.order_item_id), 4) AS items
      FROM `{_DS}.order_items` oi
      JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
      WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
      GROUP BY 1
    ) GROUP BY 1 ORDER BY 1
    """
    brand_sql = f"""
    SELECT COALESCE(oi.product_brand_name, 'Unknown') AS brand,
      COUNT(DISTINCT oi.order_id) AS prescriptions,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY net_revenue_eur DESC
    """
    mfr_sql = f"""
    SELECT COALESCE({_mfg_x}, 'Unknown') AS manufacturer,
      SUM(oi.quantity_after_cancellations) AS volume_units,
      SUM(CASE WHEN ({CATEGORY_EXPR}) = 'flower' THEN oi.quantity_after_cancellations ELSE 0 END) AS flower_units,
      {sv_units_col(store)},
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur) - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY net_revenue_eur DESC
    """
    # Run all 6 queries in parallel instead of sequentially
    cats, oris, pts, ppos, brands, mfrs = await asyncio.gather(
        run_query_async(cat_sql, list(base_params)),
        run_query_async(ori_sql, list(base_params)),
        run_query_async(pt_sql, list(base_params)),
        run_query_async(ppo_sql, list(base_params)),
        run_query_async(brand_sql, list(base_params)),
        run_query_async(mfr_sql, list(base_params)),
    )
    result = {
        "categories": cats,
        "origins": oris,
        "price_tiers": pts,
        "products_per_order": ppos,
        "brands": brands,
        "manufacturers": mfrs,
    }
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/breakdowns")
async def api_breakdowns(request: Request, hashed_slug: str, start_date: str = "", end_date: str = "", category: str = "", product_line: str = "", collection: str = ""):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    return await _get_breakdowns(mfg_name, slug, start_date, end_date, category, product_line)


# ============================================================
# API: Patient Insights (Helper)
# ============================================================
async def _get_patients(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for patients query, used by both brand and recon APIs."""

    ck = cache_key("patients", slug=slug, s=start_date, e=end_date, cat=category, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, category, product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    cat_sql, _ = _cat_filter_sql(category)  # SQL only; params already in date_p
    pl_sql, _ = _product_line_sql(product_line, is_novacana=_nova)  # SQL only; params already in date_p
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)
    base_params = mfg_p + date_p

    fo_cte = f"""
    WITH first_order AS (
      SELECT o.customer_id, MIN(DATE(o.created_at, 'Europe/Berlin')) AS first_date
      FROM `{_DS}.order_items` oi
      JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
      WHERE {mfg_where} {NET_ORDER_FILTER}
      GROUP BY 1
    )"""
    # Per-period breakdown (used by brand dashboard monthly chart)
    nr_sql = f"""
    {fo_cte}
    SELECT
      FORMAT_DATE('%Y-%m', DATE(o.created_at, 'Europe/Berlin')) AS period,
      IF(f.first_date >= @start_date AND f.first_date <= @end_date, 'new', 'returning') AS patient_type,
      COUNT(DISTINCT o.customer_id) AS patient_count,
      COUNT(DISTINCT o.order_id) AS order_count,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur)
       - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)
      ) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    JOIN first_order f ON o.customer_id = f.customer_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1,2 ORDER BY 1,2
    """
    # Overall totals (accurate unique counts, no cross-month double-counting)
    nr_totals_sql = f"""
    {fo_cte}
    SELECT
      IF(f.first_date >= @start_date AND f.first_date <= @end_date, 'new', 'returning') AS patient_type,
      COUNT(DISTINCT o.customer_id) AS patient_count,
      COUNT(DISTINCT o.order_id) AS order_count,
      (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur)
       - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)
      ) AS net_revenue_eur
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    JOIN first_order f ON o.customer_id = f.customer_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY 1
    """
    age_sql = f"""
    SELECT
      CASE
        WHEN o.customer_age_at_time_of_order BETWEEN 18 AND 25 THEN '18–25'
        WHEN o.customer_age_at_time_of_order BETWEEN 26 AND 35 THEN '26–35'
        WHEN o.customer_age_at_time_of_order BETWEEN 36 AND 45 THEN '36–45'
        WHEN o.customer_age_at_time_of_order BETWEEN 46 AND 55 THEN '46–55'
        WHEN o.customer_age_at_time_of_order BETWEEN 56 AND 65 THEN '56–65'
        WHEN o.customer_age_at_time_of_order > 65 THEN '65+'
        ELSE 'Unknown'
      END AS age_segment,
      COUNT(DISTINCT o.customer_id) AS patient_count
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY 1 ORDER BY 1
    """
    reg_sql = f"""
    SELECT TRIM(o.shipping_address.region) AS region,
      COUNT(DISTINCT o.customer_id) AS patient_count
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
      AND o.shipping_address.region IS NOT NULL
      AND TRIM(o.shipping_address.region) != ''
    GROUP BY 1 ORDER BY patient_count DESC LIMIT 15
    """
    # Run all 4 queries in parallel
    nr, nr_totals, ages, regs = await asyncio.gather(
        run_query_async(nr_sql, list(base_params)),
        run_query_async(nr_totals_sql, list(base_params)),
        run_query_async(age_sql, list(base_params)),
        run_query_async(reg_sql, list(base_params)),
    )
    result = {
        "new_returning": nr,
        "new_returning_totals": nr_totals,
        "age_segments": ages,
        "regions": regs,
    }
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/patients")
async def api_patients(request: Request, hashed_slug: str, start_date: str = "", end_date: str = "", category: str = "", product_line: str = "", collection: str = ""):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    return await _get_patients(mfg_name, slug, start_date, end_date, category, product_line)


# ============================================================
# API: Pricing (Avg €/g over time) (Helper)
# ============================================================
async def _get_pricing(mfg_name: str, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Internal helper for pricing query, used by both brand and recon APIs."""

    ck = cache_key("pricing", slug=slug, s=start_date, e=end_date, cat=category, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _nova = _slug_has_novacana(slug)
    date_where, date_p = date_params(start_date, end_date, category, product_line, is_novacana=_nova,
                                     start_time=start_time, end_time=end_time)
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)

    sql = f"""
    SELECT
      FORMAT_DATE('%Y-%m', DATE(o.created_at, 'Europe/Berlin')) AS period,
      SAFE_DIVIDE(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), NULLIF(SUM(oi.quantity_after_cancellations),0)) AS avg_eur_per_g
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where} {date_where} {NET_ORDER_FILTER}
    GROUP BY period ORDER BY period
    """
    params = mfg_p + date_p
    result = {"data": await run_query_async(sql, params)}
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/pricing")
async def api_pricing(request: Request, hashed_slug: str, start_date: str = "", end_date: str = "", category: str = "", product_line: str = "", collection: str = ""):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    category = fold_collection(category, collection)
    return await _get_pricing(mfg_name, slug, start_date, end_date, category, product_line)


# ============================================================
# API: Categories for a manufacturer (Helper)
# ============================================================
async def _get_categories(mfg_name: str, store: str = "nordleaf"):
    """Internal helper for categories query, used by both brand and recon APIs."""
    mfg_where, mfg_p = mfg_clause(mfg_name)
    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    if _cfg["shop_where"]:
        mfg_where = f"({mfg_where}) {_cfg['shop_where']}"
    _mfg_x = manufacturer_expr(store)
    if _mfg_x != "oi.product_manufacturer_name":
        # apply manufacturer fallbacks to brand filters too
        mfg_where = mfg_where.replace("oi.product_manufacturer_name", _mfg_x)
    ck = cache_key("categories", mfg=str(mfg_name), store=store)
    cached = cache_get(ck)
    if cached:
        return cached
    sql = f"""
    SELECT DISTINCT ({CATEGORY_EXPR}) AS category
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {mfg_where}
      AND oi.product_vertical IS NOT NULL
    ORDER BY 1
    """
    rows = await run_query_async(sql, mfg_p)
    result = {"categories": [r["category"] for r in rows]}
    cache_set(ck, result)
    return result


@app.get("/api/brand/{hashed_slug}/categories")
async def api_categories(request: Request, hashed_slug: str):
    slug = resolve_slug(hashed_slug)
    mfg_name = verify_session(request, slug)
    return await _get_categories(mfg_name)


# ============================================================
# MARKET SHARE HELPER (used by reconciliation dashboard)
# ============================================================
async def _get_platform_total_rx(start_date: str = "", end_date: str = "", category: str = "",
    product_line: str = "", start_time: str = "", end_time: str = "", store: str = "nordleaf"):
    """Get total prescriptions across ALL manufacturers on the platform."""
    s = start_date or "2020-01-01"
    e = end_date or datetime.now().strftime("%Y-%m-%d")
    ck = cache_key("platform_total", s=s, e=e, cat=category, pl=product_line, st=start_time, et=end_time, store=store)
    cached = cache_get(ck)
    if cached:
        return cached

    _cfg = store_cfg(store); _DS = _cfg["dataset"]
    cat_frag, cat_p = _cat_filter_sql(category)
    pl_frag, pl_p = _product_line_sql(product_line)
    if start_time and end_time:
        # Time window set: loose DATE guard (partition pruning) + precise Berlin timestamps
        date_clause = (
            "DATE(o.created_at, 'Europe/Berlin') >= DATE_SUB(DATE(@start), INTERVAL 1 DAY) "
            "AND DATE(o.created_at, 'Europe/Berlin') <= DATE_ADD(DATE(@end), INTERVAL 1 DAY) "
            "AND o.created_at >= TIMESTAMP(DATETIME(DATE(@start), @stime), 'Europe/Berlin') "
            "AND o.created_at <= TIMESTAMP(DATETIME(DATE(@end), @etime), 'Europe/Berlin')"
        )
        time_p = [
            bigquery.ScalarQueryParameter("stime", "TIME", start_time + ":00"),
            bigquery.ScalarQueryParameter("etime", "TIME", end_time + ":59"),
        ]
    else:
        date_clause = "DATE(o.created_at, 'Europe/Berlin') >= DATE(@start) AND DATE(o.created_at, 'Europe/Berlin') <= DATE(@end)"
        time_p = []
    sql = f"""
    SELECT COUNT(DISTINCT o.order_id) AS total_rx
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {date_clause} {_cfg["shop_where"]}
      {NET_ORDER_FILTER} {cat_frag} {pl_frag}
    """
    params = [
        bigquery.ScalarQueryParameter("start", "DATE", s),
        bigquery.ScalarQueryParameter("end", "DATE", e),
    ] + time_p + cat_p + pl_p

    rows = await run_query_async(sql, params)
    result = rows[0].get("total_rx", 0) if rows else 0
    cache_set(ck, result)
    return result


# ============================================================
# RECONCILIATION DASHBOARD (HTV Admin only)
# ============================================================
HTV_RECON_PASSWORD = os.getenv("HTV_RECON_PASSWORD", "Rv3#nL8kT5wQ")

# Brands that only have external dashboards (not shown in recon brand dropdown)
DASHBOARD_ONLY_BRANDS = {"dunbar"}


def _render_sales_page(request: Request, store: str):
    """Render the HTV Sales Dashboard for a store (or the login page)."""
    if not request.session.get("recon_auth"):
        return templates.TemplateResponse("recon_login.html", {"request": request, "error": ""})
    cfg = store_cfg(store)
    return templates.TemplateResponse("reconciliation.html", {
        "request": request,
        "brands": {slug: {"name": get_display_name(slug), "hash": f"{BRAND_HASHES[slug]}-{slug}"}
                   for slug in MANUFACTURER_BQ_NAMES if slug not in DASHBOARD_ONLY_BRANDS},
        "fees": MANUFACTURER_FEES,
        "sv_fee": {"rate": SUPER_VALUE_FEE_RATE, "overrides": SUPER_VALUE_FEE_OVERRIDES,
                   "portal": {k: _portal_terms[k] for k in ("ok", "count", "fetched_at", "error")}},
        "quarterly_targets": quarterly_targets_filled(),
        "store": store,
        "store_label": cfg["label"],
        "features": cfg["features"],
        "store_links": [
            {"key": "nordleaf", "label": "NORDLEAF", "url": "/sales", "active": store == "nordleaf"},
            {"key": "prio-one", "label": "PRIO ONE", "url": "/sales/prio-one", "active": store == "prio-one"},
        ],
    })


@app.get("/sales", response_class=HTMLResponse)
async def sales_page(request: Request):
    """HTV Sales Dashboard — Nordleaf store."""
    return _render_sales_page(request, "nordleaf")


@app.get("/sales/prio-one", response_class=HTMLResponse)
async def sales_page_prio_one(request: Request):
    """HTV Sales Dashboard — Prio One store."""
    return _render_sales_page(request, "prio-one")


@app.get("/reconciliation")
async def recon_page_redirect(request: Request):
    """Old link — the dashboard now lives at /sales."""
    return RedirectResponse(url="/sales", status_code=307)


@app.post("/sales/login")
@app.post("/reconciliation/login")
async def recon_login(request: Request, password: str = Form(...)):
    """Handle sales dashboard login (old /reconciliation/login kept as alias)."""
    if not hmac.compare_digest(password, HTV_RECON_PASSWORD):
        return templates.TemplateResponse("recon_login.html", {"request": request, "error": "Invalid password."}, status_code=401)
    request.session["recon_auth"] = True
    return RedirectResponse(url="/sales", status_code=303)


@app.get("/sales/logout")
@app.get("/reconciliation/logout")
async def recon_logout(request: Request):
    """Clear session and redirect to login."""
    request.session.pop("recon_auth", None)
    return RedirectResponse(url="/sales", status_code=303)


# ============================================================
# SALES DASHBOARD — store metadata endpoints
# ============================================================
@app.get("/api/recon/outlook")
async def api_recon_outlook(request: Request, store: str = "nordleaf"):
    """Quarter outlook per brand (sales dashboard only)."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    store = store if store in STORES else "nordleaf"
    if not (store_cfg(store)["features"].get("fees") and store_cfg(store)["features"].get("targets")):
        return {"rows": []}
    return await _get_outlook(store)


@app.get("/api/recon/meta/portal-terms")
async def api_recon_portal_terms(request: Request, refresh: int = 0):
    """Product kickback rules currently overlaid from the procurement portal
    (sales dashboard only). ?refresh=1 re-fetches them now."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if refresh:
        await asyncio.to_thread(refresh_portal_terms)
        await asyncio.to_thread(fetch_puc_history)
        await refresh_puc_tiers()
    puc = {k: _puc_state[k] for k in ("ok", "error", "fetched_at", "count")}
    puc["tiers"] = {slug: {"from": MANUFACTURER_FEES[slug]["puc_tiers"]["from"],
                           "built_at": st.get("built_at"), "unmatched": st.get("unmatched"),
                           "preview": st.get("preview")}
                    for slug, st in _puc_state["tiers"].items()}
    return {**_portal_terms, "portal_url": PORTAL_URL, "key_set": bool(PORTAL_API_KEY), "puc": puc}


@app.get("/api/recon/meta/manufacturers")
async def api_recon_manufacturers(request: Request, store: str = "nordleaf"):
    """Distinct manufacturer names present in a store's data (for stores
    without a configured brand list, e.g. Prio One)."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    store = store if store in STORES else "nordleaf"
    cfg = store_cfg(store)
    ck = cache_key("mfr_list", store=store)
    cached = cache_get(ck)
    if cached:
        return cached
    _DS = cfg["dataset"]
    shop = cfg["shop_where"].replace("o.shop_id", "oi.shop_id") if cfg["shop_where"] else ""
    _mx = manufacturer_expr(store)
    sql = f"""
    SELECT DISTINCT {_mx} AS name
    FROM `{_DS}.order_items` oi
    WHERE {_mx} IS NOT NULL
      AND TRIM({_mx}) != ''
      {shop}
    ORDER BY 1
    """
    rows = await run_query_async(sql, [])
    result = {"manufacturers": [r["name"] for r in rows]}
    cache_set(ck, result)
    return result


@app.get("/api/recon/meta/journeys")
async def api_recon_journeys(request: Request, store: str = "prio-one"):
    """Journey list for the Journeys menu: the store's Shopify collections
    (latest snapshot per id) that have product members, minus channel-type
    collections. Live from the source data — new collections appear
    automatically after the next sync."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    store = store if store in STORES else "prio-one"
    cfg = store_cfg(store)
    ck = cache_key("journeys", store=store)
    cached = cache_get(ck)
    if cached:
        return cached
    src = cfg["source_shopify"]
    sql = f"""
    SELECT CAST(id AS STRING) AS id, title
    FROM `{src}.collections`
    QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1
    """
    rows = await run_query_async(sql, [])
    member_sql = f"SELECT DISTINCT CAST(collection_id AS STRING) AS cid FROM `{src}.collects`"
    member_ids = {r["cid"] for r in await run_query_async(member_sql, [])}
    smart_specs = _smart_collection_specs(store)
    journeys = []
    for r in rows:
        if r["title"] in JOURNEY_EXCLUDE_TITLES:
            continue
        if r["id"] in member_ids:
            journeys.append({"id": r["id"], "title": r["title"]})
        elif r["id"] in smart_specs and _smart_membership_sql(store, smart_specs[r["id"]]):
            # smart collection whose rules we can evaluate live
            journeys.append({"id": r["id"], "title": r["title"]})
    journeys.sort(key=lambda j: j["title"].lower())
    result = {"journeys": journeys}
    # Diagnostic view: every collection with its type/membership flags
    if request.query_params.get("all"):
        allc = [
            {"id": r["id"], "title": r["title"],
             "has_members": r["id"] in member_ids,
             "smart": r["id"] in smart_specs,
             "rules_supported": bool(_smart_membership_sql(store, smart_specs.get(r["id"]))) if r["id"] in smart_specs else None,
             "rules": (smart_specs.get(r["id"]) or {}).get("rules") if r["id"] in smart_specs else None}
            for r in rows
        ]
        allc.sort(key=lambda c: c["title"].lower())
        return {"journeys": journeys, "all_collections": allc}
    cache_set(ck, result)
    return result


# ============================================================
# RECONCILIATION — COMBINED API (single call for the recon frontend)
# ============================================================
@app.get("/api/recon/{slug}")
async def api_recon_combined(
    request: Request, slug: str,
    start: str = "", end: str = "", cstart: str = "", cend: str = "",
    category: str = "", product_line: str = "", collection: str = "",
    stime: str = "", etime: str = "", nocache: str = "",
    store: str = "nordleaf", journeys: str = "",
):
    """Combined reconciliation endpoint — returns all data in one response.

    ``slug`` may be:
      - ``"all"``          → no manufacturer filter
      - single slug        → one brand
      - comma-separated    → multiple brands (multi-select)
    ``category`` may also be comma-separated for multi-category.
    ``product_line`` filters by product_brand_name (affects all KPIs/charts).
    ``collection`` — optional collection filter; ``super-value`` restricts all
    figures to the "Blüten für unter 4 €" Shopify collection (shown as
    "Super Value" in the menu); ``excl-super-value`` shows everything BUT
    that collection.
    ``stime``/``etime`` — optional "HH:MM" time-of-day window (Europe/Berlin)
    applied to the date range, Shopify-style. The default 00:00/23:59 pair
    is treated as "whole days" (legacy behaviour).
    """
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")

    store = store if store in STORES else "nordleaf"
    _DS = store_cfg(store)["dataset"]

    # Manual refresh from the recon header: drop the query cache so all
    # helpers re-query BigQuery fresh.
    if nocache:
        _cache.clear()

    # Fold the collection filter into the category pipeline so every
    # KPI, chart and table picks it up without further plumbing.
    category = fold_collection(category, collection)

    # Journeys filter (Prio One): fold into the category pipeline as a token,
    # same mechanism as the collection filter.
    if journeys and store_cfg(store)["features"]["journeys"]:
        _jids = [j for j in re.split(r"[,|]", journeys) if j.strip().isdigit()]
        if _jids:
            _jtok = f"{JOURNEYS_TOKEN}:{'|'.join(_jids)}"
            category = f"{category},{_jtok}" if category else _jtok

    # Sanitize the optional time window; whole-day defaults mean "no time filter"
    _t_re = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
    if not (_t_re.match(stime or "") and _t_re.match(etime or "")):
        stime, etime = "", ""
    elif (stime, etime) == ("00:00", "23:59"):
        stime, etime = "", ""

    # ── resolve brand slug(s) → mfg_name for query building ──
    if not store_cfg(store)["features"]["config_brands"]:
        # Stores without a configured brand list (Prio One): the slug carries
        # literal manufacturer names from the data (comma-separated).
        if slug == "all":
            mfg_name = None
            selected_slugs = []
        else:
            names = [s.strip() for s in slug.split(",") if s.strip()]
            mfg_name = names if len(names) > 1 else names[0]
            selected_slugs = names
    elif slug == "all":
        mfg_name = None  # No manufacturer filter — consolidated view
        selected_slugs = []
    elif "," in slug:
        # Multi-brand selection
        selected_slugs = [s.strip() for s in slug.split(",") if s.strip()]
        invalid = [s for s in selected_slugs if s not in MANUFACTURER_BQ_NAMES]
        if invalid:
            raise HTTPException(status_code=404, detail=f"Brand(s) not found: {', '.join(invalid)}")
        mfg_name = "__multi__"  # sentinel; we'll use resolve_multi_brand_mfg below
    elif slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    else:
        mfg_name = MANUFACTURER_BQ_NAMES[slug]
        selected_slugs = [slug]

    # For multi-brand selection, wrap slugs in a dict that mfg_clause understands
    if mfg_name == "__multi__":
        mfg_name = {"__multi_slugs__": selected_slugs}

    # Calculate comparison period dates for patient comparison
    s = start or "2020-01-01"
    e = end or datetime.now().strftime("%Y-%m-%d")
    if cstart and cend:
        comp_s, comp_e = cstart, cend
    else:
        s_dt = datetime.strptime(s, "%Y-%m-%d")
        e_dt = datetime.strptime(e, "%Y-%m-%d")
        span = (e_dt - s_dt).days
        comp_e_dt = s_dt - timedelta(days=1)
        comp_s_dt = comp_e_dt - timedelta(days=span)
        comp_s, comp_e = comp_s_dt.strftime("%Y-%m-%d"), comp_e_dt.strftime("%Y-%m-%d")

    # Match the KPI comparison: cap the patients comparison window to the same
    # elapsed span as the current period, so New/Returning deltas are
    # like-for-like too (see _comp_window).
    p_stime, p_etime = stime, etime
    try:
        _pcts, _pcte, _ptrunc = _comp_window(s, e, comp_s, comp_e, stime, etime, store)
        if _ptrunc:
            # _comp_window may trim either end (see its docstring), so mirror
            # whichever bound actually moved.
            comp_s = _pcts.strftime("%Y-%m-%d")
            comp_e = _pcte.strftime("%Y-%m-%d")
            p_stime = _pcts.strftime("%H:%M")
            p_etime = _pcte.strftime("%H:%M")
    except Exception as exc:
        logger.warning("patients comparison window calc failed: %s", exc)

    # Run all queries in parallel (including platform total for market share)
    pl = product_line
    summary, trends, products, breakdowns, patients, patients_prev, pricing, platform_rx = await asyncio.gather(
        _get_summary(mfg_name, slug, start, end, category, cstart, cend, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_trends(mfg_name, slug, start, end, category, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_products(mfg_name, slug, start, end, category=category, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_breakdowns(mfg_name, slug, start, end, category, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_patients(mfg_name, slug, start, end, category, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_patients(mfg_name, slug, comp_s, comp_e, category, product_line=pl, start_time=p_stime, end_time=p_etime, store=store),
        _get_pricing(mfg_name, slug, start, end, category, product_line=pl, start_time=stime, end_time=etime, store=store),
        _get_platform_total_rx(start, end, category, product_line=pl, start_time=stime, end_time=etime, store=store),
    )

    comp_info = summary.get("comp", {"truncated": False})

    # Map summary → kpi / kpi_compare
    cur = summary.get("current", {})
    grw = summary.get("growth", {})
    fee_info = MANUFACTURER_FEES.get(slug, {})
    fee_amt = summary.get("fee", {}).get("amount", 0)

    # Market share: brand Rx / platform Rx
    brand_rx = cur.get("prescriptions") or 0
    market_share = (brand_rx / platform_rx * 100) if platform_rx else None

    kpi = [{
        "num_rx": cur.get("prescriptions"),
        "revenue": cur.get("revenue_eur"),
        "volume": cur.get("sales_volume_g"),
        "net_revenue": cur.get("net_revenue_eur"),
        "net_sales_fee": cur.get("net_sales_fee_eur"),
        "total_fee": fee_amt,
        "fee_calc": summary.get("fee", {}).get("calculated", fee_amt),
        "fee_fixed": summary.get("fee", {}).get("fixed"),
        "ppo": cur.get("avg_products_per_order"),
        "epg": cur.get("avg_eur_per_g"),
        "aov": cur.get("avg_order_value"),
        "aov_volume": cur.get("avg_g_per_prescription"),
        "num_patients": cur.get("total_patients"),
        "repeat_rate": cur.get("repeat_purchase_rate"),
        "market_share": market_share,
    }]

    # Build compare KPI from raw previous-period values returned by _get_summary
    prev_data = summary.get("previous", {})
    kpi_compare = [{
        "num_rx": prev_data.get("prescriptions"),
        "revenue": prev_data.get("revenue_eur"),
        "volume": prev_data.get("sales_volume_g"),
        "net_revenue": prev_data.get("net_revenue_eur"),
        "net_sales_fee": prev_data.get("net_sales_fee_eur"),
        "num_patients": prev_data.get("total_patients"),
        "epg": prev_data.get("avg_eur_per_g"),
        "aov": prev_data.get("avg_order_value"),
        "aov_volume": prev_data.get("avg_g_per_prescription"),
        "repeat_rate": prev_data.get("repeat_purchase_rate"),
    }]

    # Map trends → trend + growth + fee_detail
    trend_data = trends.get("data", [])
    trend_out = [{"period": r["period"], "revenue": r.get("revenue_eur", 0), "volume": r.get("sales_volume_g", 0)} for r in trend_data]

    # MoM growth
    growth_out = []
    for i, r in enumerate(trend_data):
        prev_r = trend_data[i - 1].get("revenue_eur", 0) if i > 0 else 0
        gpct = ((r.get("revenue_eur", 0) - prev_r) / prev_r * 100) if prev_r else 0
        growth_out.append({"period": r["period"], "growth_pct": round(gpct, 1)})

    # Fee detail per month (fee applies only to flowers & extracts)
    fee_detail = []
    for r in trend_data:
        fee_detail.append({
            "period": r["period"],
            "units": r.get("fee_volume_g", 0),
            "revenue": r.get("fee_net_revenue_eur", 0),
            "rate": fee_info.get("rate", 0),
            "fee": r.get("fee_amount", 0),
            # standard (brand deal) vs Super Value split
            "std_units": r.get("std_fee_volume_g", 0),
            "std_revenue": r.get("std_fee_net_revenue_eur", 0),
            "std_fee": r.get("fee_std", 0),
            "sv_units": r.get("sv_fee_volume_g", 0),
            "sv_revenue": r.get("sv_fee_net_revenue_eur", 0),
            "sv_fee": r.get("fee_sv", 0),
            "fee_calc": r.get("fee_calc", r.get("fee_amount", 0)),
            "fee_fixed": r.get("fee_fixed"),
            "puc_unknown_g": float(r.get("puc_unknown_g") or 0),
            "allowances": r.get("allowances", []),
        })

    # Map breakdowns
    cat_out = [{"category": r["category"], "revenue": r.get("net_revenue_eur", 0)} for r in breakdowns.get("categories", [])]
    ori_out = [{"origin": r["origin"], "revenue": r.get("net_revenue_eur", 0)} for r in breakdowns.get("origins", [])]
    pt_out = [{"tier": r["price_tier"], "volume": r.get("net_revenue_eur", 0)} for r in breakdowns.get("price_tiers", [])]
    ppo_out = [{"num_products": r["products_per_order"], "count": r.get("order_count", 0)} for r in breakdowns.get("products_per_order", [])]
    brand_out = [{"brand": r["brand"], "prescriptions": r.get("prescriptions", 0), "net_revenue_eur": r.get("net_revenue_eur", 0)} for r in breakdowns.get("brands", [])]
    # Build reverse lookup: BQ manufacturer name → slug (for target matching)
    # Also track which manufacturers are absorbed by multi_source composites
    bq_to_slug = {}
    multi_source_slugs = {}  # slug → config for multi_source brands
    for s, bqn in MANUFACTURER_BQ_NAMES.items():
        if isinstance(bqn, str):
            bq_to_slug[bqn] = s
        elif isinstance(bqn, list):
            for n in bqn:
                bq_to_slug[n] = s
        elif isinstance(bqn, dict) and bqn.get("multi_source"):
            multi_source_slugs[s] = bqn
            for m in bqn.get("manufacturers", []):
                bq_to_slug[m] = s  # redirect these manufacturers to the composite slug

    # Merge manufacturer rows that map to the same slug (e.g. "Four 20 Pharma" + "Four 20 pharma")
    _mfr_merged = {}
    for r in breakdowns.get("manufacturers", []):
        slug = bq_to_slug.get(r["manufacturer"], "")
        key = slug or r["manufacturer"]  # group by slug if mapped, else by raw name
        if key in _mfr_merged:
            _mfr_merged[key]["volume_units"] += r.get("volume_units", 0) or 0
            _mfr_merged[key]["flower_units"] += r.get("flower_units", 0) or 0
            _mfr_merged[key]["sv_units"] += r.get("sv_units", 0) or 0
            _mfr_merged[key]["net_revenue_eur"] += r.get("net_revenue_eur", 0) or 0
        else:
            # Use the brand config display name if available, else the first BQ name seen
            display_name = BRAND_CONFIG.get(slug, {}).get("name", r["manufacturer"]) if slug else r["manufacturer"]
            _mfr_merged[key] = {
                "manufacturer": display_name,
                "slug": slug,
                "volume_units": r.get("volume_units", 0) or 0,
                "flower_units": r.get("flower_units", 0) or 0,
                "sv_units": r.get("sv_units", 0) or 0,
                "net_revenue_eur": r.get("net_revenue_eur", 0) or 0,
            }

    # For multi_source composites, run a supplementary query to capture
    # volume/revenue from category rules and product_rules that aren't
    # already counted via manufacturer redirect. Group by source manufacturer
    # so we can subtract from the correct rows (avoid double-counting).
    if multi_source_slugs and store == "nordleaf":
        _dw, _dp = date_params(start, end, category)
        for ms_slug, ms_cfg in multi_source_slugs.items():
            if ms_slug not in _mfr_merged:
                # Create the row if it doesn't exist yet (no manufacturer redirects hit)
                display_name = BRAND_CONFIG.get(ms_slug, {}).get("name", ms_slug)
                _mfr_merged[ms_slug] = {
                    "manufacturer": display_name, "slug": ms_slug,
                    "volume_units": 0, "flower_units": 0, "sv_units": 0, "net_revenue_eur": 0,
                }
            absorbed_mfrs = ms_cfg.get("manufacturers", [])
            # Build OR conditions for the extra (non-manufacturer-redirect) rules
            extra_or = []
            extra_params = []
            # Category rule (e.g. all vapes except certain manufacturers)
            cat = ms_cfg.get("include_category")
            excl = ms_cfg.get("exclude_vape_manufacturers", [])
            if cat:
                all_excl = excl + absorbed_mfrs  # exclude already-counted manufacturers
                extra_or.append(
                    f"(({CATEGORY_EXPR}) = @cat_filter"
                    f" AND COALESCE(oi.product_manufacturer_name, 'Unknown') NOT IN UNNEST(@cat_excl))"
                )
                extra_params.append(bigquery.ScalarQueryParameter("cat_filter", "STRING", cat))
                extra_params.append(bigquery.ArrayQueryParameter("cat_excl", "STRING", all_excl))
            # Product date rules (only for products NOT from absorbed manufacturers)
            for i, pr in enumerate(ms_cfg.get("product_rules", [])):
                pn = f"@spr_{i}_name"
                extra_params.append(bigquery.ScalarQueryParameter(f"spr_{i}_name", "STRING", pr["product_like"]))
                if pr.get("from_date"):
                    extra_or.append(f"(oi.product_name LIKE {pn} AND DATE(o.created_at, 'Europe/Berlin') >= @spr_{i}_from)")
                    extra_params.append(bigquery.ScalarQueryParameter(f"spr_{i}_from", "DATE", pr["from_date"]))
                else:
                    extra_or.append(f"oi.product_name LIKE {pn}")
            if extra_or:
                sup_sql = f"""
                SELECT COALESCE(oi.product_manufacturer_name, 'Unknown') AS source_mfr,
                  SUM(oi.quantity_after_cancellations) AS volume_units,
                  SUM(CASE WHEN ({CATEGORY_EXPR}) = 'flower' THEN oi.quantity_after_cancellations ELSE 0 END) AS flower_units,
                  {sv_units_col(store)},
                  (SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur)
                   - COALESCE(SUM(oi.vat_amount_after_cancellations_eur),0)
                  ) AS net_revenue_eur
                FROM `{_DS}.order_items` oi
                JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
                WHERE ({" OR ".join(extra_or)})
                  AND COALESCE(oi.product_manufacturer_name, 'Unknown') NOT IN UNNEST(@absorbed)
                  {_dw} {NET_ORDER_FILTER}
                GROUP BY 1
                """
                sup_params = extra_params + [
                    bigquery.ArrayQueryParameter("absorbed", "STRING", absorbed_mfrs),
                ] + _dp
                for sr in await run_query_async(sup_sql, sup_params):
                    vol = sr.get("volume_units", 0) or 0
                    flw = sr.get("flower_units", 0) or 0
                    svu = sr.get("sv_units", 0) or 0
                    rev = sr.get("net_revenue_eur", 0) or 0
                    # Add to composite row
                    _mfr_merged[ms_slug]["volume_units"] += vol
                    _mfr_merged[ms_slug]["flower_units"] += flw
                    _mfr_merged[ms_slug]["sv_units"] += svu
                    _mfr_merged[ms_slug]["net_revenue_eur"] += rev
                    # Subtract from source manufacturer row to avoid double-counting
                    src = sr["source_mfr"]
                    src_key = bq_to_slug.get(src, "") or src
                    if src_key in _mfr_merged and src_key != ms_slug:
                        _mfr_merged[src_key]["volume_units"] -= vol
                        _mfr_merged[src_key]["flower_units"] -= flw
                        _mfr_merged[src_key]["sv_units"] -= svu
                        _mfr_merged[src_key]["net_revenue_eur"] -= rev

    mfr_out = list(_mfr_merged.values())

    # Map products
    prod_data = products.get("data", [])
    prod_out = [{
        "name": r.get("product_name"),
        "brand": r.get("product_brand_name"),
        "category": r.get("category"),
        "pzn": r.get("pzn"),
        "origin": r.get("origin"),
        "num_rx": r.get("prescriptions"),
        "volume": r.get("volume_g"),
        "revenue": r.get("revenue_eur"),
        "net_revenue": r.get("net_revenue_eur"),
        "epg": r.get("avg_eur_per_g"),
        "gpx": r.get("avg_g_per_rx"),
    } for r in prod_data]

    # Map patients (current period) — use totals for accurate unique counts
    nr = patients.get("new_returning_totals", [])
    new_total = sum(r["patient_count"] for r in nr if r.get("patient_type") == "new")
    ret_total = sum(r["patient_count"] for r in nr if r.get("patient_type") == "returning")
    new_rev = sum(float(r.get("net_revenue_eur") or 0) for r in nr if r.get("patient_type") == "new")
    ret_rev = sum(float(r.get("net_revenue_eur") or 0) for r in nr if r.get("patient_type") == "returning")
    new_orders = sum(r.get("order_count", 0) for r in nr if r.get("patient_type") == "new")
    ret_orders = sum(r.get("order_count", 0) for r in nr if r.get("patient_type") == "returning")

    # Map patients (previous period for comparison) — use totals
    nr_prev = patients_prev.get("new_returning_totals", [])
    prev_new = sum(r["patient_count"] for r in nr_prev if r.get("patient_type") == "new")
    prev_ret = sum(r["patient_count"] for r in nr_prev if r.get("patient_type") == "returning")
    prev_new_rev = sum(float(r.get("net_revenue_eur") or 0) for r in nr_prev if r.get("patient_type") == "new")
    prev_ret_rev = sum(float(r.get("net_revenue_eur") or 0) for r in nr_prev if r.get("patient_type") == "returning")
    prev_new_orders = sum(r.get("order_count", 0) for r in nr_prev if r.get("patient_type") == "new")
    prev_ret_orders = sum(r.get("order_count", 0) for r in nr_prev if r.get("patient_type") == "returning")

    pat_nr = [
        {"status": "New", "count": new_total, "revenue": new_rev, "orders": new_orders,
         "prev_count": prev_new, "prev_revenue": prev_new_rev, "prev_orders": prev_new_orders},
        {"status": "Returning", "count": ret_total, "revenue": ret_rev, "orders": ret_orders,
         "prev_count": prev_ret, "prev_revenue": prev_ret_rev, "prev_orders": prev_ret_orders},
    ]
    pat_age = [{"age_segment": r["age_segment"], "count": r.get("patient_count", 0)} for r in patients.get("age_segments", [])]
    pat_reg = [{"region": r["region"], "count": r.get("patient_count", 0)} for r in patients.get("regions", [])]

    return {
        "kpi": kpi,
        "kpi_compare": kpi_compare,
        "trend": trend_out,
        "growth": growth_out,
        "fee_detail": fee_detail,
        "fee_allowances": summary.get("fee", {}).get("allowances", []),
        "fee_puc_unknown_g": summary.get("fee", {}).get("puc_unknown_g", 0),
        "fee_puc_unmatched": summary.get("fee", {}).get("puc_unmatched", []),
        "category": cat_out,
        "origin": ori_out,
        "price_tier": pt_out,
        "ppo_dist": ppo_out,
        "brands": brand_out,
        "manufacturers": mfr_out,
        "products": prod_out,
        "patient_new_returning": pat_nr,
        "patient_age": pat_age,
        "patient_region": pat_reg,
        "comp_info": comp_info,
    }


# ============================================================
# RECONCILIATION API ROUTES (requires recon_auth session)
# ============================================================
@app.get("/api/recon/{slug}/summary")
async def api_recon_summary(
    request: Request, slug: str, start_date: str = "", end_date: str = "",
    category: str = "", compare_start: str = "", compare_end: str = "",
):
    """Reconciliation API — summary for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_summary(mfg_name, slug, start_date, end_date, category, compare_start, compare_end)


@app.get("/api/recon/{slug}/trends")
async def api_recon_trends(request: Request, slug: str, start_date: str = "", end_date: str = "", category: str = ""):
    """Reconciliation API — trends for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_trends(mfg_name, slug, start_date, end_date, category)


@app.get("/api/recon/{slug}/products")
async def api_recon_products(
    request: Request, slug: str, start_date: str = "", end_date: str = "",
    region: str = "", brand: str = "", category: str = "", origin: str = "",
):
    """Reconciliation API — products for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_products(mfg_name, slug, start_date, end_date, region, brand, category, origin)


@app.get("/api/recon/{slug}/breakdowns")
async def api_recon_breakdowns(request: Request, slug: str, start_date: str = "", end_date: str = "", category: str = ""):
    """Reconciliation API — breakdowns for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_breakdowns(mfg_name, slug, start_date, end_date, category)


@app.get("/api/recon/{slug}/patients")
async def api_recon_patients(request: Request, slug: str, start_date: str = "", end_date: str = "", category: str = ""):
    """Reconciliation API — patients for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_patients(mfg_name, slug, start_date, end_date, category)


@app.get("/api/recon/{slug}/pricing")
async def api_recon_pricing(request: Request, slug: str, start_date: str = "", end_date: str = "", category: str = ""):
    """Reconciliation API — pricing for any brand (requires recon auth)."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_pricing(mfg_name, slug, start_date, end_date, category)



@app.get("/api/recon/{slug}/categories")
async def api_recon_categories(request: Request, slug: str):
    """Reconciliation API — categories for any brand (requires recon auth)."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    if slug == "all":
        mfg_name = None
    elif slug not in MANUFACTURER_BQ_NAMES:
        raise HTTPException(status_code=404, detail="Brand not found")
    else:
        mfg_name = MANUFACTURER_BQ_NAMES[slug]
    return await _get_categories(mfg_name)


# ============================================================
# Health check
# ============================================================
@app.get("/health")
async def health():
    return {"status": "ok", "timestamp": datetime.now().isoformat(), "version": "v3-schema-debug"}


@app.get("/api/debug/schema")
async def debug_schema(request: Request, search: str = "", dataset: str = ""):
    """TEMP: Explore dataset schema. Lists tables + columns matching `search`.
    Optional `dataset` may name any dataset from the STORES config. Requires recon auth."""
    if not request.session.get("recon_auth"):
        raise HTTPException(status_code=403, detail="Not authenticated")
    allowed = {PROJECT_DATASET}
    for _c in STORES.values():
        allowed.add(_c["dataset"])
        allowed.add(_c["source_shopify"])
    target = dataset if dataset in allowed else PROJECT_DATASET
    project, dataset = target.split(".", 1)
    cols_sql = f"""
    SELECT table_name, column_name, data_type
    FROM `{project}.{dataset}.INFORMATION_SCHEMA.COLUMNS`
    {"WHERE LOWER(column_name) LIKE LOWER(@search)" if search else ""}
    ORDER BY table_name, ordinal_position
    """
    params = [bigquery.ScalarQueryParameter("search", "STRING", f"%{search}%")] if search else []
    cols = await run_query_async(cols_sql, params)
    return {"dataset": target, "columns": cols}


@app.get("/api/debug/feecheck")
async def debug_feecheck(request: Request):
    """TEMP diagnostic: is the Nordleaf prescription fee inside the item price
    columns, or only in the separate prescription_fees struct?"""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    sql = f"""
    SELECT
      COUNT(DISTINCT o.order_id) AS orders,
      ROUND(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur), 2) AS item_gross_eur,
      ROUND(SUM(oi.prescription_fees.allocated_value_after_cancellations_before_discounts_eur), 2) AS rx_fee_allocated_eur,
      ROUND(SAFE_DIVIDE(SUM(oi.prescription_fees.allocated_value_after_cancellations_before_discounts_eur),
                        COUNT(DISTINCT o.order_id)), 2) AS fee_per_order_eur,
      COUNT(DISTINCT CASE WHEN oi.prescription_fees.allocated_value_after_cancellations_before_discounts_eur > 0
                          THEN o.order_id END) AS orders_with_fee,
      -- if item totals were qty × unit price exactly, the fee is NOT folded into them
      COUNTIF(ABS(oi.total_price_before_cancellations_and_discounts_including_vat_eur
                  - oi.quantity_before_cancellations * oi.unit_price_before_discounts_including_vat_eur) > 0.01) AS price_mismatch_items,
      COUNT(*) AS total_items
    FROM `{PROJECT_DATASET}.order_items` oi
    JOIN `{PROJECT_DATASET}.orders` o ON oi.order_id = o.order_id
    WHERE DATE(o.created_at) BETWEEN '2026-08-01' AND '2026-08-27'
    """
    rows = await run_query_async(sql, [])
    return {"window": "2026-08-01..2026-08-27", "result": rows[0] if rows else {}}


@app.get("/api/debug/collectcheck")
async def debug_collectcheck(request: Request, store: str = "prio-one"):
    """TEMP diagnostic: per-collection, compare Shopify's own products_count
    (current truth) against the membership rows in `collects`. A positive
    diff means removals were never synced (collects is append-only)."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    src_ds = store_cfg(store if store in STORES else "prio-one")["source_shopify"]
    sql = f"""
    WITH c AS (
      SELECT CAST(id AS STRING) AS id, title, products_count
      FROM `{src_ds}.collections`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1
    ),
    m AS (
      SELECT CAST(collection_id AS STRING) AS id, COUNT(DISTINCT product_id) AS bq_members
      FROM `{src_ds}.collects`
      GROUP BY 1
    )
    SELECT c.title, c.products_count AS shopify_count,
           COALESCE(m.bq_members, 0) AS bq_members,
           COALESCE(m.bq_members, 0) - COALESCE(c.products_count, 0) AS diff
    FROM c LEFT JOIN m USING (id)
    WHERE COALESCE(m.bq_members, 0) > 0
    ORDER BY diff DESC
    """
    rows = await run_query_async(sql, [])
    bad = [r for r in rows if (r.get("diff") or 0) != 0]
    return {"store": store, "collections_with_members": len(rows),
            "mismatched": len(bad), "rows": rows}


@app.get("/api/debug/revmap")
async def debug_revmap(request: Request, store: str = "nordleaf",
                       start: str = "2026-09-01", end: str = "2026-09-04",
                       tz: str = "berlin", voided: str = ""):
    """TEMP diagnostic: sum every revenue/discount/refund column so the
    dashboard can be reconciled against Shopify's sales breakdown
    (Gross sales / Discounts / Sales reversals / Net sales / Taxes / Total sales).
    voided=1 drops NET_ORDER_FILTER so cancelled/voided orders are included
    (Shopify counts those in Gross sales and removes them as reversals)."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    _cfg = store_cfg(store if store in STORES else "nordleaf")
    _DS = _cfg["dataset"]
    dexpr = "DATE(o.created_at, 'Europe/Berlin')" if tz == "berlin" else "DATE(o.created_at)"
    nof = "" if voided else LEGACY_NET_ORDER_FILTER
    # ex-VAT per row using the row's own vat_rate (mixed 19%/7% baskets)
    def ex(col):
        return f"SUM(SAFE_DIVIDE(oi.{col}, 1 + COALESCE(oi.vat_rate, 0)))"
    sql = f"""
    SELECT
      COUNT(DISTINCT o.order_id) AS orders,
      COUNT(*) AS items,
      -- incl VAT
      ROUND(SUM(oi.total_price_before_cancellations_and_discounts_including_vat_eur),2) AS A_pre_cancel_pre_disc,
      ROUND(SUM(oi.total_price_after_cancellations_before_discounts_including_vat_eur),2) AS B_post_cancel_pre_disc,
      ROUND(SUM(oi.total_discounts_value_after_cancellations_including_vat_eur),2) AS D_discounts,
      ROUND(SUM(oi.total_price_after_cancellations_and_discounts_including_vat_eur),2) AS C_post_cancel_post_disc,
      ROUND(SUM(oi.refund_amount_including_vat_eur),2) AS R_refunds,
      -- VAT
      ROUND(SUM(oi.vat_amount_before_cancellations_eur),2) AS vat_pre_cancel,
      ROUND(SUM(oi.vat_amount_after_cancellations_eur),2) AS vat_post_cancel,
      ROUND(SUM(oi.refund_vat_eur),2) AS vat_refund,
      -- ex VAT (derived per row from vat_rate)
      ROUND({ex('total_price_before_cancellations_and_discounts_including_vat_eur')},2) AS A_ex_vat,
      ROUND({ex('total_price_after_cancellations_before_discounts_including_vat_eur')},2) AS B_ex_vat,
      ROUND({ex('total_discounts_value_after_cancellations_including_vat_eur')},2) AS D_ex_vat,
      ROUND({ex('total_price_after_cancellations_and_discounts_including_vat_eur')},2) AS C_ex_vat,
      ROUND({ex('refund_amount_including_vat_eur')},2) AS R_ex_vat,
      -- quantities
      SUM(oi.quantity_before_cancellations) AS qty_pre_cancel,
      SUM(oi.quantity_after_cancellations) AS qty_post_cancel,
      SUM(oi.cancelled_quantity) AS qty_cancelled,
      CAST(MAX(o.created_at) AS STRING) AS last_order_ts_utc
    FROM `{_DS}.order_items` oi
    JOIN `{_DS}.orders` o ON oi.order_id = o.order_id
    WHERE {dexpr} BETWEEN @s AND @e {_cfg['shop_where']} {nof}
    """
    rows = await run_query_async(sql, [
        bigquery.ScalarQueryParameter("s", "DATE", start),
        bigquery.ScalarQueryParameter("e", "DATE", end),
    ])
    return {"store": store, "window": f"{start}..{end}", "tz": tz,
            "voided_included": bool(voided), "result": rows[0] if rows else {}}


@app.get("/api/debug/ordermap")
async def debug_ordermap(request: Request, store: str = "nordleaf",
                         start: str = "2026-09-01", end: str = "2026-09-04",
                         voided: str = ""):
    """TEMP diagnostic: ORDER-level money columns (discounts live here, not on
    order_items — per the data team 2026-09-04). Aggregated over distinct
    orders so nothing is multiplied by the line-item count."""
    if not _recon_authed(request):
        raise HTTPException(status_code=403, detail="Not authenticated")
    _cfg = store_cfg(store if store in STORES else "nordleaf")
    _DS = _cfg["dataset"]
    nof = "" if voided else LEGACY_NET_ORDER_FILTER
    sql = f"""
    WITH o AS (
      SELECT
        o.order_id,
        ANY_VALUE(o.total_order_value_before_discounts_including_vat_eur) AS before_disc,
        ANY_VALUE(o.total_discounts_value_including_vat_eur)              AS disc,
        ANY_VALUE(o.total_order_value_after_discounts_including_vat_eur)  AS after_disc,
        ANY_VALUE(o.total_vat_amount_eur)                                 AS vat,
        ANY_VALUE(o.total_refund_amount_including_vat_eur)                AS refund,
        ANY_VALUE(o.shipping_price_including_vat_eur)                     AS shipping,
        ANY_VALUE(o.total_adjustment_amount_including_vat_eur)            AS adjustment
      FROM `{_DS}.orders` o
      WHERE DATE(o.created_at, 'Europe/Berlin') BETWEEN @s AND @e {_cfg['shop_where']} {nof}
      GROUP BY o.order_id
    )
    SELECT
      COUNT(*) AS orders,
      ROUND(SUM(before_disc),2) AS order_value_before_discounts_incl_vat,
      ROUND(SUM(disc),2)        AS discounts_incl_vat,
      ROUND(SUM(after_disc),2)  AS order_value_after_discounts_incl_vat,
      ROUND(SUM(vat),2)         AS vat,
      ROUND(SUM(refund),2)      AS refunds_incl_vat,
      ROUND(SUM(shipping),2)    AS shipping,
      ROUND(SUM(adjustment),2)  AS adjustments,
      ROUND(SUM(after_disc) - COALESCE(SUM(vat),0),2) AS ex_vat_after_discounts
    FROM o
    """
    rows = await run_query_async(sql, [
        bigquery.ScalarQueryParameter("s", "DATE", start),
        bigquery.ScalarQueryParameter("e", "DATE", end),
    ])
    return {"store": store, "window": f"{start}..{end}",
            "voided_included": bool(voided), "result": rows[0] if rows else {}}


@app.get("/api/data-freshness")
async def data_freshness():
    """Check the latest order date in BigQuery — useful for diagnosing pipeline lag."""
    _DS = PROJECT_DATASET
    sql = f"""
    SELECT
      MAX(DATE(o.created_at)) AS latest_order_date,
      COUNT(DISTINCT CASE WHEN DATE(o.created_at) = (SELECT MAX(DATE(created_at)) FROM `{_DS}.orders`) THEN o.order_id END) AS orders_on_latest_day,
      COUNT(DISTINCT o.order_id) AS total_orders_last_7d
    FROM `{_DS}.orders` o
    WHERE DATE(o.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
    """
    rows = await run_query_async(sql, [])
    r = rows[0] if rows else {}
    return {
        "latest_order_date": str(r.get("latest_order_date", "unknown")),
        "orders_on_latest_day": r.get("orders_on_latest_day", 0),
        "total_orders_last_7d": r.get("total_orders_last_7d", 0),
        "checked_at": datetime.now().isoformat(),
    }



# ============================================================
# CACHE WARMER — after each DWH refresh (and on startup), pre-load
# the default views so the first visitor gets an instant cached
# response instead of waiting on BigQuery.
# ============================================================
def _default_range() -> tuple[str, str, str, str]:
    """Default dashboard range (month-to-date, Berlin) plus its
    'previous period' comparison — mirrors the frontend defaults
    (reconciliation.html: dpActivePreset = 'mtd')."""
    today = datetime.now(BERLIN_TZ).date()
    mstart = date(today.year, today.month, 1)
    dayspan = (today - mstart).days
    cend = mstart - timedelta(days=1)
    cstart = mstart - timedelta(days=dayspan + 1)
    return str(mstart), str(today), str(cstart), str(cend)


async def _warm_default_views():
    await asyncio.to_thread(refresh_portal_terms)
    await asyncio.to_thread(fetch_puc_history)
    try:
        await refresh_puc_tiers()
    except Exception as exc:
        logger.warning("PUC tier rebuild failed: %s", exc)
    import requests as _rq
    port = os.environ.get("PORT", "10000")
    base = f"http://127.0.0.1:{port}"
    hdr = {"x-warm-token": WARM_TOKEN}
    s, e, cs, ce = _default_range()
    urls = []
    for store, cfg in STORES.items():
        urls.append(f"{base}/api/recon/all?start={s}&end={e}&cstart={cs}&cend={ce}&store={store}")
        if cfg["features"]["journeys"]:
            urls.append(f"{base}/api/recon/meta/journeys?store={store}")
        if not cfg["features"]["config_brands"]:
            urls.append(f"{base}/api/recon/meta/manufacturers?store={store}")
        if cfg["features"]["categories"]:
            urls.append(f"{base}/api/recon/all/categories")
    for u in urls:
        try:
            await asyncio.to_thread(_rq.get, u, headers=hdr, timeout=180)
        except Exception as exc:
            logger.warning("cache warm request failed: %s (%s)", u, exc)
    logger.info("cache warm cycle done (%d views)", len(urls))
    await _warm_brand_dashboards()
    try:
        await _get_outlook()
    except Exception as exc:
        logger.warning("outlook warm failed: %s", exc)


def _brand_default_range() -> tuple[str, str, str, str]:
    """Default view of dashboard.html: quarter-to-date, compared with the
    same-length window right before it (getCompareDates 'prev')."""
    today = datetime.now(BERLIN_TZ).date()
    qstart = date(today.year, ((today.month - 1) // 3) * 3 + 1, 1)
    span = (today - qstart).days
    return str(qstart), str(today), str(qstart - timedelta(days=span + 1)), str(qstart - timedelta(days=1))


async def _warm_brand_dashboards():
    """Pre-compute each manufacturer dashboard's default view after every DWH
    refresh, so the first visitor gets a cached page instead of a cold load."""
    s, e, cs, ce = _brand_default_range()
    n = 0
    for slug, mfg_name in MANUFACTURER_BQ_NAMES.items():
        try:
            await asyncio.gather(
                _get_summary(mfg_name, slug, s, e, "", cs, ce, ""),
                _get_trends(mfg_name, slug, s, e, "", ""),
                _get_products(mfg_name, slug, s, e, "", "", "", "", ""),
                _get_breakdowns(mfg_name, slug, s, e, "", ""),
                _get_patients(mfg_name, slug, s, e, "", ""),
                _get_categories(mfg_name),
            )
            n += 1
        except Exception as exc:
            logger.warning("brand cache warm failed for %s: %s", slug, exc)
    logger.info("brand cache warm done (%d brands, %s..%s)", n, s, e)


async def _cache_warm_loop():
    await asyncio.sleep(15)  # let the server finish starting
    while True:
        try:
            await _warm_default_views()
        except Exception as exc:
            logger.warning("cache warm cycle failed: %s", exc)
        nxt = _next_refresh_dt() + timedelta(minutes=2)
        wait = max(60.0, (nxt - datetime.now(BERLIN_TZ)).total_seconds())
        await asyncio.sleep(wait)


@app.on_event("startup")
async def _start_cache_warmer():
    asyncio.create_task(_cache_warm_loop())

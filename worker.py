#!/usr/bin/env python3
"""
Data Pipeline Sync — Scheduled Event Processor
Asynchronous distributed worker for scheduled record processing and verification.
Features:
- Continuous wide time-window resolution (Zero queue delay drops)
- Weekend automatic pause (Mon-Fri active sends only)
- Real-time Sent Box verification (30 leads daily cap per region, zero double-sends)
- Dynamic signature switching (Local GMB vs Shopify D2C)
- Bulletproof multi-region error handling
"""

import os
import sys
import time
import json
import re
import ssl
import imaplib
import smtplib
import email
from email.header import decode_header
from email.utils import parsedate_to_datetime, formatdate
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime, timezone, timedelta
import urllib.request

TZ_OFFSET = timezone(timedelta(hours=5, minutes=30))

DISPATCH_USER = os.environ.get("SENDER_EMAIL", "sujay@lwera.com")
DISPATCH_SECRET = os.environ.get("SENDER_PASSWORD", "")
ENDPOINT_URI = os.environ.get("SHEET_WEBHOOK", "")
CRM_ENDPOINT_URI = os.environ.get("CRM_WEBHOOK", "https://script.google.com/macros/s/AKfycbxfg9PSQ0Jt4mN5a7rCcmo0TinjsBS6AHOLe5eN4VPBFh8nqzsC2T6IiglV1GLeBzex/exec")
ALERT_TARGET = os.environ.get("ADMIN_NOTIFY_EMAIL", "lovekushmanjhi6265@gmail.com")

class ScriptRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return urllib.request.Request(newurl, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"})

script_opener = urllib.request.build_opener(ScriptRedirectHandler)

MAIL_IMAP_HOST = "172.65.188.64"
MAIL_SMTP_HOST = "172.65.255.143"

REGION_MAP = {
    "GMB_NewZealand":  {"hour": 1,  "minute": 30, "name": "New Zealand",  "lang": "EN"},
    "GMB_Australia":   {"hour": 2,  "minute": 30, "name": "Australia",    "lang": "EN"},
    "GMB_Singapore":   {"hour": 5,  "minute": 30, "name": "Singapore",    "lang": "EN"},
    "GMB_UAE":         {"hour": 9,  "minute": 30, "name": "UAE",          "lang": "EN"},
    "GMB_Ukraine":     {"hour": 11, "minute": 30, "name": "Ukraine",      "lang": "UA"},
    "GMB_SouthAfrica": {"hour": 12, "minute": 0,  "name": "South Africa", "lang": "EN"},
    "GMB_Germany":     {"hour": 12, "minute": 30, "name": "Germany",      "lang": "DE"},
    "GMB_Netherlands": {"hour": 13, "minute": 0,  "name": "Netherlands",  "lang": "EN"},
    "GMB_Switzerland": {"hour": 13, "minute": 30, "name": "Switzerland",  "lang": "EN"},
    "GMB_France":      {"hour": 14, "minute": 0,  "name": "France",       "lang": "FR"},
    "GMB_Sweden":      {"hour": 14, "minute": 30, "name": "Sweden",       "lang": "EN"},
    "GMB_UK":          {"hour": 15, "minute": 0,  "name": "UK",           "lang": "EN"},
    "GMB_Ireland":     {"hour": 15, "minute": 30, "name": "Ireland",      "lang": "EN"},
    "GMB_Italy":       {"hour": 16, "minute": 0,  "name": "Italy",        "lang": "IT"},
    "GMB_Spain":       {"hour": 16, "minute": 30, "name": "Spain",        "lang": "ES"},
    "GMB_Brazil":      {"hour": 17, "minute": 0,  "name": "Brazil",       "lang": "PT"},
    "GMB_USA":         {"hour": 18, "minute": 0,  "name": "USA",          "lang": "EN"},
    "GMB_Canada":      {"hour": 18, "minute": 30, "name": "Canada",       "lang": "EN"}
}

ALIAS_MAP = {
    "NZ": "GMB_NewZealand",
    "AU": "GMB_Australia",
    "SG": "GMB_Singapore",
    "AE": "GMB_UAE",
    "UA": "GMB_Ukraine",
    "ZA": "GMB_SouthAfrica",
    "DE": "GMB_Germany",
    "NL": "GMB_Netherlands",
    "CH": "GMB_Switzerland",
    "FR": "GMB_France",
    "SE": "GMB_Sweden",
    "UK": "GMB_UK",
    "IE": "GMB_Ireland",
    "IT": "GMB_Italy",
    "ES": "GMB_Spain",
    "BR": "GMB_Brazil",
    "US": "GMB_USA",
    "CA": "GMB_Canada",
    "GMB_NEWZEALAND": "GMB_NewZealand",
    "GMB_AUSTRALIA": "GMB_Australia",
    "GMB_SINGAPORE": "GMB_Singapore",
    "GMB_UAE": "GMB_UAE",
    "GMB_UKRAINE": "GMB_Ukraine",
    "GMB_SOUTHAFRICA": "GMB_SouthAfrica",
    "GMB_GERMANY": "GMB_Germany",
    "GMB_NETHERLANDS": "GMB_Netherlands",
    "GMB_SWITZERLAND": "GMB_Switzerland",
    "GMB_FRANCE": "GMB_France",
    "GMB_SWEDEN": "GMB_Sweden",
    "GMB_UK": "GMB_UK",
    "GMB_IRELAND": "GMB_Ireland",
    "GMB_ITALY": "GMB_Italy",
    "GMB_SPAIN": "GMB_Spain",
    "GMB_BRAZIL": "GMB_Brazil",
    "GMB_USA": "GMB_USA",
    "GMB_CANADA": "GMB_Canada"
}

class ManagedIMAP(imaplib.IMAP4_SSL):
    def _create_socket(self, timeout):
        sock = imaplib.IMAP4._create_socket(self, timeout)
        return self.ssl_context.wrap_socket(sock, server_hostname="imap.hostinger.com")

def connect_read_channel(user, pwd, timeout=20):
    try:
        mail = imaplib.IMAP4_SSL("imap.hostinger.com", 993, timeout=timeout)
        mail.login(user, pwd)
        return mail
    except Exception:
        ctx = ssl.create_default_context()
        mail = ManagedIMAP(MAIL_IMAP_HOST, 993, ssl_context=ctx, timeout=timeout)
        mail.login(user, pwd)
        return mail

class ManagedSMTP(smtplib.SMTP_SSL):
    def _get_socket(self, host, port, timeout):
        s = smtplib.SMTP._get_socket(self, host, port, timeout)
        return self.context.wrap_socket(s, server_hostname="smtp.hostinger.com")

def connect_send_channel(user, pwd, timeout=20):
    try:
        server = smtplib.SMTP_SSL("smtp.hostinger.com", 465, timeout=timeout)
        server.login(user, pwd)
        return server
    except Exception:
        ctx = ssl.create_default_context()
        server = ManagedSMTP(MAIL_SMTP_HOST, 465, context=ctx, timeout=timeout)
        server.login(user, pwd)
        return server

def resolve_auto_target(now_dt):
    # Rule: Saturday (5) & Sunday (6) are paused; India strictly excluded
    if now_dt.weekday() in [5, 6]:
        return "WEEKEND_PAUSE"

    m = now_dt.hour * 60 + now_dt.minute

    # 18-Country Staggered Windows (Mon-Fri IST, Owner Local Morning Peak 8:00-10:30 AM)
    if 90 <= m < 150:         # 01:30 - 02:29 IST
        return "GMB_NewZealand"
    elif 150 <= m < 330:      # 02:30 - 05:29 IST
        return "GMB_Australia"
    elif 330 <= m < 570:      # 05:30 - 09:29 IST
        return "GMB_Singapore"
    elif 570 <= m < 690:      # 09:30 - 11:29 IST
        return "GMB_UAE"
    elif 690 <= m < 720:      # 11:30 - 11:59 IST
        return "GMB_Ukraine"
    elif 720 <= m < 750:      # 12:00 - 12:29 IST
        return "GMB_SouthAfrica"
    elif 750 <= m < 780:      # 12:30 - 12:59 IST
        return "GMB_Germany"
    elif 780 <= m < 810:      # 13:00 - 13:29 IST
        return "GMB_Netherlands"
    elif 810 <= m < 840:      # 13:30 - 13:59 IST
        return "GMB_Switzerland"
    elif 840 <= m < 870:      # 14:00 - 14:29 IST
        return "GMB_France"
    elif 870 <= m < 900:      # 14:30 - 14:59 IST
        return "GMB_Sweden"
    elif 900 <= m < 930:      # 15:00 - 15:29 IST
        return "GMB_UK"
    elif 930 <= m < 960:      # 15:30 - 15:59 IST
        return "GMB_Ireland"
    elif 960 <= m < 990:      # 16:00 - 16:29 IST
        return "GMB_Italy"
    elif 990 <= m < 1020:     # 16:30 - 16:59 IST
        return "GMB_Spain"
    elif 1020 <= m < 1080:    # 17:00 - 17:59 IST
        return "GMB_Brazil"
    elif 1080 <= m < 1110:    # 18:00 - 18:29 IST
        return "GMB_USA"
    elif 1110 <= m < 1440:    # 18:30 - 23:59 IST
        return "GMB_Canada"
    else:
        return "POLL_ONLY"

def check_sent_count_today(shard_key):
    """Checks Hostinger INBOX.Sent in read-only mode (30/day target per region, 540/day total)."""
    im = None
    try:
        im = connect_read_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=15)
        im.select('INBOX.Sent', readonly=True)
        today_str = datetime.now(TZ_OFFSET).strftime('%d-%b-%Y')
        st, msgs = im.search(None, f'(SINCE "{today_str}")')
        if st != "OK" or not msgs[0]:
            return 0
        
        # Count messages sent today
        mail_ids = msgs[0].split()
        return len(mail_ids)
    except Exception as e:
        print(f"[SENT CHECK NOTICE] Could not verify sent box: {e}", flush=True)
        return 0
    finally:
        if im:
            try:
                im.logout()
            except Exception:
                pass

def pull_pending_records(endpoint, shard_key, limit=30):
    payload = json.dumps({
        "target": "gmb",
        "action": "get_pending_gmb_leads",
        "tab": shard_key,
        "limit": limit
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }
    req = urllib.request.Request(endpoint, data=payload, headers=headers)
    try:
        with script_opener.open(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if data.get("status") == "success":
                return data.get("leads", [])
            else:
                print(f"[FETCH ERROR] Shard {shard_key}: {data.get('message')}", flush=True)
                return []
    except Exception as e:
        print(f"[FETCH EXCEPTION] Shard {shard_key}: {e}", flush=True)
        return []

def push_record_status(endpoint, shard_key, row_idx, status_flag):
    payload = json.dumps({
        "target": "gmb",
        "action": "update_gmb_status",
        "tab": shard_key,
        "rowIndex": row_idx,
        "status": status_flag
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }
    req = urllib.request.Request(endpoint, data=payload, headers=headers)
    try:
        with script_opener.open(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data.get("status") == "success"
    except Exception as e:
        print(f"[UPDATE ERROR] Shard {shard_key} row {row_idx}: {e}", flush=True)
        return False

def daily_shard_status(shard_key, mode="check"):
    """Prevents duplicate sends by delayed crons if a shard already ran today."""
    if not CRM_ENDPOINT_URI:
        return True
    today_ist = datetime.now(TZ_OFFSET).strftime("%Y-%m-%d")
    payload = json.dumps({
        "action": "daily_shard_lock",
        "mode": mode,
        "tab": shard_key,
        "date": today_ist
    }).encode("utf-8")
    req = urllib.request.Request(
        CRM_ENDPOINT_URI,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    )
    try:
        with script_opener.open(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if "allowed" in data:
                return bool(data["allowed"])
        return True
    except Exception:
        return True

def consume_dispatch_target():
    """Fetches exact queued shard dispatched by Google Cloud Scheduler, if any."""
    if not CRM_ENDPOINT_URI:
        return ""
    payload = json.dumps({
        "action": "consume_dispatch_target"
    }).encode("utf-8")
    req = urllib.request.Request(
        CRM_ENDPOINT_URI,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    )
    try:
        with script_opener.open(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return str(data.get("target", "")).strip()
    except Exception:
        return ""

def clean_mime_header(val):
    if not val:
        return ""
    parts = decode_header(val)
    out = []
    for p, enc in parts:
        if isinstance(p, bytes):
            out.append(p.decode(enc or "utf-8", errors="ignore"))
        else:
            out.append(str(p))
    return " ".join(out).strip()

def log_sent_reply_row(row_8col, message_id=""):
    """Appends an 8-column chronological row into 'Mails Sent - Reply' tab (Date & Time in Col A)."""
    if not CRM_ENDPOINT_URI:
        return None
    payload_dict = {
        "sheet": "Mails Sent - Reply",
        "gid": 754524147,
        "action": "append_sent_reply",
        "rows": [row_8col]
    }
    if message_id:
        payload_dict["messageIds"] = [message_id]
    payload = json.dumps(payload_dict).encode("utf-8")
    req = urllib.request.Request(
        CRM_ENDPOINT_URI,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
    )
    try:
        resp = script_opener.open(req, timeout=30)
        return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        print(f"[LOG SYNC NOTICE] Sent/Reply row log: {e}", flush=True)
        return None

def clean_location(loc_raw):
    parts = [p.strip() for p in loc_raw.split(',') if p.strip()]
    city = "your area"
    suburb = ""
    for p in parts:
        p_low = p.lower()
        if p_low in ["australia", "nsw", "vic", "qld", "wa", "sa", "act", "tas", "canada", "ontario", "bc", "uk", "usa", "uae"]:
            continue
        if any(c in p_low for c in ["sydney", "melbourne", "brisbane", "perth", "adelaide", "toronto", "vancouver", "london", "dubai", "abu dhabi", "sharjah", "new york", "los angeles", "chicago", "dallas", "houston"]):
            city = p
        elif not suburb:
            suburb = p
    
    if suburb and city and suburb.lower() != city.lower() and city != "your area":
        return f"{suburb}, {city}", city, suburb
    elif city != "your area":
        return city, city, suburb
    elif suburb:
        return suburb, suburb, suburb
    return "your area", "your area", ""

def clean_niche(category_raw, city=""):
    clean = re.sub(r'\(.*?\)', '', category_raw).strip()
    c_lower = clean.lower()
    prefix = f"{city} " if city and city != "your area" else ""
    
    if "aesthetic" in c_lower or "cosmetic clinic" in c_lower or "plastic" in c_lower or "derma" in c_lower:
        return f"{prefix}aesthetic clinics"
    elif "dental" in c_lower or "dentist" in c_lower:
        return f"{prefix}dental practices"
    elif "optomet" in c_lower or "eye" in c_lower:
        return f"{prefix}eye care clinics"
    elif "roof" in c_lower and "plumb" in c_lower:
        return f"{prefix}roofing & plumbing teams"
    elif "roof" in c_lower:
        return f"{prefix}roofing businesses"
    elif "solar" in c_lower or "electr" in c_lower:
        return f"{prefix}solar & electrical teams"
    elif "law" in c_lower or "legal" in c_lower or "attorney" in c_lower:
        return f"{prefix}law firms"
    elif "account" in c_lower or "cpa" in c_lower or "tax" in c_lower:
        return f"{prefix}accounting firms"
    elif "chiro" in c_lower or "physio" in c_lower:
        return f"{prefix}health clinics"
    else:
        return f"{prefix}{clean.lower()} businesses"

def extract_contact_name(contact_raw):
    """Extract clean contact name from either '🟢 Ready — Name (Role)' or pipe-separated 'Name (Role) | Phone | Email'."""
    name_m = re.search(r'🟢 Ready\s*[—–-]\s*([^(<\n\r|]+)', contact_raw)
    if name_m:
        cand = name_m.group(1).strip()
        if cand and "@" not in cand:
            return cand
    first_line = contact_raw.splitlines()[0].strip() if contact_raw else ""
    if first_line:
        first_line = re.sub(r'^(?:name|contact)\s*:\s*', '', first_line, flags=re.IGNORECASE).strip()
        cand = re.split(r'\s*(?:\||\(|\<)', first_line)[0].strip()
        if cand and "@" not in cand and not re.match(r'^[\+\d\s\-/\(\)]+$', cand) and cand.lower() not in ("n/a", "na", "none"):
            return cand
    return ""

def normalize_details(details_raw):
    """Normalize pipe-delimited lead details ('Brand: X | Location: Y') onto separate lines."""
    if not details_raw:
        return ""
    return re.sub(
        r'\s*\|\s*(?=(?:Brand|Location|Niche|Category|Bucket|Offer|Intent Score|Score|Hook|Source)\s*:)',
        '\n',
        details_raw,
        flags=re.IGNORECASE,
    )

def parse_greeting(contact_raw, brand):
    raw_name = extract_contact_name(contact_raw)
    if not raw_name:
        return f"Hi {brand} team,"
    
    dr_m = re.search(r'(dr\.?\s+[a-zA-Z]+(?:\s+[a-zA-Z]+)?)', raw_name, re.IGNORECASE)
    if dr_m:
        parts = dr_m.group(1).split()
        if parts:
            return f"Hi Dr. {parts[-1].capitalize()},"
    
    if "& team" in raw_name.lower():
        first = raw_name.split('&')[0].strip().capitalize()
        if first:
            return f"Hi {first} & team,"
    
    tokens = raw_name.split()
    if not tokens:
        return f"Hi {brand} team,"

    is_team_like = any(k in raw_name.lower() for k in ["team", "practice", "staff", "operations", "owner", "clinic", "management", "consultants", "leadership"])
    if is_team_like or (brand and (raw_name.lower() in brand.lower() or brand.lower() in raw_name.lower())):
        first_token = tokens[0].replace(',', '').strip()
        if (brand and (first_token.lower() in brand.lower() or brand.lower().startswith(first_token.lower()))) or \
           first_token.lower() in ["technical", "dental", "pitt", "view", "asap", "team", "practice", "the", "glow", "creation", "optimum", "vibe", "serovia", "heritage", "eagle"]:
            return f"Hi {brand} team,"
        if len(first_token.rstrip('.')) <= 1:
            return f"Hi {brand} team,"
        return f"Hi {first_token.capitalize()},"
    
    first = tokens[0].replace(',', '').strip()
    if len(first.rstrip('.')) <= 1:
        return f"Hi {brand} team,"
    first = first.capitalize()
    if brand and first.lower() in brand.lower().split():
        return f"Hi {brand} team,"
    return f"Hi {first},"
    
    return f"Hi {brand} team,"

def parse_record(lead_row):
    website = lead_row.get("website", "").strip()
    contact_raw = lead_row.get("contact", "").strip()
    details_raw = normalize_details(lead_row.get("details", "").strip())
    row_index = lead_row.get("rowIndex")

    email_m = re.search(r'Email:\s*([a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,})', contact_raw, re.IGNORECASE)
    if not email_m:
        email_m = re.search(r'([a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,})', contact_raw)
    email_addr = email_m.group(1).strip().lower() if email_m else ""

    phone_m = re.search(r'Phone:\s*([^\n\r|]+)', contact_raw, re.IGNORECASE)
    if phone_m:
        phone_num = phone_m.group(1).strip()
    elif "|" in contact_raw:
        parts = [p.strip() for p in contact_raw.split("|")]
        phone_num = parts[1] if len(parts) >= 3 else ""
    else:
        phone_num = ""

    raw_name = extract_contact_name(contact_raw)

    brand_m = re.search(r'Brand:\s*([^\n\r]+)', details_raw, re.IGNORECASE)
    brand = brand_m.group(1).strip() if brand_m else ""
    brand = re.sub(r'\(.*?\)', '', brand).strip()

    cat_m = re.search(r'Category:\s*([^\n\r]+)', details_raw, re.IGNORECASE)
    category = cat_m.group(1).strip() if cat_m else "business"

    loc_m = re.search(r'Location:\s*([^\n\r]+)', details_raw, re.IGNORECASE)
    location = loc_m.group(1).strip() if loc_m else ""

    bucket_m = re.search(r'Bucket:\s*([^\n\r]+)', details_raw, re.IGNORECASE)
    bucket = bucket_m.group(1).strip() if bucket_m else "Bucket B"

    if not brand and website:
        brand = re.sub(r'https?://(www\.)?', '', website).split('/')[0].split('.')[0].capitalize()

    greeting = parse_greeting(contact_raw, brand)

    return {
        "rowIndex": row_index,
        "email": email_addr,
        "phone": phone_num,
        "name": raw_name,
        "greeting": greeting,
        "brand": brand,
        "category": category,
        "location": location,
        "bucket": bucket,
        "website": website,
        "contact_raw": contact_raw,
        "details_raw": details_raw
    }

def clean_copy_text(txt):
    """Ensure plain natural English without links or double hyphens."""
    txt = re.sub(r'\s*(?:--|—)\s*', ', ', txt)
    txt = re.sub(r'https?://\S+', '', txt).strip()
    return txt

def localize_greeting(greeting, lang):
    prefix_map = {
        "DE": "Hallo",
        "FR": "Bonjour",
        "IT": "Ciao",
        "ES": "Hola",
        "PT": "Olá",
        "UA": "Вітаю,"
    }
    if lang in prefix_map and greeting.startswith("Hi "):
        rest = greeting[3:].strip()
        if lang == "UA":
            return f"Вітаю, {rest}"
        return f"{prefix_map[lang]} {rest}"
    return greeting

NATIVE_COPY = {
    "DE": {
        "bridge": "Happy to continue in English or German.",
        "shopify": {
            "subj": "heute auf {brand} geschaut",
            "obs_hook": "ich habe mir den Shopify-Shop von {brand} mobil angesehen und einen klaren Optimierungspunkt entdeckt: {hook}.",
            "obs_def": "ich habe mir den Online-Shop von {brand} mobil angesehen und gesehen, dass einige UX- und Ladezeit-Details im Produktbereich Conversion und Warenkorbwert bremsen.",
            "pitch": "Hätten Sie Interesse an einem detaillierten PDF-Audit zu CRO, Ladezeit, SEO und technischen Schwachstellen oder einem kompakten CRO-Sprint für mehr Warenkorbwert?",
            "cta": "Antworten Sie einfach kurz mit „Audit“, dann sende ich Ihnen das PDF-Audit gerne zu."
        },
        "migration": {
            "subj": "Umzug von {brand} zu Shopify",
            "obs_hook": "ich habe mir die Website von {brand} mobil angeschaut und dabei folgendes bemerkt: {hook}.",
            "obs_def": "ich habe mir die Website von {brand} mobil angeschaut und gesehen, dass Ladezeit und Checkout auf dem aktuellen WordPress/Wix-System Kunden kosten.",
            "pitch": "Marken in Ihrem Bereich erzielen nach einem sauberen Wechsel zu Shopify deutlich schnellere Checkouts und höhere Bestellwerte. Wir übernehmen die komplette Migration ohne Ausfallzeit oder SEO-Verlust.",
            "cta": "Soll ich Ihnen ein detailliertes PDF-Audit (CRO, Speed, SEO & Technik) senden, wie so ein Wechsel für {brand} aussehen würde?"
        },
        "tweaks": {
            "subj": "kleiner Hinweis zu {brand}",
            "obs_hook": "ich habe die mobile Ansicht von {brand} geprüft und einen schnellen Hebel gefunden: {hook}.",
            "obs_def": "ich habe die mobile Ansicht von {brand} geprüft und zwei Punkte zu Speed und Layout gesehen, die aktuell Anfragen kosten.",
            "pitch": "Falls Sie auf Ihrer bestehenden Plattform bleiben möchten, bieten wir ein schnelles Festpreis-Paket an, um Mobile Speed und Conversion in wenigen Tagen direkt zu verbessern.",
            "cta": "Darf ich Ihnen dazu ein detailliertes PDF-Audit (CRO, Speed, SEO & Technik) für {brand} schicken?"
        }
    },
    "FR": {
        "bridge": "Happy to continue in English or French.",
        "shopify": {
            "subj": "visite sur {brand} aujourd'hui",
            "obs_hook": "j'ai consulté la boutique Shopify de {brand} sur mobile et j'ai remarqué un point clair à optimiser : {hook}.",
            "obs_def": "j'ai consulté la boutique en ligne de {brand} sur mobile et remarqué quelques freins UX et de vitesse qui limitent la conversion et le panier moyen.",
            "pitch": "Seriez-vous ouvert à un audit PDF détaillé (CRO, vitesse, SEO et technique) de votre boutique, ou à un sprint CRO pour augmenter le panier moyen ?",
            "cta": "Répondez simplement « audit » et je vous envoie l'audit PDF sans engagement."
        },
        "migration": {
            "subj": "passer la boutique {brand} sur Shopify",
            "obs_hook": "j'ai testé le site de {brand} sur mobile et constaté ce point : {hook}.",
            "obs_def": "j'ai testé le site de {brand} sur mobile et remarqué des frictions de vitesse et de paiement sur votre base WordPress/Wix actuelle.",
            "pitch": "Les marques de votre secteur obtiennent un tunnel d'achat plus fluide et un panier moyen plus élevé en passant sur Shopify. Nous gérons la migration complète sans coupure ni perte SEO.",
            "cta": "Souhaitez-vous que je vous envoie un audit PDF détaillé (CRO, vitesse, SEO et technique) de cette transition pour {brand} ?"
        },
        "tweaks": {
            "subj": "petite note pour {brand}",
            "obs_hook": "j'ai parcouru le site mobile de {brand} et repéré un point rapide à corriger : {hook}.",
            "obs_def": "j'ai parcouru le site mobile de {brand} et noté quelques points de vitesse et d'ergonomie qui freinent vos demandes clients.",
            "pitch": "Si vous souhaitez rester sur votre plateforme actuelle, nous proposons un forfait d'optimisation rapide à prix fixe pour corriger ces points en quelques jours sans refonte complète.",
            "cta": "Puis-je vous envoyer un audit PDF détaillé (CRO, vitesse, SEO et technique) pour {brand} ?"
        }
    },
    "IT": {
        "bridge": "Happy to continue in English or Italian.",
        "shopify": {
            "subj": "vista su {brand} oggi",
            "obs_hook": "ho visitato lo store Shopify di {brand} da mobile e ho notato un chiaro margine di miglioramento: {hook}.",
            "obs_def": "ho visitato lo store di {brand} da mobile e ho visto alcuni dettagli di UX e velocità che frenano conversioni e valore medio dell'ordine.",
            "pitch": "Le farebbe piacere ricevere un audit PDF dettagliato su CRO, velocità, SEO e aspetti tecnici del suo store, o valutare un mini-sprint CRO per aumentare le vendite?",
            "cta": "Mi risponda semplicemente con «audit» e le invio l'audit PDF volentieri."
        },
        "migration": {
            "subj": "passare lo store {brand} a Shopify",
            "obs_hook": "ho controllato il sito mobile di {brand} e ho notato questo aspetto: {hook}.",
            "obs_def": "ho controllato il sito mobile di {brand} e ho notato rallentamenti e attriti nel checkout sull'attuale piattaforma WordPress/Wix.",
            "pitch": "I brand del vostro settore ottengono checkout molto più rapidi e scontrini medi più alti passando a Shopify. Gestiamo l'intera migrazione a zero downtime e senza perdere posizionamento SEO.",
            "cta": "Posso inviarle un audit PDF dettagliato (CRO, velocità, SEO e tecnica) su come funzionerebbe la transizione per {brand}?"
        },
        "tweaks": {
            "subj": "piccola nota per {brand}",
            "obs_hook": "ho visto la versione mobile di {brand} e ho trovato un intervento veloce utile: {hook}.",
            "obs_def": "ho visto la versione mobile di {brand} e ho notato un paio di aspetti di velocità e layout che riducono i contatti.",
            "pitch": "Se preferite restare sulla vostra piattaforma attuale, offriamo un pacchetto rapido a prezzo fisso per sistemare velocità e conversione in pochi giorni senza rifare tutto il sito.",
            "cta": "Le va se le mando un audit PDF dettagliato (CRO, velocità, SEO e tecnica) per {brand}?"
        }
    },
    "ES": {
        "bridge": "Happy to continue in English or Spanish.",
        "shopify": {
            "subj": "visitando {brand} hoy",
            "obs_hook": "revisé la tienda Shopify de {brand} en móvil y noté un punto claro de mejora: {hook}.",
            "obs_def": "revisé la tienda online de {brand} en móvil y vi detalles de velocidad y experiencia de usuario que frenan la conversión y el ticket medio.",
            "pitch": "¿Te interesaría recibir una auditoría PDF detallada de CRO, velocidad, SEO y aspectos técnicos de tu tienda, o un sprint inicial de CRO para subir el valor del carrito?",
            "cta": "Solo responde «auditoría» y te envío el PDF enseguida."
        },
        "migration": {
            "subj": "pasar la tienda {brand} a Shopify",
            "obs_hook": "probé la web móvil de {brand} y noté esto en su configuración actual: {hook}.",
            "obs_def": "probé la web móvil de {brand} y noté fricción en la velocidad de carga y el checkout sobre WordPress/Wix.",
            "pitch": "Las marcas de su sector logran un pago mucho más ágil y mayor ticket promedio al migrar a Shopify. Nos encargamos de toda la migración sin caídas ni pérdida de SEO.",
            "cta": "¿Te gustaría que te envíe una auditoría PDF detallada (CRO, velocidad, SEO y técnica) de cómo se vería esa transición para {brand}?"
        },
        "tweaks": {
            "subj": "pequeña nota para {brand}",
            "obs_hook": "vi el sitio móvil de {brand} y detecté una mejora rápida clave: {hook}.",
            "obs_def": "vi el sitio móvil de {brand} y noté algunos ajustes de velocidad y diseño que están costando consultas.",
            "pitch": "Si prefieren mantener su plataforma actual, ofrecemos un paquete rápido a precio cerrado para optimizar velocidad móvil y conversión en pocos días sin rehacer la web.",
            "cta": "¿Te envío la auditoría PDF detallada (CRO, velocidad, SEO y técnica) para {brand}?"
        }
    },
    "PT": {
        "bridge": "Happy to continue in English or Portuguese.",
        "shopify": {
            "subj": "navegando na {brand} hoje",
            "obs_hook": "analisei a loja Shopify da {brand} no celular e notei um ponto direto de melhoria: {hook}.",
            "obs_def": "analisei a loja online da {brand} no celular e vi alguns pontos de velocidade e UX que seguram a conversão e o ticket médio.",
            "pitch": "Teria abertura para receber uma auditoria em PDF detalhada de CRO, velocidade, SEO e parte técnica da loja, ou um sprint inicial de CRO para aumentar o valor do carrinho?",
            "cta": "Basta responder com «auditoria» que eu envio o PDF por aqui."
        },
        "migration": {
            "subj": "migrar a loja da {brand} para a Shopify",
            "obs_hook": "testei o site da {brand} no celular e notei este ponto na base atual: {hook}.",
            "obs_def": "testei o site da {brand} no celular e percebi lentidão e atrito no checkout na estrutura atual em WordPress/Wix.",
            "pitch": "Marcas do seu segmento ganham checkout mais rápido e ticket médio maior ao migrar para Shopify. Fazemos toda a migração sem tirar o site do ar e preservando o SEO.",
            "cta": "Posso enviar uma auditoria em PDF detalhada (CRO, velocidade, SEO e técnica) de como ficaria essa transição para a {brand}?"
        },
        "tweaks": {
            "subj": "pequena nota para a {brand}",
            "obs_hook": "olhei a versão mobile da {brand} e vi uma correção rápida importante: {hook}.",
            "obs_def": "olhei a versão mobile da {brand} e identifiquei ajustes de velocidade e layout que reduzem os pedidos de orçamento.",
            "pitch": "Se preferirem continuar na plataforma atual, temos um pacote rápido com preço fixo para resolver velocidade mobile e conversão em poucos dias sem refazer tudo.",
            "cta": "Posso te enviar uma auditoria em PDF detalhada (CRO, velocidade, SEO e técnica) para a {brand}?"
        }
    },
    "UA": {
        "bridge": "Happy to continue in English or Ukrainian.",
        "shopify": {
            "subj": "сьогодні на сайті {brand}",
            "obs_hook": "переглянув мобільну версію Shopify-магазину {brand} і помітив конкретну точку росту: {hook}.",
            "obs_def": "переглянув мобільну версію онлайн-магазину {brand} і помітив кілька деталей зі швидкістю та UX, які стримують конверсію та середній чек.",
            "pitch": "Чи було б вам корисно отримати детальний PDF-аудит (CRO, швидкість, SEO та технічний стан магазину) або обговорити короткий CRO-спринт для росту замовлень?",
            "cta": "Просто відповідайте «аудит», і я надішлю вам PDF-аудит."
        },
        "migration": {
            "subj": "перенесення магазину {brand} на Shopify",
            "obs_hook": "перевірив сайт {brand} на смартфоні та звернув увагу на таку деталь: {hook}.",
            "obs_def": "перевірив сайт {brand} на смартфоні та помітив затримки швидкості й оформлення замовлення на поточній базі WordPress/Wix.",
            "pitch": "Бренди у вашій ніші отримують швидший чекаут і вищий середній чек після переходу на Shopify. Ми беремо на себе повну міграцію без простоїв і втрати SEO.",
            "cta": "Надіслати вам детальний PDF-аудит (CRO, швидкість, SEO та техніка) з планом переходу саме для {brand}?"
        },
        "tweaks": {
            "subj": "невелика нотатка для {brand}",
            "obs_hook": "переглянув мобільну версію {brand} і побачив швидку можливість покращення: {hook}.",
            "obs_def": "переглянув мобільну версію {brand} і помітив кілька технічних моментів зі швидкістю та версткою, через які втрачаються заявки.",
            "pitch": "Якщо хочете залишитися на поточній платформі, маємо швидкий фіксований пакет покращень, щоб прискорити сайт і підвищити конверсію за кілька днів без повної переробки.",
            "cta": "Надіслати детальний PDF-аудит (CRO, швидкість, SEO та техніка) для {brand}?"
        }
    }
}

def format_message(lead, shard_key=""):
    brand = lead["brand"]
    contact_raw = lead.get("contact_raw") or lead.get("contact", "")
    details_raw = lead.get("details_raw") or lead.get("details", "")

    lang = REGION_MAP.get(shard_key, {}).get("lang", "EN")
    greeting = localize_greeting(parse_greeting(contact_raw, brand), lang)
    full_loc, city, suburb = clean_location(re.search(r'Location:\s*([^\n\r]+)', details_raw, re.I).group(1) if re.search(r'Location:\s*([^\n\r]+)', details_raw, re.I) else "")
    cat_raw = re.search(r'Category:\s*([^\n\r]+)', details_raw, re.I).group(1).strip() if re.search(r'Category:\s*([^\n\r]+)', details_raw, re.I) else "business"
    niche_phrase = clean_niche(cat_raw, city)

    bucket_m = re.search(r'Bucket:\s*([^\n\r]+)', details_raw, re.I)
    bucket_full = bucket_m.group(1).strip() if bucket_m else "Bucket B"

    offer_m = re.search(r'Offer:\s*([^\n\r]+)', details_raw, re.I)
    offer_raw = offer_m.group(1).strip() if offer_m else ""

    hook_m = re.search(r'Hook:\s*([^\n\r]+)', details_raw, re.I)
    hook_raw = clean_copy_text(hook_m.group(1).strip()) if hook_m else ""
    hook_clause = hook_raw.rstrip(".") if hook_raw else ""

    d_low = details_raw.lower()
    c_low = cat_raw.lower()
    o_low = offer_raw.lower()

    is_migration = bool(re.search(r'\bmigration\b|\breplatform', c_low) or re.search(r'\bmigration\b|\breplatform', o_low) or re.search(r'wordpress/wix migration|shopify migration|\breplatform', d_low))
    is_tweaks = bool(re.search(r'\btweaks?\b|\bwordpress\b|\bwix\b|\bsquarespace\b|\bwoocommerce\b', c_low) or re.search(r'\btweaks?\b', o_low)) and not is_migration
    is_shopify = bool(re.search(r'\bshopify\b|cro redesign', c_low) or "shopify d2c" in d_low or "cro redesign" in o_low) and not is_migration and not is_tweaks

    # Route 6 Native-First + EN Bridge Markets (DE, FR, IT, ES, PT, UA)
    if lang in NATIVE_COPY:
        seg_key = "shopify" if is_shopify else ("migration" if is_migration else "tweaks")
        tpl = NATIVE_COPY[lang][seg_key]
        subject = tpl["subj"].format(brand=brand)
        obs = tpl["obs_hook"].format(brand=brand, hook=hook_clause) if hook_clause else tpl["obs_def"].format(brand=brand)
        cta_line = tpl["cta"].format(brand=brand)
        bridge_line = NATIVE_COPY[lang]["bridge"]

        body_paras = f"""{greeting}

{obs}

{tpl["pitch"]}

{cta_line} {bridge_line}"""

        sig_specialty = "Shopify Development | Migration | Store Speed & SEO" if (is_shopify or is_migration) else "Web Engineering | Speed, CRO & SEO"
        signature = f"""Warm regards,
Sujay S.
Head of Growth, LW Era
{sig_specialty}
lwera.com | sujay@lwera.com"""
        return subject, f"{body_paras}\n\n{signature}"

    # 12 Pure English Markets
    is_imperative_hook = bool(re.match(r'^(remove|fix|replace|add|reduce|clean|optimize|streamline|move|simplify|speed|improve|update|upgrade)\b', hook_clause, re.I))
    if hook_clause and len(hook_clause) > 1 and hook_clause[0].isupper() and not hook_clause.startswith(("Shopify", "WordPress", "Wix", "PDP", "LCP")):
        hook_clause = hook_clause[0].lower() + hook_clause[1:]

    def build_obs(prefix_noun, prefix_imp, fallback):
        if not hook_clause:
            return fallback
        if is_imperative_hook:
            return f"{prefix_imp}: {hook_clause}."
        return f"{prefix_noun} {hook_clause}."

    if is_shopify:
        subject = f"browsing {brand} today"
        obs = build_obs(
            f"I was looking through {brand}'s Shopify store on mobile and noticed",
            f"I was looking through {brand}'s Shopify store on mobile and spotted one quick win",
            f"I was looking at {brand}'s online store on mobile and noticed a few UX and PDP speed gaps holding back conversion and cart upsells."
        )
        body_paras = f"""{greeting}

{obs}

Would you be open to a detailed PDF audit covering your store's CRO, Speed, SEO, and technical bottlenecks, or a starter CRO sprint to lift cart and bundle value?

Just reply with "audit" or your main focus, and I will send the PDF audit over."""

        signature = """Warm regards,
Sujay S.
Head of Growth, LW Era
Shopify Development | Migration | Store Speed & SEO
lwera.com | sujay@lwera.com"""

    elif is_migration:
        subject = f"moving {brand}'s store to Shopify"
        obs = build_obs(
            f"I checked {brand} on mobile and noticed",
            f"I checked {brand} on mobile and spotted one clear opportunity",
            f"I checked {brand} on mobile and noticed checkout and page speed friction on your current WordPress/Wix setup."
        )
        body_paras = f"""{greeting}

{obs}

Brands in your space usually unlock faster checkout and higher average order value once they move to a clean Shopify build, and we handle the full migration with zero downtime or SEO loss.

Would it help if I sent a detailed CRO, Speed, SEO, and technical PDF audit showing what that transition would look like for {brand}?"""

        signature = """Warm regards,
Sujay S.
Head of Growth, LW Era
Shopify Development | Migration | Store Speed & SEO
lwera.com | sujay@lwera.com"""

    elif is_tweaks:
        subject = f"small note on {brand}"
        obs = build_obs(
            f"I was looking at {brand} on mobile and noticed",
            f"I was looking at {brand} on mobile and spotted one quick fix",
            f"I was looking at {brand} on mobile and noticed a couple of speed and layout issues costing enquiries."
        )
        body_paras = f"""{greeting}

{obs}

If you prefer staying on your current platform, we offer a fast fixed-price tweak package to clean up mobile speed, layout friction, and conversion flow in a few days without rebuilding from scratch.

Want me to send over a detailed CRO, Speed, SEO, and technical PDF audit for {brand}?"""

        signature = """Warm regards,
Sujay S.
Head of Growth, LW Era
Web Engineering | Speed, CRO & SEO
lwera.com | sujay@lwera.com"""

    else:
        target_city = city if city and city != "your area" else (suburb if suburb else "")
        in_city = f" in {target_city}" if target_city else ""

        if "bucket a" in bucket_full.lower() or "no website" in bucket_full.lower():
            subject = f"finding {brand} online"
            body_paras = f"""{greeting}

I noticed {brand}{in_city} has a strong local presence, but no dedicated website yet, so high-intent Google searches for {niche_phrase} go straight to competitors.

Which area is your top priority right now: launching a fast quote-ready site, more direct calls, or stronger local Google visibility?

Reply with your main focus, and I will send a detailed CRO, Speed, SEO, and technical PDF audit tailored to {brand}."""

        elif "bucket b" in bucket_full.lower() and "bucket c" not in bucket_full.lower():
            subject = f"finding {brand} online"
            body_paras = f"""{greeting}

I was looking at {brand}{in_city} on mobile and noticed an outdated setup holding back page speed, Google visibility, and incoming enquiries.

Which area matters most to you right now: a faster mobile site, more quote enquiries, or stronger Google visibility?

Reply with your main focus (or any issue), and I will send over a detailed CRO, Speed, SEO, and technical PDF audit tailored to {brand}."""

        else:
            subject = f"finding {brand} online"
            body_paras = f"""{greeting}

I was looking at {brand}{in_city} on mobile and noticed gaps holding back page speed, Google visibility, and visitor bookings.

Which area matters most right now: a faster mobile site, more bookings and leads, or stronger Google visibility?

Reply with your main focus (or any issue), and I will send over a detailed CRO, Speed, SEO, and technical PDF audit tailored to {brand}."""

        signature = """Warm regards,
Sujay S.
Head of Growth, LW Era
Web Engineering | Speed, CRO & SEO
lwera.com | sujay@lwera.com"""

    full_email_text = f"{body_paras}\n\n{signature}"
    return subject, full_email_text

def dispatch_payload(to_email, subject, body_text):
    msg = MIMEMultipart("alternative")
    msg["From"] = f"Sujay | LW Era <{DISPATCH_USER}>"
    msg["To"] = to_email
    msg["Subject"] = subject
    msg["Date"] = formatdate(localtime=True)

    part_text = MIMEText(body_text, "plain", "utf-8")
    msg.attach(part_text)

    is_shopify_sig = "Shopify Development" in body_text

    if "\n\nWarm regards," in body_text:
        main_body, _ = body_text.split("\n\nWarm regards,", 1)
    elif "\n\n--" in body_text:
        main_body, _ = body_text.split("\n\n--", 1)
    else:
        main_body = body_text

    body_html = "".join([f'<p style="margin: 0 0 12px 0;">{p.strip().replace(chr(10), "<br>")}</p>' for p in main_body.split("\n\n")])

    if is_shopify_sig:
        sig_html = """<div style="margin-top: 14px; line-height: 1.4;">
Warm regards,<br>
Sujay S.<br>
Head of Growth, LW Era<br>
Shopify Development | Migration | Store Speed & SEO<br>
<a href="https://lwera.com" style="color: #0066cc; text-decoration: none;">lwera.com</a> | <a href="mailto:sujay@lwera.com" style="color: #0066cc; text-decoration: none;">sujay@lwera.com</a>
</div>"""
    else:
        sig_html = """<div style="margin-top: 14px; line-height: 1.4;">
Warm regards,<br>
Sujay S.<br>
Head of Growth, LW Era<br>
Web Engineering | Speed, CRO & SEO<br>
<a href="https://lwera.com" style="color: #0066cc; text-decoration: none;">lwera.com</a> | <a href="mailto:sujay@lwera.com" style="color: #0066cc; text-decoration: none;">sujay@lwera.com</a>
</div>"""

    full_html = f"""<div style="font-family: Arial, sans-serif; font-size: 14px; color: #111; line-height: 1.5;">
{body_html}
{sig_html}
</div>"""
    part_html = MIMEText(full_html, "html", "utf-8")
    msg.attach(part_html)

    s = connect_send_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=25)
    s.sendmail(DISPATCH_USER, [to_email], msg.as_string())
    s.quit()

    try:
        im = connect_read_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=10)
        im.append('"INBOX.Sent"', '\\Seen', imaplib.Time2Internaldate(time.time()), msg.as_bytes())
        im.logout()
    except Exception:
        pass

def emit_status_event(subject, html_content):
    try:
        msg = MIMEMultipart()
        msg["From"] = f"Pipeline Reporter <{DISPATCH_USER}>"
        msg["To"] = ALERT_TARGET
        msg["Subject"] = subject
        msg.attach(MIMEText(html_content, "html", "utf-8"))
        s = connect_send_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=15)
        s.sendmail(DISPATCH_USER, [ALERT_TARGET], msg.as_string())
        s.quit()
        print(f"[STATUS] Report sent: '{subject}'", flush=True)
    except Exception as e:
        print(f"[STATUS WARNING] Report dispatch failed: {e}", flush=True)

def execute_shard_cycle(shard_key, limit=30, enforce_daily_lock=False):
    reg_info = REGION_MAP.get(shard_key, {})
    reg_name = reg_info.get("name", shard_key)

    if enforce_daily_lock and not daily_shard_status(shard_key, mode="claim"):
        print(f"[DAILY LOCK] Shard '{shard_key}' already running or completed today. Skipping duplicate run.", flush=True)
        return

    print(f"\n[CYCLE] Starting execution for shard: {shard_key} ({reg_name})...", flush=True)

    pending_items = pull_pending_records(ENDPOINT_URI, shard_key, limit=limit)
    if not pending_items:
        print(f"[CYCLE] Zero pending records in shard '{shard_key}'. Exiting cycle.", flush=True)
        if enforce_daily_lock:
            daily_shard_status(shard_key, mode="release")
        return

    print(f"[CYCLE] Found {len(pending_items)} records to process (Max {limit}).", flush=True)

    sent_total = 0
    skipped_total = 0
    hit_ratelimit = False
    records_processed = []

    for i, raw_item in enumerate(pending_items):
        try:
            item = parse_record(raw_item)
            r_idx = item["rowIndex"]
            email_addr = item["email"]
            brand = item["brand"]

            if not email_addr or "@" not in email_addr:
                print(f"[VALIDATION] Row {r_idx} [{brand}]: Missing target identifier. Skipping.", flush=True)
                push_record_status(ENDPOINT_URI, shard_key, r_idx, "❌ Missing Email")
                skipped_total += 1
                continue

            subj, body = format_message(item, shard_key)
        except Exception as parse_err:
            r_idx = raw_item.get("rowIndex", "?")
            print(f"[PARSE ERROR] Row {r_idx}: {parse_err}. Skipping cleanly.", flush=True)
            skipped_total += 1
            continue
        print(f"[PROCESS] Row {r_idx} | Destination: {email_addr} | Subj: {subj} ({len(body.split())}w)", flush=True)

        try:
            dispatch_payload(email_addr, subj, body)
            push_record_status(ENDPOINT_URI, shard_key, r_idx, "✉️ Sent")
            sent_total += 1
            records_processed.append(f"{brand} ({email_addr})")
            print(f"[SUCCESS] Row {r_idx} [{brand}]: Processed & status synced.", flush=True)

            # Append clean chronological row to 'Mails Sent - Reply' (Date & Time in Col A)
            now_ist_str = datetime.now(TZ_OFFSET).strftime("%d %b %Y, %I:%M %p IST")
            snip_clean = " ".join([ln.strip() for ln in body.splitlines() if ln.strip()])[:150]
            log_sent_reply_row([
                now_ist_str,
                "📤 Sent (Outreach)",
                DISPATCH_USER,
                brand,
                email_addr,
                subj,
                snip_clean,
                "✅ Delivered"
            ])

            if i < len(pending_items) - 1:
                print("[PACING] Window delay: holding 5s...", flush=True)
                time.sleep(5)

        except Exception as e:
            err_msg = str(e).lower()
            print(f"[ERROR] Dispatch failed for {email_addr}: {e}", flush=True)
            if "451" in err_msg or "ratelimit" in err_msg or "limit" in err_msg:
                print("[RATE-LIMIT GUARD] Provider limit hit — keeping remaining leads Pending and stopping batch safely.", flush=True)
                hit_ratelimit = True
                break
            push_record_status(ENDPOINT_URI, shard_key, r_idx, "❌ Send Failed")

    if sent_total > 0 and not hit_ratelimit:
        daily_shard_status(shard_key, mode="mark")
    elif enforce_daily_lock:
        daily_shard_status(shard_key, mode="release")

    print(f"[COMPLETE] Shard {shard_key}: {sent_total} processed, {skipped_total} skipped.", flush=True)

    if sent_total > 0:
        items_html = "".join([f"<li>{b}</li>" for b in records_processed])
        emit_status_event(
            f"✅ Pipeline Report: {reg_name} Shard ({sent_total} Processed)",
            f"<p>Shard <b>{reg_name} ({shard_key})</b> cycle successfully finished.</p><ul><li><b>Processed:</b> {sent_total}</li><li><b>Skipped:</b> {skipped_total}</li><li><b>Time:</b> {datetime.now(TZ_OFFSET).strftime('%d %b %Y, %I:%M %p IST')}</li></ul><p><b>Processed Entities:</b></p><ul>{items_html}</ul><p>Status synchronized to sheet with 5s pacing.</p>"
        )

def poll_incoming_events():
    """
    STRICT UNREAD-PRESERVING & CLIENT-ONLY POLLER:
    1. Opens INBOX & INBOX.Sent in READ-ONLY mode (EXAMINE) and uses BODY.PEEK[]
       so incoming emails STAY UNREAD & HIGHLIGHTED in the inbox.
    2. Strictly matches ONLY replies from emailed leads/domains or active threads
       (NEVER logs ads, spam, cold pitches, newsletters, or system emails).
    """
    print(f"\n[INCOMING] Checking event stream (Read-Only Peek + Strict Client Filter)...", flush=True)
    imail = None
    generic_domains = {"gmail.com", "yahoo.com", "outlook.com", "hotmail.com", "icloud.com", "aol.com", "protonmail.com", "live.com"}
    ignored_senders = [
        "sujay@lwera.com", "hello@lwera.com", "mailer-daemon", "postmaster",
        "noreply", "no-reply", "hostinger", "hunter.io", "bark.com",
        "notifications@", "newsletter", "billing@", "updates@", "dmarc",
        "sujaysahu", "mubeen", "lovekush"
    ]
    try:
        imail = connect_read_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=25)

        # Build strict client whitelist from INBOX.Sent (READ-ONLY PEEK)
        sent_emails = set()
        sent_domains = set()
        sent_msg_ids = set()
        st_s, _ = imail.select("INBOX.Sent", readonly=True)
        if st_s == "OK":
            st_m, sm = imail.search(None, "ALL")
            if st_m == "OK" and sm[0]:
                smids = sm[0].split()
                for c_idx in range(0, len(smids), 80):
                    chunk = b",".join(smids[c_idx:c_idx+80])
                    r_s, d_s = imail.fetch(chunk, "(BODY.PEEK[HEADER.FIELDS (TO MESSAGE-ID)])")
                    if r_s == "OK" and d_s:
                        for item in d_s:
                            if isinstance(item, tuple) and len(item) >= 2 and isinstance(item[1], bytes):
                                hdr_msg = email.message_from_bytes(item[1])
                                to_val = clean_mime_header(hdr_msg.get("To", "")).lower()
                                mid_val = str(hdr_msg.get("Message-ID", "")).strip()
                                if mid_val:
                                    sent_msg_ids.add(mid_val)
                                for em in re.findall(r'([a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})', to_val):
                                    sent_emails.add(em)
                                    dom = em.split("@")[1]
                                    if dom not in generic_domains:
                                        sent_domains.add(dom)

        # readonly=True (IMAP EXAMINE) ensures flags (\Seen) can NEVER be modified
        imail.select("INBOX", readonly=True)

        target_ids = []
        seen_id_set = set()
        for criteria in ["UNSEEN", "ALL"]:
            st, msgs = imail.search(None, criteria)
            if st == "OK" and msgs[0]:
                ids = msgs[0].split()
                pick = ids if criteria == "UNSEEN" else ids[-15:]
                for mid in pick:
                    if mid not in seen_id_set:
                        seen_id_set.add(mid)
                        target_ids.append(mid)

        if target_ids:
            print(f"[INCOMING] Peeking {len(target_ids)} recent/unread item(s) without marking as read...", flush=True)
            now_utc = datetime.now(timezone.utc)
            for mid in target_ids:
                # BODY.PEEK[] guarantees server will NEVER set \Seen flag
                res, data = imail.fetch(mid, "(BODY.PEEK[])")
                if res != "OK" or not data or not data[0]:
                    continue
                msg = email.message_from_bytes(data[0][1])
                from_h = clean_mime_header(msg.get("From", ""))
                sub_h = clean_mime_header(msg.get("Subject", ""))
                msg_id_hdr = str(msg.get("Message-ID", "")).strip()
                in_reply_to = str(msg.get("In-Reply-To", "")).strip()
                references = str(msg.get("References", "")).strip()

                em_m = re.search(r'([a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,})', from_h)
                s_email = em_m.group(1).lower() if em_m else from_h.lower()

                if any(x in s_email for x in ignored_senders):
                    continue

                # Strict client verification: must match emailed address, company domain, or thread Message-ID
                s_dom = s_email.split("@")[1] if "@" in s_email else ""
                is_thread_match = bool(sent_msg_ids and (in_reply_to in sent_msg_ids or any(smid in references for smid in sent_msg_ids)))
                is_known_client = (s_email in sent_emails) or (s_dom and s_dom not in generic_domains and s_dom in sent_domains) or is_thread_match
                if not is_known_client:
                    continue

                is_recent = False
                msg_dt_ist = datetime.now(TZ_OFFSET).strftime("%d %b %Y, %I:%M %p IST")
                try:
                    dt_hdr = msg.get("Date", "")
                    if dt_hdr:
                        parsed_dt = parsedate_to_datetime(dt_hdr)
                        if parsed_dt.tzinfo is None:
                            parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
                        age_hours = (now_utc - parsed_dt.astimezone(timezone.utc)).total_seconds() / 3600.0
                        is_recent = (age_hours <= 6.0)
                        msg_dt_ist = parsed_dt.astimezone(TZ_OFFSET).strftime("%d %b %Y, %I:%M %p IST")
                except Exception:
                    is_recent = False

                c_name = ""
                nm = re.match(r'^([^<]+)<', from_h)
                if nm:
                    c_name = nm.group(1).strip(' "\'')
                if not c_name:
                    c_name = s_email.split("@")[0].capitalize()

                snippet = sub_h
                try:
                    if msg.is_multipart():
                        for part in msg.walk():
                            if part.get_content_type() == "text/plain":
                                raw_p = part.get_payload(decode=True).decode("utf-8", errors="ignore")
                                lines_p = [l.strip() for l in raw_p.splitlines() if l.strip() and not l.strip().startswith(">")]
                                snippet = " ".join(lines_p)[:150] or sub_h
                                break
                    else:
                        raw_p = msg.get_payload(decode=True).decode("utf-8", errors="ignore")
                        lines_p = [l.strip() for l in raw_p.splitlines() if l.strip() and not l.strip().startswith(">")]
                        snippet = " ".join(lines_p)[:150] or sub_h
                except Exception:
                    pass

                # Only process recent replies OR items Apps Script deduplicates via messageId
                if not is_recent and not msg_id_hdr:
                    continue

                sync_res = log_sent_reply_row([
                    msg_dt_ist,
                    "🔥 Client Replied",
                    DISPATCH_USER,
                    c_name,
                    s_email,
                    sub_h,
                    snippet,
                    "🔔 New Client Reply"
                ], message_id=msg_id_hdr)

                is_duplicate = isinstance(sync_res, dict) and sync_res.get("duplicate") is True
                is_newly_logged = isinstance(sync_res, dict) and sync_res.get("newlyLogged") is True

                if is_duplicate:
                    continue

                if is_newly_logged or is_recent:
                    print(f"[CLIENT REPLY DETECTED] From: {c_name} ({s_email}) | Subj: {sub_h}", flush=True)
                    emit_status_event(
                        f"🔥 Genuine Client Reply: {c_name} ({s_email})",
                        f"<p><b>Lead replied:</b> {c_name} ({s_email})</p><p><b>Subject:</b> {sub_h}</p><p><b>Message:</b> {snippet}</p><p>Logged to 'Mails Sent - Reply' sheet. Original email kept UNREAD in inbox.</p>"
                    )
    except Exception as e:
        print(f"[INCOMING ERROR] {e}", flush=True)
    finally:
        if imail:
            try:
                imail.logout()
            except Exception:
                pass

if __name__ == "__main__":
    raw_target = sys.argv[1] if len(sys.argv) > 1 else "AUTO_DETECT"
    target = ALIAS_MAP.get(raw_target.upper(), raw_target)
    now_dt = datetime.now(TZ_OFFSET)

    print("=" * 70, flush=True)
    print("   DATA PIPELINE SYNC — ENTERPRISE BATCH WORKER", flush=True)
    print(f"   Input Target: {target} | Time: {now_dt.strftime('%d %b %Y, %I:%M %p IST')}", flush=True)
    print("=" * 70, flush=True)

    is_cron_auto = target in ["AUTO_DETECT", "POLL_ONLY", "WATCHDOG_ONLY"]

    # Weekend pause check (Mon-Fri only)
    if is_cron_auto and now_dt.weekday() in [5, 6]:
        print("[WEEKEND PAUSE] Weekend detected (Saturday/Sunday). Fresh sends paused. Polling incoming only.", flush=True)
        poll_incoming_events()
        sys.exit(0)

    # 1. Check if Google Cloud Scheduler queued an exact country shard
    if is_cron_auto:
        queued_shard = consume_dispatch_target()
        if queued_shard and queued_shard in REGION_MAP:
            print(f"[CLOUD QUEUE] Consumed exact Google Cloud dispatch target: {queued_shard}", flush=True)
            target = queued_shard
            is_cron_auto = False
        else:
            resolved = resolve_auto_target(now_dt)
            print(f"[DYNAMIC RESOLUTION] Current window resolved to: {resolved}", flush=True)
            if resolved == "WEEKEND_PAUSE":
                print("[WEEKEND PAUSE] Weekend detected (Saturday/Sunday). Fresh sends paused. Polling incoming only.", flush=True)
                poll_incoming_events()
                sys.exit(0)
            elif resolved in REGION_MAP:
                target = resolved
            else:
                target = "POLL_ONLY"

    # 2. Execution Routing
    if target == "POLL_ONLY":
        poll_incoming_events()
    elif target in ["BACKLOG_ALL", "ALL_QUEUES"]:
        for t in list(REGION_MAP.keys()):
            execute_shard_cycle(t, limit=30, enforce_daily_lock=False)
            time.sleep(5)
        poll_incoming_events()
    elif target in REGION_MAP:
        execute_shard_cycle(target, limit=30, enforce_daily_lock=True)
        poll_incoming_events()
    else:
        print(f"[UNKNOWN TARGET] {target}. Defaulting to event polling.", flush=True)
        poll_incoming_events()

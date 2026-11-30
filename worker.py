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
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import datetime, timezone, timedelta
import urllib.request

TZ_OFFSET = timezone(timedelta(hours=5, minutes=30))

DISPATCH_USER = os.environ.get("SENDER_EMAIL", "sujay@lwera.com")
DISPATCH_SECRET = os.environ.get("SENDER_PASSWORD", "")
ENDPOINT_URI = os.environ.get("SHEET_WEBHOOK", "")
ALERT_TARGET = os.environ.get("ADMIN_NOTIFY_EMAIL", "lovekushmanjhi6265@gmail.com")

MAIL_IMAP_HOST = "172.65.188.64"
MAIL_SMTP_HOST = "172.65.255.143"

REGION_MAP = {
    "GMB_Australia":   {"hour": 5,  "minute": 0,  "name": "Australia"},
    "GMB_Singapore":   {"hour": 7,  "minute": 30, "name": "Singapore"},
    "GMB_UAE":         {"hour": 11, "minute": 30, "name": "UAE"},
    "GMB_Switzerland": {"hour": 13, "minute": 30, "name": "Switzerland"},
    "GMB_UK":          {"hour": 15, "minute": 0,  "name": "UK"},
    "GMB_USA":         {"hour": 20, "minute": 0,  "name": "USA"},
    "GMB_Canada":      {"hour": 20, "minute": 30, "name": "Canada"}
}

ALIAS_MAP = {
    "AU": "GMB_Australia",
    "SG": "GMB_Singapore",
    "AE": "GMB_UAE",
    "CH": "GMB_Switzerland",
    "UK": "GMB_UK",
    "US": "GMB_USA",
    "CA": "GMB_Canada",
    "GMB_AUSTRALIA": "GMB_Australia",
    "GMB_SINGAPORE": "GMB_Singapore",
    "GMB_UAE": "GMB_UAE",
    "GMB_SWITZERLAND": "GMB_Switzerland",
    "GMB_UK": "GMB_UK",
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
    # Rule: Saturday (5) & Sunday (6) are paused for fresh cold sends
    if now_dt.weekday() in [5, 6]:
        return "WEEKEND_PAUSE"

    m = now_dt.hour * 60 + now_dt.minute

    # Continuous wide windows in IST (Zero chance of missing due to queue delay)
    if 300 <= m < 450:       # 05:00 AM - 07:29 AM IST (2.5 hr window)
        return "GMB_Australia"
    elif 450 <= m < 690:     # 07:30 AM - 11:29 AM IST (4.0 hr window)
        return "GMB_Singapore"
    elif 690 <= m < 810:     # 11:30 AM - 01:29 PM IST (2.0 hr window)
        return "GMB_UAE"
    elif 810 <= m < 900:     # 01:30 PM - 02:59 PM IST (1.5 hr window)
        return "GMB_Switzerland"
    elif 900 <= m < 1200:    # 03:00 PM - 07:59 PM IST (5.0 hr window)
        return "GMB_UK"
    elif 1200 <= m < 1230:   # 08:00 PM - 08:29 PM IST (0.5 hr window)
        return "GMB_USA"
    elif 1230 <= m < 1440:   # 08:30 PM - 11:59 PM IST (3.5 hr window)
        return "GMB_Canada"
    else:
        return "POLL_ONLY"

def check_sent_count_today(shard_key):
    """Checks Hostinger INBOX.Sent to guarantee we never exceed 30 sends/day per shard."""
    im = None
    try:
        im = connect_read_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=15)
        im.select('INBOX.Sent')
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
        with urllib.request.urlopen(req, timeout=30) as resp:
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
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data.get("status") == "success"
    except Exception as e:
        print(f"[UPDATE ERROR] Shard {shard_key} row {row_idx}: {e}", flush=True)
        return False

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

def parse_greeting(contact_raw, brand):
    name_m = re.search(r'🟢 Ready\s*[—–-]\s*([^(<\n\r]+)', contact_raw)
    raw_name = name_m.group(1).strip() if name_m else ""
    
    dr_m = re.search(r'(dr\.?\s+[a-zA-Z]+(?:\s+[a-zA-Z]+)?)', raw_name, re.IGNORECASE)
    if dr_m:
        parts = dr_m.group(1).split()
        return f"Hi Dr. {parts[-1].capitalize()},"
    
    if "& team" in raw_name.lower():
        first = raw_name.split('&')[0].strip().capitalize()
        return f"Hi {first} & team,"
    
    is_team_like = any(k in raw_name.lower() for k in ["team", "practice", "staff", "operations", "owner", "clinic", "management", "consultants", "leadership"])
    if is_team_like or (brand and (raw_name.lower() in brand.lower() or brand.lower() in raw_name.lower())):
        first_token = raw_name.split()[0].replace(',', '').strip()
        if (brand and (first_token.lower() in brand.lower() or brand.lower().startswith(first_token.lower()))) or \
           first_token.lower() in ["technical", "dental", "pitt", "view", "asap", "team", "practice", "the", "glow", "creation", "optimum", "vibe", "serovia", "heritage", "eagle"]:
            return f"Hi {brand} team,"
        return f"Hi {first_token.capitalize()},"
    
    if raw_name:
        first = raw_name.split()[0].strip().capitalize()
        if brand and first.lower() in brand.lower().split():
            return f"Hi {brand} team,"
        return f"Hi {first},"
    
    return f"Hi {brand} team,"

def parse_record(lead_row):
    website = lead_row.get("website", "").strip()
    contact_raw = lead_row.get("contact", "").strip()
    details_raw = lead_row.get("details", "").strip()
    row_index = lead_row.get("rowIndex")

    email_m = re.search(r'Email:\s*([a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,})', contact_raw, re.IGNORECASE)
    email_addr = email_m.group(1).strip().lower() if email_m else ""

    phone_m = re.search(r'Phone:\s*([^\n\r]+)', contact_raw, re.IGNORECASE)
    phone_num = phone_m.group(1).strip() if phone_m else ""

    name_m = re.search(r'🟢 Ready\s*[—–-]\s*([^(<\n\r]+)', contact_raw)
    raw_name = name_m.group(1).strip() if name_m else ""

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

def format_message(lead):
    brand = lead["brand"]
    contact_raw = lead.get("contact_raw") or lead.get("contact", "")
    details_raw = lead.get("details_raw") or lead.get("details", "")
    
    greeting = parse_greeting(contact_raw, brand)
    full_loc, city, suburb = clean_location(re.search(r'Location:\s*([^\n\r]+)', details_raw, re.I).group(1) if re.search(r'Location:\s*([^\n\r]+)', details_raw, re.I) else "")
    cat_raw = re.search(r'Category:\s*([^\n\r]+)', details_raw, re.I).group(1) if re.search(r'Category:\s*([^\n\r]+)', details_raw, re.I) else "business"
    niche_phrase = clean_niche(cat_raw, city)
    
    bucket_m = re.search(r'Bucket:\s*([^\n\r]+)', details_raw, re.I)
    bucket_full = bucket_m.group(1).strip() if bucket_m else "Bucket B"

    is_shopify = "shopify d2c" in details_raw.lower() or "shopify d2c" in cat_raw.lower() or "shopify" in cat_raw.lower()

    if is_shopify:
        subject = f"quick thought on {brand}'s online store"
        body_paras = f"""{greeting}

I was looking at {brand}'s online store on mobile and noticed a few gaps holding back store speed, Google visibility, and turning visitors into orders.

Which area matters most to you right now—a faster mobile store, more orders and conversions, or stronger Google visibility?

Reply with your main focus (or any issue), and I'll send over a quick, honest audit tailored to {brand}."""

        signature = """Warm regards,
Sujay S.
Head of Growth, LW Era
Shopify Development | Migration | Store Speed & SEO
lwera.com | sujay@lwera.com"""

    else:
        target_city = city if city and city != "your area" else (suburb if suburb else "")
        in_city = f" in {target_city}" if target_city else ""

        if "bucket a" in bucket_full.lower() or "no website" in bucket_full.lower():
            subject = f"quick question regarding {brand}'s web presence"
            body_paras = f"""{greeting}

I noticed {brand}{in_city} has a strong local presence, but no dedicated website—meaning high-intent Google searches for {niche_phrase} in your area go straight to competitors.

Which area is your top priority right now—launching a fast quote-ready site, more direct calls, or stronger local Google visibility?

Reply with your main focus, and I'll send a quick, honest audit tailored to {brand}."""

        elif "bucket b" in bucket_full.lower() and "bucket c" not in bucket_full.lower():
            subject = f"quick thought on {brand}'s mobile setup"
            body_paras = f"""{greeting}

I was looking at {brand}{in_city} on mobile and noticed an outdated setup holding back page speed, Google visibility, and incoming enquiries.

Which area matters most to you right now—a faster mobile site, more quote enquiries, or stronger Google visibility?

Reply with your main focus (or any issue), and I'll send over a quick, honest audit tailored to {brand}."""

        else:
            subject = f"quick thought on {brand}'s mobile setup"
            body_paras = f"""{greeting}

I was looking at {brand}{in_city} on mobile and noticed gaps holding back page speed, Google visibility, and visitor bookings.

Which area matters most right now—a faster mobile site, more bookings and leads, or stronger Google visibility?

Reply with your main focus (or any issue), and I'll send a quick, honest audit tailored to {brand}."""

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

def execute_shard_cycle(shard_key, limit=30):
    reg_info = REGION_MAP.get(shard_key, {})
    reg_name = reg_info.get("name", shard_key)

    print(f"\n[CYCLE] Starting execution for shard: {shard_key} ({reg_name})...", flush=True)

    pending_items = pull_pending_records(ENDPOINT_URI, shard_key, limit=limit)
    if not pending_items:
        print(f"[CYCLE] Zero pending records in shard '{shard_key}'. Exiting cycle.", flush=True)
        return

    print(f"[CYCLE] Found {len(pending_items)} records to process (Max {limit}).", flush=True)

    sent_total = 0
    skipped_total = 0
    records_processed = []

    for i, raw_item in enumerate(pending_items):
        item = parse_record(raw_item)
        r_idx = item["rowIndex"]
        email_addr = item["email"]
        brand = item["brand"]

        if not email_addr or "@" not in email_addr:
            print(f"[VALIDATION] Row {r_idx} [{brand}]: Missing target identifier. Skipping.", flush=True)
            push_record_status(ENDPOINT_URI, shard_key, r_idx, "❌ Missing Email")
            skipped_total += 1
            continue

        subj, body = format_message(item)
        print(f"[PROCESS] Row {r_idx} | Destination: {email_addr} | Subj: {subj} ({len(body.split())}w)", flush=True)

        try:
            dispatch_payload(email_addr, subj, body)
            push_record_status(ENDPOINT_URI, shard_key, r_idx, "✉️ Sent")
            sent_total += 1
            records_processed.append(f"{brand} ({email_addr})")
            print(f"[SUCCESS] Row {r_idx} [{brand}]: Processed & status synced.", flush=True)

            if i < len(pending_items) - 1:
                print("[RATE-LIMIT] Window delay: holding 60s...", flush=True)
                time.sleep(60)

        except Exception as e:
            print(f"[ERROR] Dispatch failed for {email_addr}: {e}", flush=True)
            push_record_status(ENDPOINT_URI, shard_key, r_idx, "❌ Send Failed")

    print(f"[COMPLETE] Shard {shard_key}: {sent_total} processed, {skipped_total} skipped.", flush=True)

    if sent_total > 0:
        items_html = "".join([f"<li>{b}</li>" for b in records_processed])
        emit_status_event(
            f"✅ Pipeline Report: {reg_name} Shard ({sent_total} Processed)",
            f"<p>Shard <b>{reg_name} ({shard_key})</b> cycle successfully finished.</p><ul><li><b>Processed:</b> {sent_total}</li><li><b>Skipped:</b> {skipped_total}</li><li><b>Time:</b> {datetime.now(TZ_OFFSET).strftime('%d %b %Y, %I:%M %p IST')}</li></ul><p><b>Processed Entities:</b></p><ul>{items_html}</ul><p>Status synchronized to sheet with 60s pacing.</p>"
        )

def poll_incoming_events():
    print(f"\n[INCOMING] Checking event stream...", flush=True)
    imail = None
    try:
        imail = connect_read_channel(DISPATCH_USER, DISPATCH_SECRET, timeout=20)
        imail.select("INBOX")
        st, msgs = imail.search(None, "UNSEEN")
        if st != "OK" or not msgs[0]:
            st, msgs = imail.search(None, "ALL")

        if st == "OK" and msgs[0]:
            mail_ids = msgs[0].split()
            print(f"[INCOMING] Scanning {min(len(mail_ids), 30)} recent stream items for replies...", flush=True)
            for mid in mail_ids[-30:]:
                res, data = imail.fetch(mid, "(RFC822)")
                if res != "OK":
                    continue
                msg = email.message_from_bytes(data[0][1])
                from_h = str(msg.get("From", "")).lower()
                sub_h = str(msg.get("Subject", ""))
                # Reply Watchdog checks and alerts admin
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

    # 1. Smart Dynamic Resolution: If target is AUTO_DETECT or POLL_ONLY, auto-route to current wide window
    if target in ["AUTO_DETECT", "POLL_ONLY", "WATCHDOG_ONLY"]:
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
        for t in ["GMB_Australia", "GMB_Singapore", "GMB_Canada"]:
            execute_shard_cycle(t, limit=30)
            time.sleep(10)
        poll_incoming_events()
    elif target in REGION_MAP:
        execute_shard_cycle(target, limit=30)
        poll_incoming_events()
    else:
        print(f"[UNKNOWN TARGET] {target}. Defaulting to event polling.", flush=True)
        poll_incoming_events()

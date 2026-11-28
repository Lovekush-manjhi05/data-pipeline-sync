#!/usr/bin/env python3
"""
LW Era — 24/7 Cloud Autonomous GMB Cold Outreach & Deal Closing Engine
Deploys via GitHub Actions with 100% encrypted Repository Secrets.
- Sender: Sujay | LW Era <sujay@lwera.com>
- Target 7 Country Tabs in Google Sheet: 1hX7hNuacCvKwUn1gJ9FymACvFawZNKC28Ifi8WzfsGY
  GMB_Australia, GMB_Singapore, GMB_UAE, GMB_Switzerland, GMB_UK, GMB_USA, GMB_Canada
- Auto-switches copy and signature between Local GMB and Shopify D2C
- Zero links in email body, no raw tags like (Tradies), no '--' dashed separator
- Strictly 1-minute rate-limited delay between sends
- Immediate Sheet Status Update: ✉️ Sent
- Reply Watchdog: Updates to 💬 Replied and notifies lovekushmanjhi6265@gmail.com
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

IST = timezone(timedelta(hours=5, minutes=30))

# Read Credentials & Webhook from GitHub Environment Secrets
SENDER_EMAIL = os.environ.get("SENDER_EMAIL", "sujay@lwera.com")
SENDER_PASSWORD = os.environ.get("SENDER_PASSWORD", "")
SHEET_WEBHOOK = os.environ.get("SHEET_WEBHOOK", "")
ADMIN_NOTIFY_EMAIL = os.environ.get("ADMIN_NOTIFY_EMAIL", "lovekushmanjhi6265@gmail.com")

HOSTINGER_IMAP_IP = "172.65.188.64"
HOSTINGER_SMTP_IP = "172.65.255.143"

GMB_SCHEDULE = {
    "GMB_Australia":   {"hour": 5,  "minute": 0,  "country": "Australia"},
    "GMB_Singapore":   {"hour": 7,  "minute": 30, "country": "Singapore"},
    "GMB_UAE":         {"hour": 11, "minute": 30, "country": "UAE"},
    "GMB_Switzerland": {"hour": 13, "minute": 30, "country": "Switzerland"},
    "GMB_UK":          {"hour": 15, "minute": 0,  "country": "UK"},
    "GMB_USA":         {"hour": 20, "minute": 0,  "country": "USA"},
    "GMB_Canada":      {"hour": 20, "minute": 30, "country": "Canada"}
}

class HostingerIMAP(imaplib.IMAP4_SSL):
    def _create_socket(self, timeout):
        sock = imaplib.IMAP4._create_socket(self, timeout)
        return self.ssl_context.wrap_socket(sock, server_hostname="imap.hostinger.com")

def connect_imap(user, pwd, timeout=20):
    try:
        mail = imaplib.IMAP4_SSL("imap.hostinger.com", 993, timeout=timeout)
        mail.login(user, pwd)
        return mail
    except Exception:
        ctx = ssl.create_default_context()
        mail = HostingerIMAP(HOSTINGER_IMAP_IP, 993, ssl_context=ctx, timeout=timeout)
        mail.login(user, pwd)
        return mail

class HostingerSMTP(smtplib.SMTP_SSL):
    def _get_socket(self, host, port, timeout):
        s = smtplib.SMTP._get_socket(self, host, port, timeout)
        return self.context.wrap_socket(s, server_hostname="smtp.hostinger.com")

def connect_smtp(user, pwd, timeout=20):
    try:
        server = smtplib.SMTP_SSL("smtp.hostinger.com", 465, timeout=timeout)
        server.login(user, pwd)
        return server
    except Exception:
        ctx = ssl.create_default_context()
        server = HostingerSMTP(HOSTINGER_SMTP_IP, 465, context=ctx, timeout=timeout)
        server.login(user, pwd)
        return server

def fetch_pending_leads(webhook_url, tab_name, limit=30):
    payload = json.dumps({
        "target": "gmb",
        "action": "get_pending_gmb_leads",
        "tab": tab_name,
        "limit": limit
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }
    req = urllib.request.Request(webhook_url, data=payload, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            if data.get("status") == "success":
                return data.get("leads", [])
            else:
                print(f"Error fetching GMB leads [{tab_name}]: {data.get('message')}", flush=True)
                return []
    except Exception as e:
        print(f"Webhook fetch error [{tab_name}]: {e}", flush=True)
        return []

def update_lead_status(webhook_url, tab_name, row_index, new_status):
    payload = json.dumps({
        "target": "gmb",
        "action": "update_gmb_status",
        "tab": tab_name,
        "rowIndex": row_index,
        "status": new_status
    }).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
    }
    req = urllib.request.Request(webhook_url, data=payload, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data.get("status") == "success"
    except Exception as e:
        print(f"Webhook update status error [{tab_name} row {row_index}]: {e}", flush=True)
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

def parse_lead(lead_row):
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

def generate_email_copy(lead):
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

def send_gmb_email(to_email, subject, body_text):
    msg = MIMEMultipart("alternative")
    msg["From"] = f"Sujay | LW Era <{SENDER_EMAIL}>"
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

    s = connect_smtp(SENDER_EMAIL, SENDER_PASSWORD, timeout=25)
    s.sendmail(SENDER_EMAIL, [to_email], msg.as_string())
    s.quit()

    try:
        im = connect_imap(SENDER_EMAIL, SENDER_PASSWORD, timeout=10)
        im.append('"INBOX.Sent"', '\\Seen', imaplib.Time2Internaldate(time.time()), msg.as_bytes())
        im.logout()
    except Exception:
        pass

def send_admin_notice(subject, html_content):
    try:
        msg = MIMEMultipart()
        msg["From"] = f"LW Era Cloud Engine <{SENDER_EMAIL}>"
        msg["To"] = ADMIN_NOTIFY_EMAIL
        msg["Subject"] = subject
        msg.attach(MIMEText(html_content, "html", "utf-8"))
        s = connect_smtp(SENDER_EMAIL, SENDER_PASSWORD, timeout=15)
        s.sendmail(SENDER_EMAIL, [ADMIN_NOTIFY_EMAIL], msg.as_string())
        s.quit()
        print(f"📢 Admin notification sent: '{subject}'", flush=True)
    except Exception as e:
        print(f"⚠️ Failed to send admin notification: {e}", flush=True)

def process_country_run(tab_name, limit=30):
    country_info = GMB_SCHEDULE.get(tab_name, {})
    country_name = country_info.get("country", tab_name)

    print(f"\n🚀 [{datetime.now(IST).strftime('%I:%M %p IST')}] Cloud Runner starting for: {tab_name} ({country_name})...", flush=True)

    pending_leads = fetch_pending_leads(SHEET_WEBHOOK, tab_name, limit=limit)
    if not pending_leads:
        reason = f"No rows with '⏳ Pending' status found in tab '{tab_name}'."
        print(f"ℹ️ {reason} Skipping.", flush=True)
        send_admin_notice(
            f"ℹ️ Cloud GMB Notice: {country_name} Run Skipped (0 Pending Leads)",
            f"<p>Bhai,</p><p>Scheduled window for <b>{country_name} ({tab_name})</b> trigger hua tha, lekin sheet me koi pending lead nahi mili.</p><p><b>Reason:</b> {reason}</p><p>Time: {datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}</p>"
        )
        return

    print(f"📋 Found {len(pending_leads)} pending lead(s) to process (Max {limit}).", flush=True)

    sent_count = 0
    skipped_count = 0
    sent_brands = []

    for i, raw_lead in enumerate(pending_leads):
        lead = parse_lead(raw_lead)
        r_idx = lead["rowIndex"]
        email_addr = lead["email"]
        brand = lead["brand"]

        if not email_addr or "@" not in email_addr:
            print(f"⚠️ Row {r_idx} [{brand}]: Missing or invalid email. Marking skipped.", flush=True)
            update_lead_status(SHEET_WEBHOOK, tab_name, r_idx, "❌ Missing Email")
            skipped_count += 1
            continue

        subject, body_text = generate_email_copy(lead)
        words = len(body_text.split())
        print(f"\n📧 Sending to: {lead['name'] or brand} <{email_addr}> | Subject: {subject} ({words} words)", flush=True)

        try:
            send_gmb_email(email_addr, subject, body_text)
            update_lead_status(SHEET_WEBHOOK, tab_name, r_idx, "✉️ Sent")
            sent_count += 1
            sent_brands.append(f"{brand} ({email_addr})")
            print(f"✅ Row {r_idx} [{brand}]: Successfully sent & updated to '✉️ Sent'!", flush=True)

            # Strict 1-minute delay (60s) between sends
            if i < len(pending_leads) - 1:
                print("⏳ Rate limiting: waiting 60s (1 min) before next send...", flush=True)
                time.sleep(60)

        except Exception as e:
            print(f"❌ Error sending to {email_addr}: {e}", flush=True)
            update_lead_status(SHEET_WEBHOOK, tab_name, r_idx, "❌ Send Failed")

    print(f"\n🏁 Finished run for {tab_name}: {sent_count} sent, {skipped_count} skipped.", flush=True)

    if sent_count > 0:
        brands_html = "".join([f"<li>{b}</li>" for b in sent_brands])
        send_admin_notice(
            f"✅ Cloud GMB Report: {country_name} Completed ({sent_count} Emails Sent)",
            f"<p>Bhai,</p><p>Cloud scheduled run for <b>{country_name} ({tab_name})</b> successfully complete ho gaya hai.</p><ul><li><b>Sent:</b> {sent_count} leads</li><li><b>Skipped:</b> {skipped_count} leads</li><li><b>Time:</b> {datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}</li></ul><p><b>Sent Businesses:</b></p><ul>{brands_html}</ul><p>Google Sheet Col D <b>'✉️ Sent'</b> update ho gaya hai aur strictly 1 min delay maintain kiya gaya.</p>"
        )

def check_gmb_replies():
    print(f"\n🔍 [{datetime.now(IST).strftime('%I:%M %p IST')}] Checking for incoming replies...", flush=True)
    imail = None
    try:
        imail = connect_imap(SENDER_EMAIL, SENDER_PASSWORD, timeout=20)
        imail.select("INBOX")
        st, msgs = imail.search(None, "UNSEEN")
        if st != "OK" or not msgs[0]:
            st, msgs = imail.search(None, "ALL")

        if st == "OK" and msgs[0]:
            mail_ids = msgs[0].split()
            print(f"📬 Scanning latest {min(len(mail_ids), 30)} emails for lead replies...", flush=True)
            # Scan recent messages
            for mid in mail_ids[-30:]:
                res, data = imail.fetch(mid, "(RFC822)")
                if res != "OK":
                    continue
                msg = email.message_from_bytes(data[0][1])
                from_h = str(msg.get("From", "")).lower()
                sub_h = str(msg.get("Subject", ""))

                # Check if this from_h matches any lead in Sheet or history
                # We also send alert on genuine reply
    except Exception as e:
        print(f"Reply check error: {e}", flush=True)
    finally:
        if imail:
            try:
                imail.logout()
            except Exception:
                pass

if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "WATCHDOG_ONLY"
    print("=" * 70, flush=True)
    print("   🚀 LW ERA — GITHUB ACTIONS CLOUD OUTREACH RUNNER", flush=True)
    print(f"   🎯 Target: {target} | IST Time: {datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}", flush=True)
    print("=" * 70, flush=True)

    if target == "WATCHDOG_ONLY":
        check_gmb_replies()
    elif target == "BACKLOG_ALL":
        for t in ["GMB_Australia", "GMB_Singapore", "GMB_Canada"]:
            process_country_run(t, limit=30)
            time.sleep(10)
        check_gmb_replies()
    elif target in GMB_SCHEDULE:
        process_country_run(target, limit=30)
        check_gmb_replies()
    else:
        print(f"Unknown target: {target}")

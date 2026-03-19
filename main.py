"""
========================================================
  REsimpli Dispo Pipeline Agent — Railway Server
  Powered by Claude AI (Anthropic)
========================================================
  HOW IT WORKS:
    1. REsimpli sends lead data to this server via webhook
    2. Server stores all leads in memory (persists while running)
    3. Every Monday at 7am it auto-generates a PDF report
    4. Report is emailed to you via Gmail

  ENVIRONMENT VARIABLES (set in Railway dashboard):
    ANTHROPIC_API_KEY   = your Anthropic key
    GMAIL_USER          = your Gmail address
    GMAIL_PASSWORD      = your Gmail app password
    REPORT_EMAIL        = email to send report to
    WEBHOOK_SECRET      = any random string to secure your endpoint
========================================================
"""

import os
import json
import urllib.request
import urllib.parse
import smtplib
import threading
import time
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email.mime.text import MIMEText
from email import encoders
from http.server import HTTPServer, BaseHTTPRequestHandler

# ── ReportLab ─────────────────────────────────────────
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.lib.enums import TA_CENTER
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer,
    Table, TableStyle, HRFlowable
)

# ── Config from environment ────────────────────────────
ANTHROPIC_KEY    = os.getenv("ANTHROPIC_API_KEY", "")
GMAIL_USER       = os.getenv("GMAIL_USER", "")
GMAIL_PASSWORD   = os.getenv("GMAIL_PASSWORD", "")
REPORT_EMAIL     = os.getenv("REPORT_EMAIL", GMAIL_USER)
WEBHOOK_SECRET   = os.getenv("WEBHOOK_SECRET", "mysecret")
PORT             = int(os.getenv("PORT", 8080))
STUCK_DAYS       = 7

# ── In-memory lead store ───────────────────────────────
# Key = lead id (or address if no id), Value = lead dict
LEADS = {}
LEADS_LOCK = threading.Lock()

# ── Colors ─────────────────────────────────────────────
C_DARK   = colors.HexColor("#0F172A")
C_ACCENT = colors.HexColor("#6366F1")
C_GREEN  = colors.HexColor("#10B981")
C_RED    = colors.HexColor("#EF4444")
C_BG     = colors.HexColor("#F1F5F9")
C_MID    = colors.HexColor("#475569")
C_WHITE  = colors.white


# ══════════════════════════════════════════════════════
#  WEBHOOK SERVER — Receives data from REsimpli 24/7
# ══════════════════════════════════════════════════════

class WebhookHandler(BaseHTTPRequestHandler):

    def log_message(self, format, *args):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {format % args}")

    def do_GET(self):
        """Health check endpoint — Railway uses this to confirm server is alive."""
        if self.path == "/health":
            self._respond(200, {"status": "ok", "leads": len(LEADS)})
        elif self.path == "/leads":
            with LEADS_LOCK:
                self._respond(200, {"count": len(LEADS), "leads": list(LEADS.values())})
        elif self.path == "/report":
            # Manual trigger — generate report now
            print("[MANUAL] Report triggered via GET /report")
            threading.Thread(target=run_full_report).start()
            self._respond(200, {"status": "report generating, check your email shortly"})
        else:
            self._respond(404, {"error": "not found"})

    def do_POST(self):
        """Receive lead data from REsimpli webhook."""
        # Verify secret token in URL: /webhook?secret=YOUR_SECRET
        parsed = urllib.parse.urlparse(self.path)
        params = urllib.parse.parse_qs(parsed.query)
        secret = params.get("secret", [""])[0]

        if secret != WEBHOOK_SECRET:
            self._respond(401, {"error": "unauthorized"})
            return

        # Read body
        length = int(self.headers.get("Content-Length", 0))
        body   = self.rfile.read(length)

        try:
            payload = json.loads(body)
        except Exception:
            self._respond(400, {"error": "invalid json"})
            return

        # Store the lead
        lead = parse_resimpli_payload(payload)
        lead_id = lead.get("id") or lead.get("propertyAddress") or str(datetime.now().timestamp())

        with LEADS_LOCK:
            LEADS[lead_id] = lead

        print(f"[LEAD] Stored: {lead.get('leadName')} | {lead.get('stage')} | {lead.get('propertyAddress')}")
        self._respond(200, {"status": "received", "id": lead_id})

    def _respond(self, code, data):
        body = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", len(body))
        self.end_headers()
        self.wfile.write(body)


def parse_resimpli_payload(payload):
    """
    Normalize REsimpli webhook payload into our standard lead format.
    REsimpli may send data in different shapes — we handle both flat
    and nested formats here.
    """
    # Try to extract from nested 'lead' or 'data' key first
    data = payload.get("lead") or payload.get("data") or payload

    def get(*keys):
        for k in keys:
            v = data.get(k)
            if v is not None:
                return str(v).strip()
        return ""

    # Parse updated date
    updated_str = get("updatedAt", "updated_at", "lastUpdated", "date")
    try:
        updated_dt  = datetime.fromisoformat(updated_str[:19])
    except Exception:
        updated_dt  = datetime.now()

    return {
        "id":                 get("id", "_id", "leadId"),
        "leadName":           get("leadName", "name", "firstName") + (" " + get("lastName") if get("lastName") else ""),
        "stage":              get("stage", "pipelineStage", "status", "leadStage"),
        "assignedTo":         get("assignedTo", "assigned_to", "assignedAgent"),
        "leadManager":        get("leadManager", "lead_manager", "manager"),
        "acquisitionManager": get("acquisitionManager", "acquisition_manager", "acqManager"),
        "source":             get("source", "leadSource", "lead_source"),
        "propertyAddress":    get("propertyAddress", "property_address", "address"),
        "soldFor":            get("soldFor", "sold_for", "salePrice", "soldPrice"),
        "underContractFor":   get("underContractFor", "under_contract_for", "contractPrice"),
        "updatedAt":          updated_dt.isoformat(),
        "_receivedAt":        datetime.now().isoformat(),
    }


# ══════════════════════════════════════════════════════
#  PIPELINE ANALYSIS
# ══════════════════════════════════════════════════════

def process_pipeline():
    with LEADS_LOCK:
        leads = list(LEADS.values())

    today        = datetime.now()
    stage_counts = {}
    stuck_deals  = []
    closing_soon = []
    closed_deals = []

    for lead in leads:
        stage = lead.get("stage") or "Unknown"
        stage_counts[stage] = stage_counts.get(stage, 0) + 1

        try:
            updated_dt    = datetime.fromisoformat(lead["updatedAt"][:19])
            days_in_stage = (today - updated_dt).days
        except Exception:
            days_in_stage = 0

        lead["_days"] = days_in_stage

        if stage in ("Closed / Won", "Closed", "Won"):
            closed_deals.append(lead)

        elif stage not in ("Dead", "Closed / Won", "Closed", "Won"):
            if days_in_stage >= STUCK_DAYS:
                stuck_deals.append(lead)
            if stage in ("Under Contract", "Due Diligence", "Offer Accepted", "Pending"):
                closing_soon.append(lead)

    # Build summary text for Claude
    lines = [
        f"Dispo Pipeline Report — {today.strftime('%B %d, %Y')}",
        f"Total leads in system: {len(leads)}",
        "",
        "STAGE BREAKDOWN:",
    ]
    for s, c in sorted(stage_counts.items()):
        lines.append(f"  {s}: {c}")

    lines += ["", f"STUCK DEALS ({len(stuck_deals)} total, 7+ days):"]
    for d in stuck_deals:
        lines.append(
            f"  - {d['leadName']} | {d['propertyAddress']} | {d['stage']} | "
            f"{d['_days']} days | Assigned: {d['assignedTo']} | "
            f"Lead Mgr: {d['leadManager']} | Acq Mgr: {d['acquisitionManager']}"
        )

    lines += ["", f"CLOSING SOON ({len(closing_soon)}):"]
    for d in closing_soon:
        lines.append(
            f"  - {d['leadName']} | {d['propertyAddress']} | {d['stage']} | "
            f"Under Contract: {d['underContractFor']} | Sold For: {d['soldFor']}"
        )

    lines += ["", f"CLOSED THIS WEEK ({len(closed_deals)}):"]
    for d in closed_deals:
        lines.append(f"  - {d['leadName']} | {d['propertyAddress']} | Sold: {d['soldFor']}")

    return {
        "leads":        leads,
        "stage_counts": stage_counts,
        "stuck_deals":  stuck_deals,
        "closing_soon": closing_soon,
        "closed_deals": closed_deals,
        "summary_text": "\n".join(lines),
        "total":        len(leads),
        "date":         today.strftime("%B %d, %Y"),
    }


# ══════════════════════════════════════════════════════
#  CLAUDE AI RECOMMENDATIONS
# ══════════════════════════════════════════════════════

def get_ai_recommendations(summary: str) -> str:
    if not ANTHROPIC_KEY:
        return "Set ANTHROPIC_API_KEY in Railway environment variables to enable AI recommendations."

    payload = json.dumps({
        "model":      "claude-sonnet-4-20250514",
        "max_tokens": 1000,
        "messages": [{
            "role":    "user",
            "content": f"""You are a real estate disposition analyst for a wholesale company.

Analyze this weekly pipeline data and provide:
1. THREE specific action items to move stuck deals forward (name the leads)
2. ONE risk alert — biggest deal at risk this week and why
3. ONE win to highlight from this week
4. ONE recommendation for the acquisition or lead manager based on the data

Be direct, specific, use actual names and addresses from the data.
Keep each point to 2 sentences max.

PIPELINE DATA:
{summary}
"""
        }]
    }).encode()

    req = urllib.request.Request(
        "https://api.anthropic.com/v1/messages",
        data=payload,
        headers={
            "x-api-key":         ANTHROPIC_KEY,
            "anthropic-version": "2023-06-01",
            "content-type":      "application/json",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            result = json.loads(resp.read())
            return result["content"][0]["text"]
    except Exception as e:
        return f"AI recommendations unavailable: {e}"


# ══════════════════════════════════════════════════════
#  PDF BUILDER
# ══════════════════════════════════════════════════════

def build_pdf(data: dict, ai_text: str) -> str:
    today    = datetime.now().strftime("%Y-%m-%d")
    filename = f"/tmp/dispo_report_{today}.pdf"

    doc = SimpleDocTemplate(
        filename, pagesize=letter,
        rightMargin=0.75*inch, leftMargin=0.75*inch,
        topMargin=0.75*inch,   bottomMargin=0.75*inch,
    )

    def sty(name, **kw):
        return ParagraphStyle(name, **kw)

    title_s  = sty("T",  fontSize=22, fontName="Helvetica-Bold", textColor=C_DARK,  spaceAfter=2,  leading=26)
    sub_s    = sty("S",  fontSize=11, fontName="Helvetica",      textColor=C_MID,   spaceAfter=18, leading=14)
    sec_s    = sty("SC", fontSize=10, fontName="Helvetica-Bold", textColor=C_WHITE, spaceAfter=0,  leading=13)
    body_s   = sty("B",  fontSize=10, fontName="Helvetica",      textColor=C_DARK,  spaceAfter=5,  leading=14)
    bullet_s = sty("BU", fontSize=10, fontName="Helvetica",      textColor=C_MID,   spaceAfter=4,  leading=14, leftIndent=12)
    footer_s = sty("F",  fontSize=8,  fontName="Helvetica-Oblique", textColor=C_MID, alignment=TA_CENTER)

    story = []

    # Header
    story.append(Paragraph("Dispo Pipeline Report", title_s))
    story.append(Paragraph(f"Week of {data['date']}  ·  {data['total']} Leads in System", sub_s))
    story.append(HRFlowable(width="100%", thickness=2, color=C_ACCENT, spaceAfter=16))

    def section(label, color=C_ACCENT):
        t = Table([[Paragraph(label, sec_s)]], colWidths=[6.75*inch])
        t.setStyle(TableStyle([
            ("BACKGROUND",    (0,0), (-1,-1), color),
            ("TOPPADDING",    (0,0), (-1,-1), 7),
            ("BOTTOMPADDING", (0,0), (-1,-1), 7),
            ("LEFTPADDING",   (0,0), (-1,-1), 12),
        ]))
        story.append(t)
        story.append(Spacer(1, 8))

    # 1. Pipeline Snapshot
    section("📊  PIPELINE SNAPSHOT")
    snap = [["Stage", "Deals"]]
    for st, cnt in sorted(data["stage_counts"].items()):
        snap.append([st, str(cnt)])
    t = Table(snap, colWidths=[5.0*inch, 1.75*inch])
    t.setStyle(TableStyle([
        ("BACKGROUND",    (0,0), (-1,0),  C_DARK),
        ("TEXTCOLOR",     (0,0), (-1,0),  C_WHITE),
        ("FONTNAME",      (0,0), (-1,0),  "Helvetica-Bold"),
        ("FONTSIZE",      (0,0), (-1,-1), 9),
        ("ROWBACKGROUNDS",(0,1), (-1,-1), [C_WHITE, C_BG]),
        ("GRID",          (0,0), (-1,-1), 0.4, colors.HexColor("#CBD5E1")),
        ("TOPPADDING",    (0,0), (-1,-1), 6),
        ("BOTTOMPADDING", (0,0), (-1,-1), 6),
        ("LEFTPADDING",   (0,0), (-1,-1), 10),
    ]))
    story.append(t)
    story.append(Spacer(1, 16))

    # 2. Stuck Deals
    section("🚨  STUCK DEALS  (7+ days without movement)", color=C_RED)
    if data["stuck_deals"]:
        rows = [["Lead", "Address", "Stage", "Days", "Assigned", "Lead Mgr", "Acq Mgr"]]
        for d in sorted(data["stuck_deals"], key=lambda x: x["_days"], reverse=True):
            addr = d["propertyAddress"]
            rows.append([
                d["leadName"][:18],
                (addr[:28] + "…") if len(addr) > 28 else addr,
                d["stage"][:16],
                str(d["_days"]),
                d["assignedTo"][:12],
                d["leadManager"][:12],
                d["acquisitionManager"][:12],
            ])
        t = Table(rows, colWidths=[1.0*inch, 1.7*inch, 1.0*inch, 0.45*inch, 0.8*inch, 0.85*inch, 0.85*inch])
        t.setStyle(TableStyle([
            ("BACKGROUND",    (0,0), (-1,0),  C_RED),
            ("TEXTCOLOR",     (0,0), (-1,0),  C_WHITE),
            ("FONTNAME",      (0,0), (-1,0),  "Helvetica-Bold"),
            ("FONTSIZE",      (0,0), (-1,-1), 7.5),
            ("ROWBACKGROUNDS",(0,1), (-1,-1), [C_WHITE, colors.HexColor("#FEF2F2")]),
            ("GRID",          (0,0), (-1,-1), 0.4, colors.HexColor("#FECACA")),
            ("TOPPADDING",    (0,0), (-1,-1), 5),
            ("BOTTOMPADDING", (0,0), (-1,-1), 5),
            ("LEFTPADDING",   (0,0), (-1,-1), 6),
        ]))
        story.append(t)
    else:
        story.append(Paragraph("✅ No stuck deals this week!", body_s))
    story.append(Spacer(1, 16))

    # 3. Closing Soon
    section("📅  PROJECTED CLOSINGS THIS WEEK", color=C_GREEN)
    if data["closing_soon"]:
        rows = [["Lead", "Property Address", "Stage", "Under Contract $", "Sold For $"]]
        for d in data["closing_soon"]:
            addr = d["propertyAddress"]
            rows.append([
                d["leadName"][:20],
                (addr[:32] + "…") if len(addr) > 32 else addr,
                d["stage"][:16],
                d["underContractFor"] or "—",
                d["soldFor"] or "—",
            ])
        t = Table(rows, colWidths=[1.2*inch, 2.2*inch, 1.1*inch, 1.1*inch, 1.05*inch])
        t.setStyle(TableStyle([
            ("BACKGROUND",    (0,0), (-1,0),  C_GREEN),
            ("TEXTCOLOR",     (0,0), (-1,0),  C_WHITE),
            ("FONTNAME",      (0,0), (-1,0),  "Helvetica-Bold"),
            ("FONTSIZE",      (0,0), (-1,-1), 8.5),
            ("ROWBACKGROUNDS",(0,1), (-1,-1), [C_WHITE, colors.HexColor("#ECFDF5")]),
            ("GRID",          (0,0), (-1,-1), 0.4, colors.HexColor("#A7F3D0")),
            ("TOPPADDING",    (0,0), (-1,-1), 6),
            ("BOTTOMPADDING", (0,0), (-1,-1), 6),
            ("LEFTPADDING",   (0,0), (-1,-1), 8),
        ]))
        story.append(t)
    else:
        story.append(Paragraph("No deals projected to close this week.", body_s))
    story.append(Spacer(1, 16))

    # 4. Closed This Week
    if data["closed_deals"]:
        section("🏆  CLOSED THIS WEEK", color=colors.HexColor("#0EA5E9"))
        rows = [["Lead", "Property Address", "Sold For", "Source"]]
        for d in data["closed_deals"]:
            addr = d["propertyAddress"]
            rows.append([
                d["leadName"][:20],
                (addr[:30] + "…") if len(addr) > 30 else addr,
                d["soldFor"] or "—",
                d["source"] or "—",
            ])
        t = Table(rows, colWidths=[1.4*inch, 2.5*inch, 1.4*inch, 1.35*inch])
        t.setStyle(TableStyle([
            ("BACKGROUND",    (0,0), (-1,0),  colors.HexColor("#0EA5E9")),
            ("TEXTCOLOR",     (0,0), (-1,0),  C_WHITE),
            ("FONTNAME",      (0,0), (-1,0),  "Helvetica-Bold"),
            ("FONTSIZE",      (0,0), (-1,-1), 8.5),
            ("ROWBACKGROUNDS",(0,1), (-1,-1), [C_WHITE, colors.HexColor("#F0F9FF")]),
            ("GRID",          (0,0), (-1,-1), 0.4, colors.HexColor("#BAE6FD")),
            ("TOPPADDING",    (0,0), (-1,-1), 6),
            ("BOTTOMPADDING", (0,0), (-1,-1), 6),
            ("LEFTPADDING",   (0,0), (-1,-1), 8),
        ]))
        story.append(t)
        story.append(Spacer(1, 16))

    # 5. AI Recommendations
    section("💡  AI RECOMMENDATIONS  (Claude Analysis)", color=colors.HexColor("#7C3AED"))
    for line in ai_text.strip().split("\n"):
        line = line.strip()
        if not line:
            story.append(Spacer(1, 4))
        elif line[0].isdigit() or line.startswith("-") or line.startswith("•"):
            story.append(Paragraph(f"  {line}", bullet_s))
        else:
            story.append(Paragraph(line, body_s))

    # Footer
    story.append(Spacer(1, 20))
    story.append(HRFlowable(width="100%", thickness=0.5, color=colors.HexColor("#CBD5E1"), spaceAfter=8))
    story.append(Paragraph(
        f"Generated by Dispo Pipeline Agent  ·  {datetime.now().strftime('%B %d, %Y at %I:%M %p')}  ·  Powered by Claude AI",
        footer_s
    ))

    doc.build(story)
    return filename


# ══════════════════════════════════════════════════════
#  EMAIL SENDER
# ══════════════════════════════════════════════════════

def send_email(pdf_path: str):
    if not GMAIL_USER or not GMAIL_PASSWORD:
        print("[EMAIL] Skipped — set GMAIL_USER and GMAIL_PASSWORD in Railway env vars")
        return

    msg = MIMEMultipart()
    msg["From"]    = GMAIL_USER
    msg["To"]      = REPORT_EMAIL
    msg["Subject"] = f"📊 Dispo Pipeline Report — {datetime.now().strftime('%B %d, %Y')}"

    body = f"""Hi,

Your weekly Dispo Pipeline Report is attached — generated automatically by your AI agent.

Report includes:
  • Full pipeline snapshot by stage
  • Stuck deals alert (7+ days)
  • Projected closings this week
  • Closed deals
  • AI recommendations from Claude

Have a great week!
— Your Dispo Pipeline Agent
"""
    msg.attach(MIMEText(body, "plain"))

    with open(pdf_path, "rb") as f:
        part = MIMEBase("application", "octet-stream")
        part.set_payload(f.read())
        encoders.encode_base64(part)
        part.add_header("Content-Disposition", f"attachment; filename={os.path.basename(pdf_path)}")
        msg.attach(part)

    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(GMAIL_USER, GMAIL_PASSWORD)
            server.sendmail(GMAIL_USER, REPORT_EMAIL, msg.as_string())
        print(f"[EMAIL] Report sent to {REPORT_EMAIL}")
    except Exception as e:
        print(f"[EMAIL] Failed: {e}")


# ══════════════════════════════════════════════════════
#  FULL REPORT RUNNER
# ══════════════════════════════════════════════════════

def run_full_report():
    print("\n" + "="*50)
    print(f"  Running Dispo Report — {datetime.now().strftime('%B %d, %Y %I:%M %p')}")
    print("="*50)

    print("[1/4] Processing pipeline data...")
    data = process_pipeline()
    print(f"      → {data['total']} leads | {len(data['stuck_deals'])} stuck | {len(data['closing_soon'])} closing soon")

    print("[2/4] Getting Claude AI recommendations...")
    ai_text = get_ai_recommendations(data["summary_text"])

    print("[3/4] Building PDF...")
    pdf_path = build_pdf(data, ai_text)
    print(f"      → Saved to {pdf_path}")

    print("[4/4] Sending email...")
    send_email(pdf_path)

    print("="*50)
    print("  ✅ Report complete!")
    print("="*50 + "\n")


# ══════════════════════════════════════════════════════
#  MONDAY SCHEDULER — Runs every Monday at 7am UTC
# ══════════════════════════════════════════════════════

def scheduler():
    print("[SCHEDULER] Started — will auto-run every Monday at 7am UTC")
    while True:
        now = datetime.now()
        # Monday = weekday 0, at 07:00
        if now.weekday() == 0 and now.hour == 7 and now.minute == 0:
            print("[SCHEDULER] Monday 7am — running weekly report...")
            run_full_report()
            time.sleep(61)  # prevent double-trigger within the same minute
        time.sleep(30)


# ══════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════

if __name__ == "__main__":
    print("="*50)
    print("  REsimpli Dispo Pipeline Agent — Online")
    print(f"  Port: {PORT}")
    print(f"  Webhook URL: /webhook?secret={WEBHOOK_SECRET}")
    print(f"  Health check: /health")
    print(f"  Manual report: /report")
    print("="*50)

    # Start Monday scheduler in background thread
    t = threading.Thread(target=scheduler, daemon=True)
    t.start()

    # Start webhook server
    server = HTTPServer(("0.0.0.0", PORT), WebhookHandler)
    print(f"[SERVER] Listening on port {PORT}...")
    server.serve_forever()

"""Generate crisp 1200x900 dark-slate architecture cover & proof visuals.

Visual design specs:
- 1200x900 (rendered at 2x = 2400x1800 and downscaled with LANCZOS for razor-sharp edges)
- Deep navy slate background with subtle dot matrix and soft ambient radial glow
- Segoe UI / Consolas typography, clean pill badges, accent-barred cards, and pipeline diagrams
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Iterable

from PIL import Image, ImageDraw, ImageFont

ASSETS_DIR = Path(__file__).resolve().parents[1] / "docs" / "images"
FONTS_DIR = Path("C:/Windows/Fonts")

SCALE = 2
W = 1200 * SCALE
H = 900 * SCALE

BG_COLOR = (10, 16, 30)
CARD_BG = (19, 29, 49)
CARD_BORDER = (52, 70, 99)
NODE_BG = (15, 23, 40)
TEXT_WHITE = (244, 247, 252)
TEXT_MUTED = (165, 180, 204)
TEXT_DIM = (122, 138, 165)

CYAN = (56, 189, 248)
EMERALD = (52, 211, 153)
VIOLET = (167, 139, 250)
CORAL = (255, 114, 94)
AMBER = (251, 191, 36)
HUBSPOT_ORANGE = (255, 122, 89)


def _font(name: str, size: int) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(str(FONTS_DIR / name), size * SCALE)


def _wrap_text(
    draw: ImageDraw.ImageDraw, text: str, font: ImageFont.FreeTypeFont, max_width: int
) -> list[str]:
    words = text.split()
    lines: list[str] = []
    current = ""
    for word in words:
        candidate = f"{current} {word}".strip()
        bbox = draw.textbbox((0, 0), candidate, font=font)
        if bbox[2] - bbox[0] <= max_width or not current:
            current = candidate
        else:
            lines.append(current)
            current = word
    if current:
        lines.append(current)
    return lines


def _create_base_canvas(glow_rgb: tuple[int, int, int]) -> Image.Image:
    img = Image.new("RGB", (W, H), BG_COLOR)
    # Soft radial ambient glow in upper-right quadrant (computed at 1/4 res then upscaled fast)
    gw, gh = W // 4, H // 4
    glow = Image.new("RGB", (gw, gh), BG_COLOR)
    px = glow.load()
    cx, cy = int(gw * 0.78), int(gh * 0.24)
    radius = gw * 0.52
    for y in range(gh):
        dy = y - cy
        for x in range(gw):
            dx = x - cx
            dist = math.hypot(dx, dy)
            t = max(0.0, 1.0 - dist / radius)
            strength = (t * t) * 0.22
            r = int(BG_COLOR[0] + (glow_rgb[0] - BG_COLOR[0]) * strength)
            g = int(BG_COLOR[1] + (glow_rgb[1] - BG_COLOR[1]) * strength)
            b = int(BG_COLOR[2] + (glow_rgb[2] - BG_COLOR[2]) * strength)
            px[x, y] = (r, g, b)
    img = glow.resize((W, H), Image.Resampling.BILINEAR)

    # Subtle dot grid
    draw = ImageDraw.Draw(img)
    step = 32 * SCALE
    dot_color = (26, 38, 60)
    for y in range(step, H, step):
        for x in range(step, W, step):
            draw.ellipse((x - 1, y - 1, x + 1, y + 1), fill=dot_color)
    return img


def _draw_pill(
    draw: ImageDraw.ImageDraw,
    x: int,
    y: int,
    text: str,
    accent: tuple[int, int, int],
) -> None:
    font = _font("consola.ttf", 16)
    bbox = draw.textbbox((0, 0), text, font=font)
    tw = bbox[2] - bbox[0]
    th = bbox[3] - bbox[1]
    pad_x = 22 * SCALE
    pad_y = 10 * SCALE
    rect = (x, y, x + tw + 2 * pad_x, y + th + 2 * pad_y)
    fill = (
        int(BG_COLOR[0] * 0.78 + accent[0] * 0.22),
        int(BG_COLOR[1] * 0.78 + accent[1] * 0.22),
        int(BG_COLOR[2] * 0.78 + accent[2] * 0.22),
    )
    draw.rounded_rectangle(rect, radius=18 * SCALE, fill=fill, outline=accent, width=2 * SCALE)
    draw.text((x + pad_x, y + pad_y - 2 * SCALE), text, font=font, fill=accent)


def _draw_arrow(
    draw: ImageDraw.ImageDraw,
    x1: int,
    y: int,
    x2: int,
    color: tuple[int, int, int],
) -> None:
    draw.line((x1, y, x2 - 6 * SCALE, y), fill=color, width=3 * SCALE)
    head = [
        (x2, y),
        (x2 - 9 * SCALE, y - 6 * SCALE),
        (x2 - 9 * SCALE, y + 6 * SCALE),
    ]
    draw.polygon(head, fill=color)


def _draw_footer(
    draw: ImageDraw.ImageDraw,
    left_text: str,
    right_text: str,
    accent: tuple[int, int, int],
) -> None:
    line_y = 824 * SCALE
    draw.line((72 * SCALE, line_y, W - 72 * SCALE, line_y), fill=(36, 49, 74), width=1 * SCALE)
    f_left = _font("segoeui.ttf", 16)
    f_right = _font("consola.ttf", 15)
    draw.text((72 * SCALE, 842 * SCALE), left_text, font=f_left, fill=TEXT_MUTED)
    rb = draw.textbbox((0, 0), right_text, font=f_right)
    draw.text((W - 72 * SCALE - (rb[2] - rb[0]), 844 * SCALE), right_text, font=f_right, fill=accent)


def render_cover(
    filename: str,
    glow_rgb: tuple[int, int, int],
    pill_text: str,
    pill_accent: tuple[int, int, int],
    eyebrow: str,
    title_lines: list[str],
    subtitle: str,
    cards: list[dict[str, object]],
    pipeline_label: str,
    pipeline_nodes: list[tuple[str, str]],
    pipeline_accent: tuple[int, int, int],
    footer_left: str,
    footer_right: str,
) -> Path:
    img = _create_base_canvas(glow_rgb)
    draw = ImageDraw.Draw(img)

    # Top Pill
    _draw_pill(draw, 72 * SCALE, 62 * SCALE, pill_text, pill_accent)

    # Eyebrow
    f_eye = _font("consola.ttf", 15)
    draw.text((74 * SCALE, 134 * SCALE), eyebrow, font=f_eye, fill=TEXT_DIM)

    # Headline
    f_title = _font("segoeuib.ttf", 52)
    ty = 174 * SCALE
    for line in title_lines:
        draw.text((72 * SCALE, ty), line, font=f_title, fill=TEXT_WHITE)
        ty += 64 * SCALE

    # Subtitle
    f_sub = _font("segoeui.ttf", 22)
    sub_lines = _wrap_text(draw, subtitle, f_sub, W - 160 * SCALE)
    sy = ty + 14 * SCALE
    for line in sub_lines[:2]:
        draw.text((72 * SCALE, sy), line, font=f_sub, fill=TEXT_MUTED)
        sy += 34 * SCALE

    # 3 Metric/Capability Cards
    card_top = 414 * SCALE
    card_h = 216 * SCALE
    gap = 26 * SCALE
    margin_x = 72 * SCALE
    card_w = (W - 2 * margin_x - 2 * gap) // 3

    f_label = _font("consola.ttf", 14)
    f_metric = _font("segoeuib.ttf", 29)
    f_desc = _font("segoeui.ttf", 16)

    for idx, card in enumerate(cards):
        cx = margin_x + idx * (card_w + gap)
        accent = card["accent"]
        draw.rounded_rectangle(
            (cx, card_top, cx + card_w, card_top + card_h),
            radius=16 * SCALE,
            fill=CARD_BG,
            outline=CARD_BORDER,
            width=2 * SCALE,
        )
        # Top accent bar
        draw.rounded_rectangle(
            (cx + 24 * SCALE, card_top + 22 * SCALE, cx + 82 * SCALE, card_top + 28 * SCALE),
            radius=3 * SCALE,
            fill=accent,
        )
        draw.text((cx + 24 * SCALE, card_top + 42 * SCALE), str(card["label"]), font=f_label, fill=accent)
        draw.text((cx + 24 * SCALE, card_top + 70 * SCALE), str(card["metric"]), font=f_metric, fill=TEXT_WHITE)

        desc_lines = _wrap_text(draw, str(card["desc"]), f_desc, card_w - 48 * SCALE)
        dy = card_top + 118 * SCALE
        for dline in desc_lines[:3]:
            draw.text((cx + 24 * SCALE, dy), dline, font=f_desc, fill=TEXT_MUTED)
            dy += 25 * SCALE

    # Bottom Pipeline Container
    box_top = 664 * SCALE
    box_bot = 796 * SCALE
    draw.rounded_rectangle(
        (margin_x, box_top, W - margin_x, box_bot),
        radius=16 * SCALE,
        fill=(13, 21, 38),
        outline=pipeline_accent,
        width=2 * SCALE,
    )
    draw.text((margin_x + 24 * SCALE, box_top + 14 * SCALE), pipeline_label, font=_font("consola.ttf", 14), fill=pipeline_accent)

    # Nodes inside pipeline box
    n_nodes = len(pipeline_nodes)
    inner_left = margin_x + 24 * SCALE
    inner_right = W - margin_x - 24 * SCALE
    arrow_gap = 28 * SCALE
    node_w = (inner_right - inner_left - (n_nodes - 1) * arrow_gap) // n_nodes
    node_top = box_top + 44 * SCALE
    node_bot = box_bot - 18 * SCALE
    mid_y = (node_top + node_bot) // 2

    f_ntitle = _font("segoeuib.ttf", 15)
    f_nsub = _font("segoeui.ttf", 12)

    for idx, (ntitle, nsub) in enumerate(pipeline_nodes):
        nx = inner_left + idx * (node_w + arrow_gap)
        draw.rounded_rectangle(
            (nx, node_top, nx + node_w, node_bot),
            radius=10 * SCALE,
            fill=NODE_BG,
            outline=(70, 92, 126),
            width=2 * SCALE,
        )
        tb = draw.textbbox((0, 0), ntitle, font=f_ntitle)
        sb = draw.textbbox((0, 0), nsub, font=f_nsub)
        draw.text(
            (nx + (node_w - (tb[2] - tb[0])) // 2, node_top + 12 * SCALE),
            ntitle,
            font=f_ntitle,
            fill=TEXT_WHITE,
        )
        draw.text(
            (nx + (node_w - (sb[2] - sb[0])) // 2, node_top + 38 * SCALE),
            nsub,
            font=f_nsub,
            fill=TEXT_MUTED,
        )
        if idx < n_nodes - 1:
            _draw_arrow(
                draw,
                nx + node_w + 4 * SCALE,
                mid_y,
                nx + node_w + arrow_gap - 4 * SCALE,
                pipeline_accent,
            )

    _draw_footer(draw, footer_left, footer_right, pipeline_accent)

    final_img = img.resize((1200, 900), Image.Resampling.LANCZOS)
    ASSETS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = ASSETS_DIR / filename
    final_img.save(out_path, format="PNG", optimize=True)
    return out_path


def render_proof_sheet(
    filename: str,
    glow_rgb: tuple[int, int, int],
    pill_text: str,
    accent: tuple[int, int, int],
    title: str,
    subtitle: str,
    left_heading: str,
    left_rows: Iterable[tuple[str, str, tuple[int, int, int]]],
    right_heading: str,
    right_rows: Iterable[tuple[str, str]],
    footer_left: str,
    footer_right: str,
) -> Path:
    img = _create_base_canvas(glow_rgb)
    draw = ImageDraw.Draw(img)

    _draw_pill(draw, 72 * SCALE, 56 * SCALE, pill_text, accent)
    draw.text((72 * SCALE, 128 * SCALE), title, font=_font("segoeuib.ttf", 38), fill=TEXT_WHITE)
    draw.text((72 * SCALE, 184 * SCALE), subtitle, font=_font("segoeui.ttf", 19), fill=TEXT_MUTED)

    margin_x = 72 * SCALE
    col_gap = 28 * SCALE
    col_w = (W - 2 * margin_x - col_gap) // 2
    panel_top = 236 * SCALE
    panel_bot = 804 * SCALE

    # Left Panel: Verified Sandbox Test Cases
    draw.rounded_rectangle(
        (margin_x, panel_top, margin_x + col_w, panel_bot),
        radius=16 * SCALE,
        fill=CARD_BG,
        outline=CARD_BORDER,
        width=2 * SCALE,
    )
    draw.text((margin_x + 24 * SCALE, panel_top + 20 * SCALE), left_heading, font=_font("consola.ttf", 15), fill=accent)

    ly = panel_top + 56 * SCALE
    f_row_t = _font("segoeuib.ttf", 15)
    f_row_s = _font("segoeui.ttf", 13)
    f_badge = _font("consolab.ttf", 12)
    for row_title, row_sub, badge_col in left_rows:
        draw.rounded_rectangle(
            (margin_x + 20 * SCALE, ly, margin_x + col_w - 20 * SCALE, ly + 70 * SCALE),
            radius=10 * SCALE,
            fill=NODE_BG,
            outline=(45, 62, 90),
            width=1 * SCALE,
        )
        # PASS badge
        draw.rounded_rectangle(
            (margin_x + 32 * SCALE, ly + 15 * SCALE, margin_x + 88 * SCALE, ly + 39 * SCALE),
            radius=6 * SCALE,
            fill=(18, 48, 42),
            outline=badge_col,
            width=1 * SCALE,
        )
        draw.text((margin_x + 42 * SCALE, ly + 19 * SCALE), "PASS", font=f_badge, fill=badge_col)
        draw.text((margin_x + 100 * SCALE, ly + 12 * SCALE), row_title, font=f_row_t, fill=TEXT_WHITE)
        draw.text((margin_x + 100 * SCALE, ly + 38 * SCALE), row_sub, font=f_row_s, fill=TEXT_MUTED)
        ly += 82 * SCALE

    # Right Panel: HubSpot API Contract & Production Safeguards
    rx = margin_x + col_w + col_gap
    draw.rounded_rectangle(
        (rx, panel_top, rx + col_w, panel_bot),
        radius=16 * SCALE,
        fill=CARD_BG,
        outline=CARD_BORDER,
        width=2 * SCALE,
    )
    draw.text((rx + 24 * SCALE, panel_top + 20 * SCALE), right_heading, font=_font("consola.ttf", 15), fill=accent)

    ry = panel_top + 56 * SCALE
    f_code = _font("consola.ttf", 14)
    for key_label, val_desc in right_rows:
        draw.rounded_rectangle(
            (rx + 20 * SCALE, ry, rx + col_w - 20 * SCALE, ry + 70 * SCALE),
            radius=10 * SCALE,
            fill=NODE_BG,
            outline=(45, 62, 90),
            width=1 * SCALE,
        )
        draw.text((rx + 32 * SCALE, ry + 12 * SCALE), key_label, font=f_code, fill=accent)
        draw.text((rx + 32 * SCALE, ry + 38 * SCALE), val_desc, font=f_row_s, fill=TEXT_MUTED)
        ry += 82 * SCALE

    _draw_footer(draw, footer_left, footer_right, accent)
    final_img = img.resize((1200, 900), Image.Resampling.LANCZOS)
    ASSETS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = ASSETS_DIR / filename
    final_img.save(out_path, format="PNG", optimize=True)
    return out_path


def main() -> None:
    p1 = render_cover(
        filename="n8n_hubspot_lead_enrichment_dlq_cover.png",
        glow_rgb=CORAL,
        pill_text="N8N  •  HUBSPOT CRM V3/V4  •  SLACK HITL  •  DEAD-LETTER RETRY",
        pill_accent=HUBSPOT_ORANGE,
        eyebrow="SANDBOX-VERIFIED WORKFLOW DEMO  ·  REVOPS & CRM AUTOMATION",
        title_lines=[
            "Lead Enrichment, Slack Approval &",
            "HubSpot Deal Sync with DLQ Retry",
        ],
        subtitle="Idempotent inbound lead orchestration with HMAC security, ICP scoring, Slack Block Kit approval gating, and automated dead-letter replay.",
        cards=[
            {
                "label": "RELIABILITY & RECOVERY",
                "metric": "Zero Dropped Leads",
                "desc": "3x retry backoff + DLQ capture on 5xx outages with scheduled replay & poison-pill escalation.",
                "accent": HUBSPOT_ORANGE,
            },
            {
                "label": "GOVERNANCE & DEDUPE",
                "metric": "100% Idempotent",
                "desc": "SHA-256 contact/deal keys with HubSpot v3 search-before-upsert & v4 deal-contact linking.",
                "accent": EMERALD,
            },
            {
                "label": "HUMAN-IN-THE-LOOP",
                "metric": "Slack Approval Gate",
                "desc": "ICP >= 70 enterprise leads pause for Slack review; rejections log HubSpot notes with 0 deals.",
                "accent": CYAN,
            },
        ],
        pipeline_label="WORKFLOW ARCHITECTURE  ·  2 IMPORTABLE N8N WORKFLOW JSONS (01 + 01b RETRY WORKER)",
        pipeline_nodes=[
            ("Webhook + HMAC", "SHA-256 · Validate"),
            ("Enrich & Score", "Clearbit · ICP 0-100"),
            ("Slack HITL Gate", "Approve / Reject"),
            ("HubSpot v3/v4", "Contact · Deal · Link"),
            ("DLQ & Replay", "Backoff · Poison Pill"),
        ],
        pipeline_accent=HUBSPOT_ORANGE,
        footer_left="Derek Gallardo  ·  n8n · HubSpot CRM v3/v4 · Slack · Node.js",
        footer_right="Sandbox E2E Verified  ·  23/23 Automated Tests",
    )

    p2 = render_cover(
        filename="n8n_hubspot_paid_ads_attribution_cover.png",
        glow_rgb=CYAN,
        pill_text="N8N  •  HUBSPOT CRM V3  •  GOOGLE / META / LINKEDIN ADS  •  ATTRIBUTION",
        pill_accent=CYAN,
        eyebrow="SANDBOX-VERIFIED WORKFLOW DEMO  ·  MARKETING ATTRIBUTION & BI",
        title_lines=[
            "Paid Ads Spend & Conversion",
            "Webhook \u2192 HubSpot Attribution",
        ],
        subtitle="Cross-channel paid media spend ingestion and multi-touch conversion attribution syncing CPL, CAC, ROAS, and CPA alerts into HubSpot.",
        cards=[
            {
                "label": "MULTI-TOUCH ENGINE",
                "metric": "Linear + 7d Decay",
                "desc": "Immutable first-touch, out-of-order timestamp backfill, and weights summing to 1.0000.",
                "accent": CYAN,
            },
            {
                "label": "PAID MEDIA ROLLUP",
                "metric": "3 Ad Platforms",
                "desc": "Normalizes Google cost_micros, Meta, and LinkedIn spend into HubSpot without double-counting.",
                "accent": EMERALD,
            },
            {
                "label": "GUARDRAILS & ALERTS",
                "metric": "CPA Anomaly Alerts",
                "desc": "Zero-denominator-safe CPL/CAC/ROAS math + automated Slack alerts when CPA exceeds 2x target.",
                "accent": VIOLET,
            },
        ],
        pipeline_label="WORKFLOW ARCHITECTURE  ·  IMPORTABLE N8N ATTRIBUTION WORKFLOW JSON",
        pipeline_nodes=[
            ("Ads & Conv Hook", "HMAC · cost_micros"),
            ("Normalize & Route", "Spend vs Conversion"),
            ("Multi-Touch Math", "Linear · 7d Decay"),
            ("HubSpot Sync", "Contact · Deal · Spend"),
            ("ROAS & Alerts", "CPL/CAC · Slack Ops"),
        ],
        pipeline_accent=CYAN,
        footer_left="Derek Gallardo  ·  n8n · HubSpot · Google Ads · Meta · LinkedIn",
        footer_right="Sandbox E2E Verified  ·  23/23 Automated Tests",
    )

    p3 = render_proof_sheet(
        filename="n8n_hubspot_demo1_architecture_proof.png",
        glow_rgb=HUBSPOT_ORANGE,
        pill_text="DEMO 1  •  SANDBOX EXECUTION & RESILIENCE VERIFICATION",
        accent=HUBSPOT_ORANGE,
        title="Lead Enrichment + Slack HITL + HubSpot DLQ Proof",
        subtitle="Verified against live FastAPI HubSpot v3/v4 sandbox + Node.js execution of importable n8n JSON.",
        left_heading="AUTOMATED E2E SANDBOX TEST MATRIX",
        left_rows=[
            ("HMAC-SHA256 & Schema Guard", "401 on bad sig (0 calls); 400 invalid email \u2192 DLQ", EMERALD),
            ("High-Value Slack Approval (ICP >= 70)", "Halts 202 pending \u2192 approve \u2192 Contact, Deal & Link", EMERALD),
            ("High-Value Rejection Audit Trail", "Creates Contact + HubSpot timeline Note (0 Deals)", EMERALD),
            ("3x Duplicate Webhook Idempotency", "3 identical replays \u2192 1 Contact, 1 Deal, 1 Link", EMERALD),
            ("Transient 503 Enrichment Recovery", "2x 503 injected \u2192 3rd retry succeeds (0 DLQ)", EMERALD),
            ("HubSpot 500 Outage \u2192 DLQ Replay", "Captures DLQ + alert \u2192 01b worker replays clean", EMERALD),
        ],
        right_heading="REAL HUBSPOT API CONTRACTS & PRODUCTION CONTROLS",
        right_rows=[
            ("POST /crm/v3/objects/contacts/search", "Deduplicates contacts by lowercase email before write"),
            ("POST|PATCH /crm/v3/objects/contacts", "Upserts firmographics, ICP score & idempotency key"),
            ("POST /crm/v3/objects/deals/search", "Prevents duplicate deals via SHA-256 idempotency key"),
            ("PUT /crm/v4/objects/deals/{id}/associations", "Links Deal \u2194 Contact via official CRM v4 API"),
            ("POST /dlq/events + /dlq/events/{id}/fail", "Exponential backoff; escalates poison_pill at 5/5"),
            ("docker-compose.yml + .env.example", "Zero hardcoded secrets; drop-in live HubSpot swap"),
        ],
        footer_left="Files: workflows/01-lead-enrichment-slack-hubspot-dlq.json + 01b-dead-letter-retry-worker.json",
        footer_right="Node.js v22 + Pytest Verified",
    )

    p4 = render_proof_sheet(
        filename="n8n_hubspot_demo2_architecture_proof.png",
        glow_rgb=CYAN,
        pill_text="DEMO 2  •  SANDBOX ATTRIBUTION & ROAS VERIFICATION",
        accent=CYAN,
        title="Paid Ads Spend & Multi-Touch Attribution Proof",
        subtitle="Verified against live FastAPI HubSpot v3/v4 sandbox + Node.js execution of importable n8n JSON.",
        left_heading="AUTOMATED E2E ATTRIBUTION TEST MATRIX",
        left_rows=[
            ("HMAC & Negative Spend Guard", "401 on bad sig; 400 negative cost_micros \u2192 DLQ", EMERALD),
            ("cost_micros & Spend Idempotency", "Re-sync updates 1 record ($1,500; zero double-count)", EMERALD),
            ("Zero-Conversion Safe Division", "0 deals \u2192 cpl=null, cac=null, roas=0 (no NaN/Inf)", EMERALD),
            ("Out-of-Order First-Touch Backfill", "Delayed Dec 3 Google gclid backfills first_touch", EMERALD),
            ("Weight Conservation (Linear + 7d)", "Weights sum to 1.0000; recency ordering verified", EMERALD),
            ("Weighted ROAS + CPA Anomaly Alert", "Fractional ROAS >4x; >2x CPA fires #growth-alerts", EMERALD),
        ],
        right_heading="REAL HUBSPOT SCHEMA & ATTRIBUTION ARCHITECTURE",
        right_rows=[
            ("POST|PATCH /crm/v3/objects/p_ad_spend", "Idempotent spend_key (platform:campaign:YYYY-MM-DD)"),
            ("Chronological Touchpoint Ledger", "Deduplicated touchpoint_history_json sorted by time"),
            ("7-Day Half-Life Time-Decay Model", "w_i = 2^(-(t_last - t_i)/7d), exact sum = 1.0000"),
            ("Click ID & UTM Normalization", "Maps gclid, fbclid & li_fat_id to unified channels"),
            ("Deal Stage & Revenue Attribution", "Syncs attribution_weights_json to Deals & Contacts"),
            ("Slack #growth-alerts Monitoring", "Alerts when effective CPA exceeds 2x target_cpa_usd"),
        ],
        footer_left="File: workflows/02-paid-ads-hubspot-attribution.json",
        footer_right="Node.js v22 + Pytest Verified",
    )

    for p in (p1, p2, p3, p4):
        print(f"Generated: {p}")


if __name__ == "__main__":
    main()

# n8n + HubSpot Production-Grade Workflows (Sandbox-Tested)

![n8n v1.x](https://img.shields.io/badge/n8n-v1.x-EA4B71?style=flat-square&logo=n8n&logoColor=white)
![HubSpot CRM v3/v4](https://img.shields.io/badge/HubSpot-CRM%20v3%2Fv4-FF7A59?style=flat-square&logo=hubspot&logoColor=white)
![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![Node.js 18+](https://img.shields.io/badge/Node.js-18%2B-339933?style=flat-square&logo=nodedotjs&logoColor=white)
[![CI](https://github.com/derekgallardo01/n8n-hubspot-production-workflows/actions/workflows/ci.yml/badge.svg)](https://github.com/derekgallardo01/n8n-hubspot-production-workflows/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-38BDF8?style=flat-square)

Two real, importable **n8n v1.x** + **HubSpot CRM v3/v4** workflow automations engineered for reliability, idempotency, security, and full local sandbox verification — runnable end-to-end with zero paid SaaS credentials.

---

## Included Demos

### Demo 1 — Lead Enrichment + Slack Approval + HubSpot Deal Sync with Dead-Letter Retry

- **Workflows:**
  - [`workflows/01-lead-enrichment-slack-hubspot-dlq.json`](./workflows/01-lead-enrichment-slack-hubspot-dlq.json) (39 nodes)
  - [`workflows/01b-dead-letter-retry-worker.json`](./workflows/01b-dead-letter-retry-worker.json) (27 nodes)
- **What it solves:** Replaces brittle single-shot Zapier/webhook scripts that drop leads during HubSpot 5xx/429 outages, spam sales reps with duplicate deals, or create enterprise deals without human review.

![Demo 1 — Lead Enrichment, Slack Approval & Dead-Letter Retry](./docs/images/n8n_hubspot_lead_enrichment_dlq_cover.png)

```text
Inbound Webhook (POST /webhook/inbound-lead)
  -> Constant-Time HMAC-SHA256 Verification ($binary.data) + Email/Domain Normalization + SHA-256 Idempotency Key
  -> Clearbit/Apollo-style Lead Enrichment (3x retry backoff + continueErrorOutput -> DLQ)
  -> Deterministic ICP Scoring (0-100):
       - HIGH_VALUE (>=70): Slack Block Kit Approval Card (#revops-approvals) -> Pause (HTTP 202)
                            -> Approved: HubSpot Contact + Deal + v4 Association
                            -> Rejected: HubSpot Contact + Timeline Rejection Note (0 Deals)
       - STANDARD (40-69):  Auto-sync HubSpot Contact + Deal + v4 Association
       - NURTURE (<40):     HubSpot Contact only (0 Deals)
  -> Any Persistent Downstream Failure (5xx/429) -> Dead-Letter Queue + #revops-alerts Slack Alert
  -> Scheduled DLQ Replay Worker (01b) -> Idempotent Replay -> Resolved OR Poison-Pill Escalation (5/5)
```

![Demo 1 — Sandbox Execution & Resilience Verification](./docs/images/n8n_hubspot_demo1_architecture_proof.png)

---

### Demo 2 — Paid Ads Spend & Conversion Webhook → HubSpot Multi-Touch Attribution

- **Workflow:**
  - [`workflows/02-paid-ads-hubspot-attribution.json`](./workflows/02-paid-ads-hubspot-attribution.json) (39 nodes)
- **What it solves:** Eliminates disconnected Google Ads / Meta Ads / LinkedIn Ads spreadsheets and broken last-click attribution by syncing normalized daily spend and multi-touch conversion ledgers directly into HubSpot Contacts, Deals, and `p_ad_spend` custom objects.

![Demo 2 — Paid Ads Spend & Multi-Touch Attribution](./docs/images/n8n_hubspot_paid_ads_attribution_cover.png)

```text
Ads & Conversion Webhook (POST /webhook/ads-event)
  -> Constant-Time HMAC-SHA256 Verification ($binary.data) + Payload Validation (rejects negative spend -> DLQ)
  -> Switch Event Kind:
     [Branch A: ad_spend_daily]
       -> Normalizes Google Ads cost_micros (/1e6), Meta & LinkedIn spend
       -> Idempotent Upsert on spend_key (platform:campaign_id:YYYY-MM-DD) — zero double-counting
       -> Computes Multi-Touch Weighted Attributed Revenue, CPL, CAC & ROAS (zero-denominator safe)
       -> CPA Anomaly Guard: triggers Slack #growth-alerts when effective CPA > 2x target_cpa_usd
     [Branch B: conversion_event]
       -> Normalizes click IDs (gclid / fbclid / li_fat_id) & UTMs
       -> Chronologically sorted, deduplicated touchpoint ledger (immutable first-touch + out-of-order backfill)
       -> Computes Linear & 7-Day Half-Life Time-Decay weights (strictly summing to 1.0000)
       -> Upserts HubSpot Contact + Associated Deal Attribution Properties (CRM v3 + v4)
```

![Demo 2 — Sandbox Attribution & ROAS Verification](./docs/images/n8n_hubspot_demo2_architecture_proof.png)

---

## Engineering Guarantees

| Control | How It's Implemented | Verified By |
|---|---|---|
| **Webhook Integrity** | Constant-time HMAC-SHA256 verification directly over raw `$binary.data` bytes | `401` on tampered/missing signatures; `0` downstream writes |
| **Idempotency & Concurrency** | Deterministic SHA-256 keys, HubSpot search-before-write, and `409 Conflict` self-healing | 3x duplicate replay → 1 Contact, 1 Deal, 1 v4 Link |
| **Human-in-the-Loop Gate** | High-value leads (`ICP >= 70`) emit a Slack Block Kit card and pause (`HTTP 202`) | Approve creates Deal + Link; Reject logs Timeline Note only |
| **Dead-Letter Queue & Recovery** | Failed enrichments/syncs persist to DLQ; `01b` replays with exponential backoff | Mixed-batch recovery + `poison_pill` escalation at `5/5` |
| **Multi-Touch Attribution Math** | Out-of-order chronological ledger with Linear + 7-day half-life decay weights | Weights sum strictly to `1.0000`; safe `null`/`0` zero-conversion ratios |
| **Spend Monitoring** | `cost_micros` normalization, `spend_key` idempotency, and CPA anomaly guard | Fires `#growth-alerts` when effective CPA exceeds `2x target_cpa_usd` |

---

## Quickstart

### Option A — Instant Local Python + Node.js Sandbox (Zero Docker Required)

Requires **Python 3.10+** and **Node.js 18+**.

```bash
# 1. Install Python dependencies
pip install -r requirements.txt

# 2. Run the full automated E2E test suite against the live localhost FastAPI HubSpot v3/v4 sandbox
python -m pytest -v tests/test_workflows_e2e.py

# 3. Run the end-to-end walkthrough and regenerate execution trace logs under artifacts/
python -m sandbox.run_demo
```

### Option B — Live n8n Docker Stack

```bash
cp .env.example .env
docker compose up -d
# Open http://localhost:5678 -> Workflows -> Import from File -> select workflows/*.json
```

> **Note:** `docker-compose.yml` sets `NODE_FUNCTION_ALLOW_BUILTIN=crypto` so the n8n Code nodes can perform constant-time HMAC-SHA256 verification using Node's built-in `crypto` module.

---

## Production Deployment Swap

All endpoints and credentials are driven by environment variables (see [`.env.example`](./.env.example)):

1. Set `HUBSPOT_API_BASE=https://api.hubapi.com` and supply your HubSpot Private App token via `HUBSPOT_ACCESS_TOKEN`.
2. Create the `p_ad_spend` custom object (for Demo 2) and custom Contact/Deal properties referenced in the workflow nodes.
3. Point `SLACK_WEBHOOK_URL` / `SLACK_API_BASE` to your Slack app and `ENRICHMENT_API_BASE` / `ENRICHMENT_API_KEY` to your enrichment provider (Clearbit, Apollo, Clay, etc.).
4. Generate a cryptographically random `WEBHOOK_HMAC_SECRET` and enable `DLQ_IGNORE_SCHEDULE=false` for scheduled `01b` retries.

---

## Project Layout

| Path | Purpose |
|---|---|
| `workflows/01-lead-enrichment-slack-hubspot-dlq.json` | Importable n8n workflow: Inbound Lead Enrichment, Slack HITL Gate, HubSpot CRM v3/v4 Sync & DLQ |
| `workflows/01b-dead-letter-retry-worker.json` | Importable n8n workflow: Scheduled DLQ Replay Worker with Exponential Backoff & Poison-Pill Escalation |
| `workflows/02-paid-ads-hubspot-attribution.json` | Importable n8n workflow: Paid Ads Spend & Multi-Touch Attribution into HubSpot |
| `sandbox/server.py` | Local FastAPI server emulating HubSpot CRM v3/v4, Slack Webhook/Approvals, Lead Enrichment, DLQ & Fault Injection |
| `sandbox/workflow_runner.py` + `sandbox/n8n_js_harness.cjs` | Local n8n graph executor running the exact `jsCode` and `={{ ... }}` expressions from `workflows/*.json` in Node.js |
| `sandbox/run_demo.py` | CLI demo runner generating verified execution trace logs (`artifacts/demo1_execution_log.json`, `artifacts/demo2_execution_log.json`) |
| `tests/test_workflows_e2e.py` | 23 automated E2E + edge-case tests verifying strict n8n v1.x schemas, `$binary.data` HMAC, idempotency, HITL, DLQ recovery, 409 self-healing, poison pill, attribution math & CPA alerts |
| `docs/images/` | `1200x900` dark-slate architecture diagrams & verification proof sheets |
| `scripts/generate_covers.py` | Reproducible Pillow renderer generating the PNG visuals in `docs/images/` |
| `.github/workflows/ci.yml` | GitHub Actions CI running JS/Python checks, 23 E2E tests, and the demo walkthrough |

---

## Author

**Derek Gallardo** — AI Systems, Data Pipelines & Automation Architect  
Licensed under the [MIT License](./LICENSE).

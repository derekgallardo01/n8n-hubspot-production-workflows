"""Executable Sandbox Walkthrough Runner for Both n8n + HubSpot Demos.

Starts the live local FastAPI sandbox server, executes both Demo 1 (including Slack HITL
approval + HubSpot outage DLQ recovery) and Demo 2 (Google/Meta/LinkedIn spend + multi-touch
attribution + out-of-order backfill + CPA anomaly alert), and saves verified JSON execution
artifacts under `artifacts/`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import socket
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import uvicorn

from sandbox.server import DEFAULT_ENRICH_TOKEN, DEFAULT_HUBSPOT_TOKEN, create_app
from sandbox.workflow_runner import N8nWorkflowRunner

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS_DIR = ROOT / "artifacts"
WF_DEMO1 = ROOT / "workflows" / "01-lead-enrichment-slack-hubspot-dlq.json"
WF_DEMO1B = ROOT / "workflows" / "01b-dead-letter-retry-worker.json"
WF_DEMO2 = ROOT / "workflows" / "02-paid-ads-hubspot-attribution.json"
HMAC_SECRET = "sandbox-demo-hmac-secret"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _sign(body: dict[str, Any]) -> dict[str, str]:
    raw = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    sig = hmac.new(HMAC_SECRET.encode("utf-8"), raw, hashlib.sha256).hexdigest()
    return {"x-webhook-signature": f"sha256={sig}"}


class _ThreadedUvicornServer(uvicorn.Server):
    def install_signal_handlers(self) -> None:
        pass


def run_all_demos() -> dict[str, Any]:
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    port = _free_port()
    app = create_app()
    server = _ThreadedUvicornServer(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"

    client = httpx.Client(timeout=10.0, trust_env=False)
    for _ in range(50):
        try:
            if client.get(f"{base}/health", timeout=1.0).status_code == 200:
                break
        except Exception:
            time.sleep(0.1)

    env = {
        "WEBHOOK_HMAC_SECRET": HMAC_SECRET,
        "HUBSPOT_API_BASE": base,
        "HUBSPOT_ACCESS_TOKEN": DEFAULT_HUBSPOT_TOKEN,
        "ENRICHMENT_API_BASE": base,
        "ENRICHMENT_API_KEY": DEFAULT_ENRICH_TOKEN,
        "SLACK_WEBHOOK_URL": f"{base}/slack/webhook",
        "SLACK_API_BASE": base,
        "DLQ_API_BASE": base,
        "DLQ_IGNORE_SCHEDULE": "false",
        "TARGET_CPA_USD": "250",
    }
    runner = N8nWorkflowRunner(env=env, http_client=client, retry_delay_scale=0.01)

    try:
        # --------------------------------------------------------------
        # DEMO 1: Enterprise HITL + Outage DLQ Capture & Replay
        # --------------------------------------------------------------
        client.post(f"{base}/admin/reset").raise_for_status()
        demo1_trace: dict[str, Any] = {"scenarios": []}

        # Scenario A: Enterprise Lead -> Slack Approval -> HubSpot Contact + Deal + v4 Assoc
        ent_lead = {
            "email": "elena.vance@enterprise-fin.io",
            "first_name": "Elena",
            "last_name": "Vance",
            "job_title": "VP of Engineering",
            "company": "Meridian Financial Systems",
            "source": "demo_request",
            "campaign": "q4_enterprise_search",
            "estimated_budget": 90000,
        }
        r_a1 = runner.run_workflow(WF_DEMO1, ent_lead, _sign(ent_lead))
        apr_id = r_a1.webhook_response["body"]["approval_id"]
        client.post(
            f"{base}/slack/approvals/{apr_id}/decide",
            json={"decision": "approved", "reviewer": "vp-sales@company.com", "reason": "Enterprise ICP match"},
        ).raise_for_status()
        ent_resume = {**ent_lead, "approval_id": apr_id}
        r_a2 = runner.run_workflow(WF_DEMO1, ent_resume, _sign(ent_resume))
        demo1_trace["scenarios"].append(
            {
                "name": "High-Value Enterprise Lead -> Slack Approval -> HubSpot Deal",
                "initial_run": r_a1.to_summary_dict(),
                "resumed_run": r_a2.to_summary_dict(),
            }
        )

        # Scenario B: HubSpot 500 Outage -> DLQ Capture -> Replay Worker Recovery
        client.post(
            f"{base}/admin/faults",
            json={"path_prefix": "/crm/v3/objects/deals", "status_code": 500, "remaining": -1, "message": "Simulated HubSpot 500"},
        ).raise_for_status()
        std_lead = {
            "email": "ops@smb-studio.co",
            "first_name": "Maya",
            "last_name": "Lin",
            "job_title": "Operations Manager",
            "campaign": "q4_organic",
            "estimated_budget": 18000,
        }
        r_b1 = runner.run_workflow(WF_DEMO1, std_lead, _sign(std_lead))
        client.delete(f"{base}/admin/faults").raise_for_status()
        r_b2 = runner.run_workflow(WF_DEMO1B)
        demo1_trace["scenarios"].append(
            {
                "name": "HubSpot 500 Outage -> DLQ Capture -> Automated Replay Recovery",
                "outage_run": r_b1.to_summary_dict(),
                "dlq_replay_run": r_b2.to_summary_dict(),
            }
        )
        demo1_trace["final_sandbox_state"] = client.get(f"{base}/admin/state").json()
        (ARTIFACTS_DIR / "demo1_execution_log.json").write_text(
            json.dumps(demo1_trace, indent=2), encoding="utf-8"
        )

        # --------------------------------------------------------------
        # DEMO 2: Multi-Touch Paid Ads Attribution + Spend Rollup + Alert
        # --------------------------------------------------------------
        client.post(f"{base}/admin/reset").raise_for_status()
        demo2_trace: dict[str, Any] = {"events": []}

        sequence = [
            (
                "Touch 1: Meta Retargeting Lead Form",
                {
                    "event_kind": "conversion_event",
                    "email": "vp.growth@acmecorp.com",
                    "first_name": "Devon",
                    "last_name": "Brooks",
                    "company": "Acme Cloud Logistics",
                    "utm_source": "meta",
                    "campaign_id": "camp_meta_retarget",
                    "fbclid": "fb.1.1733824800.xyz",
                    "event_type": "lead_form",
                    "event_timestamp": "2026-12-10T10:00:00Z",
                },
            ),
            (
                "Touch 2: LinkedIn ABM Demo Booked ($24K Deal)",
                {
                    "event_kind": "conversion_event",
                    "email": "vp.growth@acmecorp.com",
                    "utm_source": "linkedin",
                    "campaign_id": "camp_li_abm",
                    "li_fat_id": "li_445566",
                    "event_type": "demo_booked",
                    "deal_value": 24000,
                    "event_timestamp": "2026-12-17T10:00:00Z",
                },
            ),
            (
                "Touch 3: Delayed Google Ads First-Touch Backfill (Dec 3)",
                {
                    "event_kind": "conversion_event",
                    "email": "vp.growth@acmecorp.com",
                    "gclid": "Cj0KCQiA_demo_gclid",
                    "campaign_id": "camp_google_q4",
                    "event_type": "lead_form",
                    "event_timestamp": "2026-12-03T10:00:00Z",
                },
            ),
            (
                "Touch 4: LinkedIn Closed-Won ($24K)",
                {
                    "event_kind": "conversion_event",
                    "email": "vp.growth@acmecorp.com",
                    "utm_source": "linkedin",
                    "campaign_id": "camp_li_abm",
                    "event_type": "deal_closed_won",
                    "deal_value": 24000,
                    "event_timestamp": "2026-12-17T18:00:00Z",
                },
            ),
            (
                "Spend Sync: Google Ads ($500 via cost_micros) -> ROAS Rollup",
                {
                    "event_kind": "ad_spend_daily",
                    "platform": "google_ads",
                    "campaign_id": "camp_google_q4",
                    "campaign_name": "Q4 High-Intent Search",
                    "spend_date": "2026-12-17",
                    "cost_micros": 500000000,
                    "clicks": 180,
                    "impressions": 9500,
                    "target_cpa_usd": 4000,
                },
            ),
            (
                "Spend Sync: Meta Broad Waste ($1,800, 0 Conv) -> CPA Anomaly Alert",
                {
                    "event_kind": "ad_spend_daily",
                    "platform": "meta_ads",
                    "campaign_id": "camp_meta_broad_waste",
                    "campaign_name": "Broad Awareness Test",
                    "spend_date": "2026-12-17",
                    "spend_usd": 1800.0,
                    "clicks": 310,
                    "impressions": 42000,
                    "target_cpa_usd": 200,
                },
            ),
        ]
        for label, payload in sequence:
            res = runner.run_workflow(WF_DEMO2, payload, _sign(payload))
            demo2_trace["events"].append({"label": label, "run": res.to_summary_dict()})

        demo2_trace["final_sandbox_state"] = client.get(f"{base}/admin/state").json()
        (ARTIFACTS_DIR / "demo2_execution_log.json").write_text(
            json.dumps(demo2_trace, indent=2), encoding="utf-8"
        )
        return {"demo1": demo1_trace, "demo2": demo2_trace}
    finally:
        client.close()
        server.should_exit = True
        thread.join(timeout=3.0)


if __name__ == "__main__":
    summary = run_all_demos()
    d1_state = summary["demo1"]["final_sandbox_state"]
    d2_state = summary["demo2"]["final_sandbox_state"]
    print(
        f"[Demo 1] Contacts={len(d1_state['contacts'])}, Deals={len(d1_state['deals'])}, "
        f"Assocs={len(d1_state['associations'])}, DLQ={len(d1_state['dlq_events'])} "
        f"(resolved={sum(1 for e in d1_state['dlq_events'].values() if e['status']=='resolved')})"
    )
    print(
        f"[Demo 2] Contacts={len(d2_state['contacts'])}, Deals={len(d2_state['deals'])}, "
        f"AdSpend={len(d2_state['ad_spend'])}, SlackAlerts={len(d2_state['slack_messages'])}"
    )

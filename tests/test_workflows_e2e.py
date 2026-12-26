"""Comprehensive End-to-End Sandbox Tests for n8n + HubSpot Portfolio Workflows.

Starts a live FastAPI HubSpot/Slack/Enrichment/DLQ sandbox server on localhost and
executes the actual importable n8n workflow JSON files via real Node.js + HTTP calls.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import hmac
import json
import socket
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
import uvicorn

from sandbox.server import DEFAULT_ENRICH_TOKEN, DEFAULT_HUBSPOT_TOKEN, create_app
from sandbox.workflow_runner import (
    N8nWorkflowRunner,
    WorkflowExecutionError,
    _call_node_harness,
    validate_workflow_file,
)

ROOT = Path(__file__).resolve().parents[1]
WF_DEMO1 = ROOT / "workflows" / "01-lead-enrichment-slack-hubspot-dlq.json"
WF_DEMO1B = ROOT / "workflows" / "01b-dead-letter-retry-worker.json"
WF_DEMO2 = ROOT / "workflows" / "02-paid-ads-hubspot-attribution.json"

HMAC_SECRET = "sandbox-test-hmac-secret"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _sign_body(body: dict[str, Any], secret: str = HMAC_SECRET) -> dict[str, str]:
    # Must match JSON.stringify(body) in Node.js (compact separators)
    canonical = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return {"x-webhook-signature": f"sha256={digest}"}


_HTTP = httpx.Client(timeout=10.0, trust_env=False)


def _get_state(base: str) -> dict[str, Any]:
    r = _HTTP.get(f"{base}/admin/state")
    r.raise_for_status()
    return r.json()


class _ThreadedUvicornServer(uvicorn.Server):
    def install_signal_handlers(self) -> None:
        pass


@pytest.fixture(scope="session")
def http_client() -> httpx.Client:
    with httpx.Client(timeout=10.0, trust_env=False) as client:
        yield client


@pytest.fixture(scope="session")
def sandbox_base_url(http_client: httpx.Client) -> str:
    port = _free_port()
    app = create_app(
        hubspot_token=DEFAULT_HUBSPOT_TOKEN,
        enrichment_token=DEFAULT_ENRICH_TOKEN,
    )
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = _ThreadedUvicornServer(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    base = f"http://127.0.0.1:{port}"
    deadline = time.time() + 10.0
    while time.time() < deadline:
        try:
            r = http_client.get(f"{base}/health", timeout=1.0)
            if r.status_code == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:
        raise RuntimeError("Sandbox server failed to start in time")

    yield base
    server.should_exit = True
    thread.join(timeout=3.0)


@pytest.fixture()
def runner(sandbox_base_url: str, http_client: httpx.Client) -> N8nWorkflowRunner:
    http_client.post(f"{sandbox_base_url}/admin/reset", timeout=5.0).raise_for_status()
    env = {
        "WEBHOOK_HMAC_SECRET": HMAC_SECRET,
        "HUBSPOT_API_BASE": sandbox_base_url,
        "HUBSPOT_ACCESS_TOKEN": DEFAULT_HUBSPOT_TOKEN,
        "ENRICHMENT_API_BASE": sandbox_base_url,
        "ENRICHMENT_API_KEY": DEFAULT_ENRICH_TOKEN,
        "SLACK_WEBHOOK_URL": f"{sandbox_base_url}/slack/webhook",
        "SLACK_API_BASE": sandbox_base_url,
        "DLQ_API_BASE": sandbox_base_url,
        "DLQ_IGNORE_SCHEDULE": "false",
        "TARGET_CPA_USD": "250",
    }
    return N8nWorkflowRunner(env=env, http_client=http_client, retry_delay_scale=0.005)


# ======================================================================
# 1. Static Workflow JSON Schema, Graph & Node.js Syntax Validation
# ======================================================================
@pytest.mark.parametrize("wf_path", [WF_DEMO1, WF_DEMO1B, WF_DEMO2])
def test_workflow_json_schema_and_js_syntax(wf_path: Path) -> None:
    report = validate_workflow_file(wf_path)
    assert report["valid"], f"Validation failed for {wf_path.name}: {report['errors']}"
    assert report["node_count"] >= 10
    assert report["code_nodes_checked"] >= 1


# ======================================================================
# 2. Demo 1 — Security, Validation, Routing & Slack HITL Approval
# ======================================================================
def test_demo1_rejects_invalid_hmac_signature(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    payload = {"email": "cto@enterprise-fin.io", "first_name": "Elena", "last_name": "Vance"}
    res = runner.run_workflow(
        WF_DEMO1,
        trigger_payload=payload,
        trigger_headers={"x-webhook-signature": "sha256=deadbeef"},
    )
    assert res.webhook_response is not None
    assert res.webhook_response["status_code"] == 401
    assert res.webhook_response["body"]["status"] == "unauthorized"

    state = _get_state(sandbox_base_url)
    assert len(state["contacts"]) == 0
    assert len(state["deals"]) == 0
    assert len(state["dlq_events"]) == 0


def test_demo1_invalid_email_routes_to_dlq_400(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    payload = {"email": "not-an-email", "first_name": "Bad", "last_name": "Input"}
    res = runner.run_workflow(
        WF_DEMO1, trigger_payload=payload, trigger_headers=_sign_body(payload)
    )
    assert res.webhook_response is not None
    assert res.webhook_response["status_code"] == 400
    assert res.webhook_response["body"]["status"] == "invalid_payload"

    state = _get_state(sandbox_base_url)
    assert len(state["dlq_events"]) == 1
    ev = next(iter(state["dlq_events"].values()))
    assert ev["http_status"] == 400
    assert ev["failed_node"] == "Validate HMAC & Normalize Lead"


def test_demo1_high_value_slack_approval_to_hubspot_deal(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    lead = {
        "email": "elena.vance@enterprise-fin.io",
        "first_name": "Elena",
        "last_name": "Vance",
        "job_title": "VP of Engineering",
        "company": "Meridian Financial",
        "source": "demo_request",
        "campaign": "q4_enterprise_search",
        "estimated_budget": 90000,
    }
    # Step 1: Initial inbound lead triggers Slack approval card and halts before CRM deal creation
    res1 = runner.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=_sign_body(lead))
    assert res1.webhook_response is not None
    assert res1.webhook_response["status_code"] == 202
    assert res1.webhook_response["body"]["status"] == "awaiting_slack_approval"
    assert res1.webhook_response["body"]["icp_score"] >= 70
    approval_id = res1.webhook_response["body"]["approval_id"]

    state1 = _get_state(sandbox_base_url)
    assert len(state1["deals"]) == 0
    assert approval_id in state1["approvals"]
    assert state1["approvals"][approval_id]["status"] == "pending"

    # Step 2: Re-triggering while still pending must NOT create a deal
    resume_payload = {**lead, "approval_id": approval_id}
    res_wait = runner.run_workflow(
        WF_DEMO1, trigger_payload=resume_payload, trigger_headers=_sign_body(resume_payload)
    )
    assert res_wait.webhook_response["status_code"] == 202
    assert len(_get_state(sandbox_base_url)["deals"]) == 0

    # Step 3: Reviewer approves in Slack
    _HTTP.post(
        f"{sandbox_base_url}/slack/approvals/{approval_id}/decide",
        json={"decision": "approved", "reviewer": "cro@company.com", "reason": "Strategic FinTech fit"},
    ).raise_for_status()

    # Step 4: Resume workflow -> upserts HubSpot Contact + Deal + v4 Association
    res2 = runner.run_workflow(
        WF_DEMO1, trigger_payload=resume_payload, trigger_headers=_sign_body(resume_payload)
    )
    assert res2.webhook_response["status_code"] == 200
    assert res2.webhook_response["body"]["status"] == "synced_with_deal"
    contact_id = res2.webhook_response["body"]["contact_id"]
    deal_id = res2.webhook_response["body"]["deal_id"]

    state2 = _get_state(sandbox_base_url)
    assert len(state2["contacts"]) == 1
    assert len(state2["deals"]) == 1
    assert state2["contacts"][contact_id]["properties"]["lifecyclestage"] == "salesqualifiedlead"
    assert state2["deals"][deal_id]["properties"]["amount"] == "90000"
    assert state2["deals"][deal_id]["properties"]["approved_by"] == "cro@company.com"
    assert len(state2["associations"]) == 1
    assert state2["associations"][0]["fromObjectId"] == deal_id
    assert state2["associations"][0]["toObjectId"] == contact_id


def test_demo1_high_value_slack_rejection_logs_note_no_deal(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    lead = {
        "email": "cto@enterprise-fin.io",
        "first_name": "Marcus",
        "last_name": "Cole",
        "job_title": "CTO",
        "campaign": "q4_exec_webinar",
        "estimated_budget": 120000,
    }
    res1 = runner.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=_sign_body(lead))
    approval_id = res1.webhook_response["body"]["approval_id"]

    _HTTP.post(
        f"{sandbox_base_url}/slack/approvals/{approval_id}/decide",
        json={"decision": "rejected", "reviewer": "revops@company.com", "reason": "Existing channel partner"},
    ).raise_for_status()

    resume = {**lead, "approval_id": approval_id}
    res2 = runner.run_workflow(WF_DEMO1, trigger_payload=resume, trigger_headers=_sign_body(resume))
    assert res2.webhook_response["status_code"] == 200
    assert res2.webhook_response["body"]["status"] == "rejected_no_deal"

    state = _get_state(sandbox_base_url)
    assert len(state["contacts"]) == 1
    assert len(state["deals"]) == 0
    assert len(state["notes"]) == 1
    note_body = next(iter(state["notes"].values()))["properties"]["hs_note_body"]
    assert "Existing channel partner" in note_body


def test_demo1_standard_auto_sync_and_idempotency_and_nurture_contact_only(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    std_lead = {
        "email": "ops@smb-studio.co",
        "first_name": "Maya",
        "last_name": "Lin",
        "job_title": "Operations Manager",
        "campaign": "inbound_seo",
        "estimated_budget": 12000,
    }
    # Replay exact same webhook 3 times -> must stay 1 Contact, 1 Deal, 1 Association
    for _ in range(3):
        res = runner.run_workflow(
            WF_DEMO1, trigger_payload=std_lead, trigger_headers=_sign_body(std_lead)
        )
        assert res.webhook_response["status_code"] == 200
        assert res.webhook_response["body"]["status"] == "synced_with_deal"
        assert res.webhook_response["body"]["tier"] == "STANDARD"

    state = _get_state(sandbox_base_url)
    assert len(state["contacts"]) == 1
    assert len(state["deals"]) == 1
    assert len(state["associations"]) == 1

    # Nurture / freemail lead -> Contact only, zero new deals
    nurture_lead = {
        "email": "student.dev@gmail.com",
        "first_name": "Alex",
        "last_name": "Ramos",
        "job_title": "Student",
        "campaign": "blog_newsletter",
        "estimated_budget": 0,
    }
    res_n = runner.run_workflow(
        WF_DEMO1, trigger_payload=nurture_lead, trigger_headers=_sign_body(nurture_lead)
    )
    assert res_n.webhook_response["status_code"] == 200
    assert res_n.webhook_response["body"]["status"] == "synced_contact_only"
    assert res_n.webhook_response["body"]["tier"] == "NURTURE"

    state_after = _get_state(sandbox_base_url)
    assert len(state_after["contacts"]) == 2
    assert len(state_after["deals"]) == 1


# ======================================================================
# 3. Demo 1 — Transient Retry, DLQ Capture, Replay Worker & Poison Pill
# ======================================================================
def test_demo1_transient_enrichment_503_retries_and_succeeds(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Fail first 2 calls to /enrich/lead with 503; 3rd attempt succeeds
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/enrich/lead", "status_code": 503, "remaining": 2, "message": "Upstream overloaded"},
    ).raise_for_status()

    lead = {
        "email": "growth@smb-studio.co",
        "first_name": "Jordan",
        "last_name": "Patel",
        "job_title": "Operations Manager",
        "campaign": "partner_referral",
        "estimated_budget": 10000,
    }
    res = runner.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=_sign_body(lead))
    assert res.webhook_response["status_code"] == 200
    assert res.webhook_response["body"]["status"] == "synced_with_deal"

    enrich_run = next(r for r in res.node_runs if r.node_name == "Enrich Lead API")
    assert enrich_run.http_attempts == 3

    state = _get_state(sandbox_base_url)
    assert len(state["dlq_events"]) == 0
    assert len(state["deals"]) == 1


def test_demo1_hubspot_outage_captures_dlq_and_worker_replays_to_recovery(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Inject persistent 500 on HubSpot Deals endpoint
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/crm/v3/objects/deals", "status_code": 500, "remaining": -1, "message": "HubSpot 500 outage"},
    ).raise_for_status()

    lead = {
        "email": "ops.lead@smb-studio.co",
        "first_name": "Sam",
        "last_name": "Rivera",
        "job_title": "Operations Manager",
        "campaign": "q4_paid_search",
        "estimated_budget": 14000,
    }
    res = runner.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=_sign_body(lead))
    assert res.webhook_response["status_code"] == 502
    assert res.webhook_response["body"]["status"] == "queued_to_dlq"
    dlq_id = res.webhook_response["body"]["dlq_event_id"]

    state_err = _get_state(sandbox_base_url)
    assert len(state_err["dlq_events"]) == 1
    assert state_err["dlq_events"][dlq_id]["status"] == "pending"
    assert any(m["channel"] == "#revops-alerts" for m in state_err["slack_messages"])
    assert len(state_err["deals"]) == 0

    # Clear HubSpot outage and execute Demo 1b DLQ Retry Worker
    _HTTP.delete(f"{sandbox_base_url}/admin/faults").raise_for_status()
    worker_res = runner.run_workflow(WF_DEMO1B)
    assert len(worker_res.errors) == 0

    state_recovered = _get_state(sandbox_base_url)
    assert state_recovered["dlq_events"][dlq_id]["status"] == "resolved"
    assert len(state_recovered["contacts"]) == 1
    assert len(state_recovered["deals"]) == 1
    deal = next(iter(state_recovered["deals"].values()))
    assert deal["properties"]["replayed_from_dlq"] == "true"
    assert len(state_recovered["associations"]) == 1


def test_demo1b_poison_pill_escalation_and_skips_400_events(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Seed 1 non-retryable 400 validation event + 1 retryable 500 event
    bad_lead = {"email": "invalid-email"}
    runner.run_workflow(WF_DEMO1, trigger_payload=bad_lead, trigger_headers=_sign_body(bad_lead))

    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/crm/v3/objects/contacts", "status_code": 500, "remaining": -1, "message": "Permanent CRM schema fault"},
    ).raise_for_status()

    good_lead = {
        "email": "poison@smb-studio.co",
        "first_name": "Priya",
        "last_name": "Nair",
        "job_title": "Operations Manager",
        "campaign": "q4_retarget",
        "estimated_budget": 11000,
    }
    res = runner.run_workflow(WF_DEMO1, trigger_payload=good_lead, trigger_headers=_sign_body(good_lead))
    dlq_500_id = res.webhook_response["body"]["dlq_event_id"]

    # Run worker 4 more times with DLQ_IGNORE_SCHEDULE=true until attempt_count == max_attempts (5)
    runner.env["DLQ_IGNORE_SCHEDULE"] = "true"
    for _ in range(4):
        runner.run_workflow(WF_DEMO1B)

    state = _get_state(sandbox_base_url)
    assert state["dlq_events"][dlq_500_id]["status"] == "poison_pill"
    assert state["dlq_events"][dlq_500_id]["attempt_count"] == 5
    assert any(m["channel"] == "#revops-escalations" for m in state["slack_messages"])

    # Verify the 400 validation event was NOT mutated or promoted to poison_pill
    ev_400 = next(ev for eid, ev in state["dlq_events"].items() if eid != dlq_500_id)
    assert ev_400["http_status"] == 400
    assert ev_400["attempt_count"] == 1


# ======================================================================
# 4. Demo 2 — Paid Ads Spend + Multi-Touch Attribution + Anomaly Alerting
# ======================================================================
def test_demo2_hmac_and_negative_spend_validation(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    bad_sig = runner.run_workflow(
        WF_DEMO2,
        trigger_payload={"event_kind": "ad_spend_daily", "campaign_id": "c1", "spend_date": "2026-12-20", "spend_usd": 100},
        trigger_headers={"x-webhook-signature": "sha256=invalid"},
    )
    assert bad_sig.webhook_response["status_code"] == 401

    neg_spend = {
        "event_kind": "ad_spend_daily",
        "platform": "google_ads",
        "campaign_id": "camp_bad",
        "spend_date": "2026-12-20",
        "cost_micros": -5000000,
    }
    res = runner.run_workflow(WF_DEMO2, trigger_payload=neg_spend, trigger_headers=_sign_body(neg_spend))
    assert res.webhook_response["status_code"] == 400
    state = _get_state(sandbox_base_url)
    assert len(state["ad_spend"]) == 0
    assert len(state["dlq_events"]) == 1


def test_demo2_spend_idempotency_and_zero_conversion_guards(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    spend_v1 = {
        "event_kind": "ad_spend_daily",
        "platform": "google_ads",
        "campaign_id": "camp_google_q4",
        "campaign_name": "Q4 High-Intent Search",
        "spend_date": "2026-12-20",
        "cost_micros": 1250000000,  # $1,250.00
        "clicks": 250,
        "impressions": 14000,
        "target_cpa_usd": 1000,
    }
    res1 = runner.run_workflow(WF_DEMO2, trigger_payload=spend_v1, trigger_headers=_sign_body(spend_v1))
    assert res1.webhook_response["status_code"] == 200
    body1 = res1.webhook_response["body"]
    assert body1["total_spend_usd"] == 1250.0
    assert body1["cpl"] is None
    assert body1["cac"] is None
    assert body1["roas"] == 0.0

    # Re-sync updated spend for SAME date -> updates existing record instead of double-counting
    spend_v2 = {**spend_v1, "cost_micros": 1500000000}  # $1,500.00
    res2 = runner.run_workflow(WF_DEMO2, trigger_payload=spend_v2, trigger_headers=_sign_body(spend_v2))
    assert res2.webhook_response["status_code"] == 200
    assert res2.webhook_response["body"]["total_spend_usd"] == 1500.0

    state = _get_state(sandbox_base_url)
    assert len(state["ad_spend"]) == 1


def test_demo2_multitouch_attribution_out_of_order_and_roas_and_cpa_anomaly(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    email = "vp.growth@acmecorp.com"

    # Touch 1 (Dec 10): Meta Ads lead form (contact-only)
    t1 = {
        "event_kind": "conversion_event",
        "email": email,
        "first_name": "Devon",
        "last_name": "Brooks",
        "company": "Acme Cloud Logistics",
        "utm_source": "meta",
        "utm_campaign": "camp_meta_retarget",
        "campaign_id": "camp_meta_retarget",
        "fbclid": "fb.1.1733824800.abc",
        "event_type": "lead_form",
        "event_timestamp": "2026-12-10T10:00:00Z",
    }
    r1 = runner.run_workflow(WF_DEMO2, trigger_payload=t1, trigger_headers=_sign_body(t1))
    assert r1.webhook_response["status_code"] == 200
    assert r1.webhook_response["body"]["status"] == "attribution_synced_contact_only"
    assert r1.webhook_response["body"]["first_touch"]["channel"] == "meta_ads"

    # Touch 2 (Dec 17): LinkedIn Ads demo booked with deal value $24,000
    t2 = {
        "event_kind": "conversion_event",
        "email": email,
        "utm_source": "linkedin",
        "campaign_id": "camp_li_abm",
        "li_fat_id": "li_998877",
        "event_type": "demo_booked",
        "deal_value": 24000,
        "event_timestamp": "2026-12-17T10:00:00Z",
    }
    r2 = runner.run_workflow(WF_DEMO2, trigger_payload=t2, trigger_headers=_sign_body(t2))
    assert r2.webhook_response["status_code"] == 200
    assert r2.webhook_response["body"]["status"] == "attribution_synced_with_deal"
    assert r2.webhook_response["body"]["first_touch"]["channel"] == "meta_ads"
    assert r2.webhook_response["body"]["last_touch"]["channel"] == "linkedin_ads"

    # Touch 3 (OUT-OF-ORDER EARLIER timestamp Dec 3): Google Ads gclid -> MUST backfill first_touch!
    t3 = {
        "event_kind": "conversion_event",
        "email": email,
        "gclid": "Cj0KCQiA_test_gclid",
        "campaign_id": "camp_google_q4",
        "event_type": "lead_form",
        "event_timestamp": "2026-12-03T10:00:00Z",
    }
    r3 = runner.run_workflow(WF_DEMO2, trigger_payload=t3, trigger_headers=_sign_body(t3))
    b3 = r3.webhook_response["body"]
    assert b3["first_touch"]["channel"] == "google_ads"
    assert b3["first_touch"]["campaign_id"] == "camp_google_q4"
    assert b3["last_touch"]["channel"] == "linkedin_ads"
    assert b3["touchpoint_count"] == 3

    # Duplicate replay of Touch 3 must NOT inflate touchpoint_count
    r3_dup = runner.run_workflow(WF_DEMO2, trigger_payload=t3, trigger_headers=_sign_body(t3))
    assert r3_dup.webhook_response["body"]["touchpoint_count"] == 3

    # Verify weight conservation (sum == 1.0) and time-decay recency ordering
    lin = b3["linear"]["by_channel"]
    td = b3["time_decay"]["by_channel"]
    assert abs(sum(lin.values()) - 1.0) < 1e-6
    assert abs(sum(td.values()) - 1.0) < 1e-6
    assert td["linkedin_ads"] > td["meta_ads"] > td["google_ads"]

    # Touch 4: Close-won deal on Dec 17 -> moves stage to closedwon
    t4 = {
        "event_kind": "conversion_event",
        "email": email,
        "utm_source": "linkedin",
        "campaign_id": "camp_li_abm",
        "event_type": "deal_closed_won",
        "deal_value": 24000,
        "event_timestamp": "2026-12-17T18:00:00Z",
    }
    r4 = runner.run_workflow(WF_DEMO2, trigger_payload=t4, trigger_headers=_sign_body(t4))
    assert r4.webhook_response["status_code"] == 200

    # Sync Google Ads daily spend for camp_google_q4 ($500) -> computes fractional ROAS & CAC
    spend_google = {
        "event_kind": "ad_spend_daily",
        "platform": "google_ads",
        "campaign_id": "camp_google_q4",
        "campaign_name": "Q4 High-Intent Search",
        "spend_date": "2026-12-17",
        "cost_micros": 500000000,  # $500.00
        "clicks": 180,
        "impressions": 9500,
        "target_cpa_usd": 4000,
    }
    r_spend = runner.run_workflow(
        WF_DEMO2, trigger_payload=spend_google, trigger_headers=_sign_body(spend_google)
    )
    sb = r_spend.webhook_response["body"]
    assert 2000.0 < sb["attributed_revenue_usd"] < 2300.0
    assert sb["roas"] > 4.0
    assert 5000.0 < sb["cac"] < 6500.0
    assert sb["cpa_anomaly"] is False

    # Sync an inefficient campaign ($1,800 spend, 0 conversions, target_cpa=$200 -> threshold=$400) -> CPA Anomaly Alert!
    bad_spend = {
        "event_kind": "ad_spend_daily",
        "platform": "meta_ads",
        "campaign_id": "camp_meta_broad_waste",
        "campaign_name": "Broad Awareness Test",
        "spend_date": "2026-12-17",
        "spend_usd": 1800.0,
        "clicks": 310,
        "impressions": 42000,
        "target_cpa_usd": 200,
    }
    r_anom = runner.run_workflow(
        WF_DEMO2, trigger_payload=bad_spend, trigger_headers=_sign_body(bad_spend)
    )
    assert r_anom.webhook_response["status_code"] == 200
    assert r_anom.webhook_response["body"]["cpa_anomaly"] is True

    state = _get_state(sandbox_base_url)
    assert any(m["channel"] == "#growth-alerts" for m in state["slack_messages"])
    assert len(state["deals"]) == 1
    assert len(state["associations"]) == 1


def test_demo1b_multi_item_batch_dlq_replay_preserves_item_isolation(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/crm/v3/objects/deals", "status_code": 500, "remaining": -1},
    ).raise_for_status()

    leads = [
        {
            "email": "lead.one@smb-studio.co",
            "first_name": "One",
            "last_name": "Alpha",
            "job_title": "Operations Manager",
            "campaign": "batch_test_a",
            "estimated_budget": 11000,
        },
        {
            "email": "lead.two@smb-studio.co",
            "first_name": "Two",
            "last_name": "Beta",
            "job_title": "Operations Manager",
            "campaign": "batch_test_b",
            "estimated_budget": 15000,
        },
    ]
    for ld in leads:
        res = runner.run_workflow(WF_DEMO1, trigger_payload=ld, trigger_headers=_sign_body(ld))
        assert res.webhook_response["status_code"] == 502

    _HTTP.delete(f"{sandbox_base_url}/admin/faults").raise_for_status()
    worker_res = runner.run_workflow(WF_DEMO1B)
    assert len(worker_res.errors) == 0

    state = _get_state(sandbox_base_url)
    assert len(state["contacts"]) == 2
    assert len(state["deals"]) == 2
    assert len(state["associations"]) == 2
    assert all(ev["status"] == "resolved" for ev in state["dlq_events"].values())
    deal_emails = {d["properties"]["primary_contact_email"] for d in state["deals"].values()}
    assert deal_emails == {"lead.one@smb-studio.co", "lead.two@smb-studio.co"}


def test_demo2_hubspot_runtime_500_routes_to_dlq_502(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/crm/v3/objects/p_ad_spend", "status_code": 500, "remaining": -1},
    ).raise_for_status()

    spend = {
        "event_kind": "ad_spend_daily",
        "platform": "meta_ads",
        "campaign_id": "camp_meta_outage",
        "spend_date": "2026-12-21",
        "spend_usd": 450.0,
    }
    res = runner.run_workflow(WF_DEMO2, trigger_payload=spend, trigger_headers=_sign_body(spend))
    assert res.webhook_response["status_code"] == 502
    assert res.webhook_response["body"]["status"] == "queued_to_dlq"

    state = _get_state(sandbox_base_url)
    assert len(state["dlq_events"]) == 1
    ev = next(iter(state["dlq_events"].values()))
    assert ev["workflow_name"] == "02-paid-ads-hubspot-attribution"
    assert ev["http_status"] == 500


# ======================================================================
# 5. Deep Edge-Case, Real-n8n Fidelity & Concurrency Regression Tests
# ======================================================================
def test_demo1_raw_body_binary_hmac_with_float_and_malformed_json(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Exact raw bytes with pretty formatting + float 12000.0 (which JSON.stringify would alter to 12000)
    raw_pretty = '{\n  "email": "float.test@smb-studio.co",\n  "first_name": "Float",\n  "last_name": "Tester",\n  "job_title": "Operations Manager",\n  "campaign": "raw_hmac_test",\n  "estimated_budget": 12000.0\n}'
    sig = hmac.new(HMAC_SECRET.encode("utf-8"), raw_pretty.encode("utf-8"), hashlib.sha256).hexdigest()
    res = runner.run_workflow(
        WF_DEMO1,
        trigger_raw_body=raw_pretty,
        trigger_headers={"x-webhook-signature": f"sha256={sig}"},
    )
    assert res.webhook_response is not None
    assert res.webhook_response["status_code"] == 200
    assert res.webhook_response["body"]["status"] == "synced_with_deal"

    # Valid HMAC over malformed JSON must return 400 + capture to DLQ cleanly without crashing
    bad_raw = "{not valid json"
    bad_sig = hmac.new(HMAC_SECRET.encode("utf-8"), bad_raw.encode("utf-8"), hashlib.sha256).hexdigest()
    res_bad = runner.run_workflow(
        WF_DEMO1,
        trigger_raw_body=bad_raw,
        trigger_headers={"x-webhook-signature": f"sha256={bad_sig}"},
    )
    assert res_bad.webhook_response is not None
    assert res_bad.webhook_response["status_code"] == 400
    assert res_bad.webhook_response["body"]["status"] == "invalid_payload"
    state = _get_state(sandbox_base_url)
    assert len(state["dlq_events"]) == 1


def test_demo1_enrichment_persistent_503_dlq_no_unexecuted_node_crash_and_fail_closed_replay(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Persistent 503 on Enrich Lead API (before Score ICP or Prepare HubSpot ever execute)
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/enrich/lead", "status_code": 503, "remaining": -1, "message": "Enrichment down"},
    ).raise_for_status()

    lead = {
        "email": "ceo@enterprise-fin.io",
        "first_name": "Avery",
        "last_name": "Stone",
        "job_title": "CEO",
        "campaign": "q4_exec_outreach",
        "estimated_budget": 95000,
    }
    res = runner.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=_sign_body(lead))
    assert res.webhook_response is not None
    assert res.webhook_response["status_code"] == 502
    dlq_id = res.webhook_response["body"]["dlq_event_id"]

    state_err = _get_state(sandbox_base_url)
    ev = state_err["dlq_events"][dlq_id]
    assert ev["http_status"] == 503
    assert ev["failed_node"] == "Enrich Lead API"
    assert ev["original_payload"]["needs_enrichment"] is True

    # Clear fault and run 01b: unscored lead must fail-closed (Contact only, 0 Deals — never bypasses HITL gate!)
    _HTTP.delete(f"{sandbox_base_url}/admin/faults").raise_for_status()
    worker_res = runner.run_workflow(WF_DEMO1B)
    assert len(worker_res.errors) == 0

    state_after = _get_state(sandbox_base_url)
    assert state_after["dlq_events"][dlq_id]["status"] == "resolved"
    assert len(state_after["contacts"]) == 1
    assert len(state_after["deals"]) == 0


def test_demo1b_mixed_batch_nurture_rejected_existing_and_new_preserves_deal_eligibility_and_lineage(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # 1) Pre-create one existing STANDARD contact so 01b exercises BOTH PATCH and POST contact paths in one batch
    std_existing = {
        "email": "existing.std@smb-studio.co",
        "first_name": "Pat",
        "last_name": "Existing",
        "job_title": "Operations Manager",
        "campaign": "mix_existing",
        "estimated_budget": 13000,
    }
    _HTTP.post(
        f"{sandbox_base_url}/crm/v3/objects/contacts",
        headers={"Authorization": f"Bearer {DEFAULT_HUBSPOT_TOKEN}"},
        json={"properties": {"email": std_existing["email"], "firstname": "Pat"}},
    ).raise_for_status()

    # 2) Seed 400 non-retryable validation event
    bad_lead = {"email": "bad-format"}
    runner.run_workflow(WF_DEMO1, trigger_payload=bad_lead, trigger_headers=_sign_body(bad_lead))

    # 3) Prepare a HIGH_VALUE lead and reject it in Slack BEFORE injecting Contact 500 outage
    rej_lead = {
        "email": "rejected.vp@enterprise-fin.io",
        "first_name": "Dana",
        "last_name": "Reject",
        "job_title": "VP Finance",
        "campaign": "mix_reject",
        "estimated_budget": 80000,
    }
    r_hv = runner.run_workflow(WF_DEMO1, trigger_payload=rej_lead, trigger_headers=_sign_body(rej_lead))
    apr_id = r_hv.webhook_response["body"]["approval_id"]
    _HTTP.post(
        f"{sandbox_base_url}/slack/approvals/{apr_id}/decide",
        json={"decision": "rejected", "reviewer": "revops@company.com", "reason": "Competitor account"},
    ).raise_for_status()

    # 4) Inject HubSpot Contact 500 outage and send 4 diverse leads -> all 4 capture to DLQ
    _HTTP.post(
        f"{sandbox_base_url}/admin/faults",
        json={"path_prefix": "/crm/v3/objects/contacts", "status_code": 500, "remaining": -1},
    ).raise_for_status()

    nurture_lead = {
        "email": "hobby.user@gmail.com",
        "first_name": "Chris",
        "last_name": "Nurture",
        "job_title": "Student",
        "campaign": "mix_nurture",
        "estimated_budget": 0,
    }
    std_new = {
        "email": "new.std@smb-studio.co",
        "first_name": "Taylor",
        "last_name": "New",
        "job_title": "Operations Manager",
        "campaign": "mix_new",
        "estimated_budget": 16000,
    }
    rej_resume = {**rej_lead, "approval_id": apr_id}

    for payload in (nurture_lead, rej_resume, std_existing, std_new):
        res = runner.run_workflow(WF_DEMO1, trigger_payload=payload, trigger_headers=_sign_body(payload))
        assert res.webhook_response["status_code"] == 502

    # 5) Clear outage and run ONE single 01b worker execution across all 5 mixed DLQ items
    _HTTP.delete(f"{sandbox_base_url}/admin/faults").raise_for_status()
    worker_res = runner.run_workflow(WF_DEMO1B)
    assert len(worker_res.errors) == 0

    state = _get_state(sandbox_base_url)
    # 4 unique contacts synced (existing patched + 3 newly created)
    assert len(state["contacts"]) == 4
    # ONLY the 2 STANDARD leads should get Deals (NURTURE and REJECTED must have 0 Deals!)
    assert len(state["deals"]) == 2
    assert len(state["associations"]) == 2
    deal_emails = {d["properties"]["primary_contact_email"] for d in state["deals"].values()}
    assert deal_emails == {"existing.std@smb-studio.co", "new.std@smb-studio.co"}
    # Rejected lead got its HubSpot v3 rejection note with valid hs_timestamp & associationTypeId=202
    assert len(state["notes"]) == 1
    note = next(iter(state["notes"].values()))
    assert "Competitor account" in note["properties"]["hs_note_body"]
    assert note["associations"][0]["types"][0]["associationTypeId"] == 202
    # 4 resolved, 1 untouched 400
    statuses = [ev["status"] for ev in state["dlq_events"].values()]
    assert statuses.count("resolved") == 4
    assert statuses.count("pending") == 1


def test_demo1_concurrent_burst_and_409_conflict_self_healing(
    sandbox_base_url: str,
) -> None:
    _HTTP.post(f"{sandbox_base_url}/admin/reset", timeout=5.0).raise_for_status()
    env = {
        "WEBHOOK_HMAC_SECRET": HMAC_SECRET,
        "HUBSPOT_API_BASE": sandbox_base_url,
        "HUBSPOT_ACCESS_TOKEN": DEFAULT_HUBSPOT_TOKEN,
        "ENRICHMENT_API_BASE": sandbox_base_url,
        "ENRICHMENT_API_KEY": DEFAULT_ENRICH_TOKEN,
        "SLACK_WEBHOOK_URL": f"{sandbox_base_url}/slack/webhook",
        "SLACK_API_BASE": sandbox_base_url,
        "DLQ_API_BASE": sandbox_base_url,
        "DLQ_IGNORE_SCHEDULE": "false",
        "TARGET_CPA_USD": "250",
    }
    lead = {
        "email": "burst.lead@smb-studio.co",
        "first_name": "Burst",
        "last_name": "Concurrency",
        "job_title": "Operations Manager",
        "campaign": "concurrent_burst",
        "estimated_budget": 14000,
    }
    headers = _sign_body(lead)

    def _fire(_: int) -> int:
        r = N8nWorkflowRunner(env=env, retry_delay_scale=0.005)
        res = r.run_workflow(WF_DEMO1, trigger_payload=lead, trigger_headers=headers)
        return int(res.webhook_response["status_code"])

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        codes = list(pool.map(_fire, range(4)))

    assert all(c in (200, 502) for c in codes)
    assert 200 in codes

    # Also explicitly seed a 409 conflict DLQ event (simulated race) and verify 01b self-heals it
    _HTTP.post(
        f"{sandbox_base_url}/dlq/events",
        json={
            "workflow_name": "01-lead-enrichment-slack-hubspot-dlq",
            "failed_node": "Create HubSpot Contact",
            "correlation_id": "corr_409_race",
            "idempotency_key": next(iter(_get_state(sandbox_base_url)["contacts"].values()))["properties"]["external_idempotency_key"],
            "http_status": 409,
            "error_message": "HTTP 409: Contact already exists",
            "original_payload": {
                **lead,
                "tier": "STANDARD",
                "icp_score": 57,
                "deal_eligible": True,
                "proposed_deal_value": 14000,
                "company_name": "Harbor Creative Studio",
            },
            "max_attempts": 5,
            "initial_delay_seconds": 0,
        },
    ).raise_for_status()

    replay_runner = N8nWorkflowRunner(env=env, retry_delay_scale=0.005)
    worker_res = replay_runner.run_workflow(WF_DEMO1B)
    assert len(worker_res.errors) == 0

    state = _get_state(sandbox_base_url)
    assert len(state["contacts"]) == 1
    assert len(state["deals"]) == 1
    assert len(state["associations"]) == 1
    assert all(ev["status"] == "resolved" for ev in state["dlq_events"].values())


def test_demo2_null_and_empty_spend_rejected_400(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    for bad_val in (None, ""):
        payload = {
            "event_kind": "ad_spend_daily",
            "platform": "google_ads",
            "campaign_id": "camp_null_spend",
            "spend_date": "2026-12-20",
            "spend_usd": bad_val,
        }
        res = runner.run_workflow(
            WF_DEMO2, trigger_payload=payload, trigger_headers=_sign_body(payload)
        )
        assert res.webhook_response["status_code"] == 400
    state = _get_state(sandbox_base_url)
    assert len(state["ad_spend"]) == 0
    assert len(state["dlq_events"]) == 2


def test_demo2_multiday_spend_rollup_across_three_dates(
    runner: N8nWorkflowRunner, sandbox_base_url: str
) -> None:
    # Closed-won single-channel Google Ads deal worth $20,000
    conv = {
        "event_kind": "conversion_event",
        "email": "multiday@acmecorp.com",
        "first_name": "Morgan",
        "last_name": "Lee",
        "company": "Acme Cloud Logistics",
        "gclid": "Cj0KCQiA_multiday",
        "campaign_id": "camp_google_multiday",
        "event_type": "deal_closed_won",
        "deal_value": 20000,
        "event_timestamp": "2026-12-17T12:00:00Z",
    }
    r_c = runner.run_workflow(WF_DEMO2, trigger_payload=conv, trigger_headers=_sign_body(conv))
    assert r_c.webhook_response["status_code"] == 200

    # Sync 3 separate dates ($400 + $600 + $500 = $1,500), then update Dec 16 to $500 -> $1,400 total
    for spend_date, amount in [
        ("2026-12-15", 400.0),
        ("2026-12-16", 600.0),
        ("2026-12-17", 500.0),
        ("2026-12-16", 500.0),
    ]:
        ev = {
            "event_kind": "ad_spend_daily",
            "platform": "google_ads",
            "campaign_id": "camp_google_multiday",
            "spend_date": spend_date,
            "spend_usd": amount,
            "clicks": 100,
            "impressions": 5000,
            "target_cpa_usd": 2000,
        }
        r_s = runner.run_workflow(WF_DEMO2, trigger_payload=ev, trigger_headers=_sign_body(ev))
        assert r_s.webhook_response["status_code"] == 200

    final_body = r_s.webhook_response["body"]
    assert final_body["total_spend_usd"] == 1400.0
    assert final_body["attributed_revenue_usd"] == 20000.0
    assert abs(final_body["roas"] - round(20000.0 / 1400.0, 4)) < 1e-6
    assert final_body["cac"] == 1400.0

    state = _get_state(sandbox_base_url)
    assert len(state["ad_spend"]) == 3


def test_strict_n8n_harness_and_hubspot_search_contracts(sandbox_base_url: str) -> None:
    # 1) Harness must reject Array returns in runOnceForEachItem (matching real n8n v1.x)
    with pytest.raises(WorkflowExecutionError, match="single object"):
        _call_node_harness(
            {
                "action": "code",
                "mode": "runOnceForEachItem",
                "jsCode": "return [{ json: { bad: true } }];",
                "items": [{"json": {"a": 1}}],
                "nodeOutputs": {},
                "env": {},
            }
        )

    # 2) Harness must throw when referencing an unexecuted node via $('...').first(), while exposing .isExecuted
    with pytest.raises(WorkflowExecutionError, match="hasn't been executed"):
        _call_node_harness(
            {
                "action": "code",
                "mode": "runOnceForAllItems",
                "jsCode": "return [{ json: $('NeverExecuted').first().json }];",
                "items": [{"json": {}}],
                "nodeOutputs": {},
                "env": {},
            }
        )
    ok = _call_node_harness(
        {
            "action": "code",
            "mode": "runOnceForAllItems",
            "jsCode": "return [{ json: { ran: $('NeverExecuted').isExecuted } }];",
            "items": [{"json": {}}],
            "nodeOutputs": {},
            "env": {},
        }
    )
    assert ok["items"][0]["json"]["ran"] is False

    # 3) HubSpot v3 search must omit custom properties when `properties[]` is not requested
    _HTTP.post(f"{sandbox_base_url}/admin/reset", timeout=5.0).raise_for_status()
    _HTTP.post(
        f"{sandbox_base_url}/crm/v3/objects/contacts",
        headers={"Authorization": f"Bearer {DEFAULT_HUBSPOT_TOKEN}"},
        json={"properties": {"email": "propcheck@acmecorp.com", "touchpoint_history_json": "[1]"}},
    ).raise_for_status()
    default_search = _HTTP.post(
        f"{sandbox_base_url}/crm/v3/objects/contacts/search",
        headers={"Authorization": f"Bearer {DEFAULT_HUBSPOT_TOKEN}"},
        json={"filterGroups": [{"filters": [{"propertyName": "email", "operator": "EQ", "value": "propcheck@acmecorp.com"}]}]},
    ).json()
    assert "touchpoint_history_json" not in default_search["results"][0]["properties"]
    explicit_search = _HTTP.post(
        f"{sandbox_base_url}/crm/v3/objects/contacts/search",
        headers={"Authorization": f"Bearer {DEFAULT_HUBSPOT_TOKEN}"},
        json={
            "filterGroups": [{"filters": [{"propertyName": "email", "operator": "EQ", "value": "propcheck@acmecorp.com"}]}],
            "properties": ["touchpoint_history_json"],
        },
    ).json()
    assert explicit_search["results"][0]["properties"]["touchpoint_history_json"] == "[1]"



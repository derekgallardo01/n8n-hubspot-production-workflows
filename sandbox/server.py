"""Local sandbox API server emulating HubSpot CRM v3/v4, Slack, Lead Enrichment, and DLQ.

Designed for deterministic, credential-free end-to-end testing of n8n + HubSpot workflows.
Supports configurable fault injection (transient 503/429 and persistent 500 outages)
so retry logic, dead-letter queuing, and replay workers can be verified against live HTTP calls.
"""

from __future__ import annotations

import copy
import threading
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

DEFAULT_HUBSPOT_TOKEN = "pat-sandbox-demo-token"
DEFAULT_ENRICH_TOKEN = "enrich-sandbox-demo-key"


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


class SandboxStore:
    """Thread-safe in-memory state store for the local sandbox server."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.reset()

    def reset(self) -> None:
        with self._lock:
            self._seq = 1000
            self.contacts: dict[str, dict[str, Any]] = {}
            self.deals: dict[str, dict[str, Any]] = {}
            self.notes: dict[str, dict[str, Any]] = {}
            self.ad_spend: dict[str, dict[str, Any]] = {}
            self.associations: list[dict[str, Any]] = []
            self.slack_messages: list[dict[str, Any]] = []
            self.approvals: dict[str, dict[str, Any]] = {}
            self.dlq_events: dict[str, dict[str, Any]] = {}
            self.faults: list[dict[str, Any]] = []
            self.request_log: list[dict[str, Any]] = []

    def next_id(self, prefix: str = "") -> str:
        with self._lock:
            self._seq += 1
            return f"{prefix}{self._seq}" if prefix else str(self._seq)

    def check_fault(self, method: str, path: str) -> dict[str, Any] | None:
        with self._lock:
            for fault in list(self.faults):
                m_match = fault.get("method", "ANY") in ("ANY", method.upper())
                p_match = path.startswith(fault["path_prefix"])
                if m_match and p_match:
                    rem = fault.get("remaining", -1)
                    if rem == 0:
                        continue
                    if rem > 0:
                        fault["remaining"] = rem - 1
                    return {
                        "status_code": int(fault.get("status_code", 500)),
                        "message": fault.get("message", "Injected sandbox fault"),
                    }
            return None

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(
                {
                    "contacts": self.contacts,
                    "deals": self.deals,
                    "notes": self.notes,
                    "ad_spend": self.ad_spend,
                    "associations": self.associations,
                    "slack_messages": self.slack_messages,
                    "approvals": self.approvals,
                    "dlq_events": self.dlq_events,
                    "faults": self.faults,
                    "request_count": len(self.request_log),
                }
            )


ENRICHMENT_FIXTURES: dict[str, dict[str, Any]] = {
    "enterprise-fin.io": {
        "company_name": "Meridian Financial Systems",
        "domain": "enterprise-fin.io",
        "employee_count": 850,
        "estimated_arr_usd": 48000000,
        "industry": "Financial Services",
        "tech_stack": ["HubSpot", "Snowflake", "Salesforce", "Slack", "AWS"],
        "hq_region": "US-East",
        "confidence_score": 0.96,
    },
    "acmecorp.com": {
        "company_name": "Acme Cloud Logistics",
        "domain": "acmecorp.com",
        "employee_count": 320,
        "estimated_arr_usd": 19000000,
        "industry": "B2B SaaS",
        "tech_stack": ["HubSpot", "Google Ads", "Meta Ads", "Looker"],
        "hq_region": "US-West",
        "confidence_score": 0.93,
    },
    "smb-studio.co": {
        "company_name": "Harbor Creative Studio",
        "domain": "smb-studio.co",
        "employee_count": 42,
        "estimated_arr_usd": 3200000,
        "industry": "Marketing Agency",
        "tech_stack": ["HubSpot", "Slack", "Webflow"],
        "hq_region": "US-South",
        "confidence_score": 0.88,
    },
    "indie-hobby.org": {
        "company_name": "Indie Hobby Collective",
        "domain": "indie-hobby.org",
        "employee_count": 4,
        "estimated_arr_usd": 120000,
        "industry": "Non-Profit",
        "tech_stack": ["WordPress"],
        "hq_region": "US-Midwest",
        "confidence_score": 0.72,
    },
}

FREEMAIL_DOMAINS = {"gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "icloud.com"}


DEFAULT_CONTACT_SEARCH_PROPS = {
    "email",
    "firstname",
    "lastname",
    "createdate",
    "lastmodifieddate",
    "hs_object_id",
}
DEFAULT_DEAL_SEARCH_PROPS = {
    "dealname",
    "dealstage",
    "amount",
    "pipeline",
    "createdate",
    "lastmodifieddate",
    "hs_object_id",
}
DEFAULT_CUSTOM_SEARCH_PROPS = {
    "createdate",
    "lastmodifieddate",
    "hs_object_id",
}


def _project_search_object(
    obj: dict[str, Any],
    default_props: set[str],
    requested_props: list[str] | None,
) -> dict[str, Any]:
    """Mirror real HubSpot CRM v3 Search behavior: only return default + explicitly requested properties."""
    out = copy.deepcopy(obj)
    allowed = set(default_props)
    if requested_props:
        allowed.update(str(p) for p in requested_props)
    props = out.get("properties", {})
    projected = {k: v for k, v in props.items() if k in allowed}
    projected.setdefault("hs_object_id", out["id"])
    out["properties"] = projected
    return out


def _paginate_search_results(
    matches: list[dict[str, Any]], payload: dict[str, Any]
) -> dict[str, Any]:
    """Mirror real HubSpot CRM v3 Search default limit=10 (max 100) and after cursor."""
    raw_limit = payload.get("limit", 10)
    try:
        limit = max(1, min(100, int(raw_limit)))
    except (TypeError, ValueError):
        limit = 10
    try:
        after = max(0, int(payload.get("after", 0) or 0))
    except (TypeError, ValueError):
        after = 0
    page = matches[after : after + limit]
    resp: dict[str, Any] = {"total": len(matches), "results": page}
    if after + limit < len(matches):
        resp["paging"] = {"next": {"after": str(after + limit)}}
    return resp


def _matches_filter_groups(
    obj: dict[str, Any], filter_groups: list[dict[str, Any]]
) -> bool:
    if not filter_groups:
        return True
    props = obj.get("properties", {})
    for group in filter_groups:
        filters = group.get("filters", [])
        group_ok = True
        for flt in filters:
            prop_name = flt.get("propertyName", "")
            op = flt.get("operator", "EQ").upper()
            val = flt.get("value")
            actual = props.get(prop_name)
            if op == "EQ":
                if str(actual if actual is not None else "").lower() != str(val if val is not None else "").lower():
                    group_ok = False
                    break
            elif op == "NEQ":
                if str(actual if actual is not None else "").lower() == str(val if val is not None else "").lower():
                    group_ok = False
                    break
            elif op == "CONTAINS_TOKEN":
                if str(val or "").lower() not in str(actual or "").lower():
                    group_ok = False
                    break
            elif op == "HAS_PROPERTY":
                if actual is None or actual == "":
                    group_ok = False
                    break
            else:
                group_ok = False
                break
        if group_ok:
            return True
    return False


def create_app(
    hubspot_token: str = DEFAULT_HUBSPOT_TOKEN,
    enrichment_token: str = DEFAULT_ENRICH_TOKEN,
) -> FastAPI:
    app = FastAPI(title="n8n + HubSpot Local Sandbox API", version="1.0.0")
    store = SandboxStore()
    app.state.store = store

    def _require_bearer(auth_header: str | None, expected: str, service: str) -> None:
        if not auth_header or not auth_header.startswith("Bearer "):
            raise HTTPException(status_code=401, detail=f"Missing {service} Bearer token")
        token = auth_header.split(" ", 1)[1].strip()
        if token != expected:
            raise HTTPException(status_code=403, detail=f"Invalid {service} Bearer token")

    @app.middleware("http")
    async def fault_and_log_middleware(request: Request, call_next: Any) -> Any:
        path = request.url.path
        method = request.method
        if not path.startswith("/admin") and path != "/health":
            with store._lock:
                store.request_log.append(
                    {"ts": _iso(_utc_now()), "method": method, "path": path}
                )
            fault = store.check_fault(method, path)
            if fault is not None:
                return JSONResponse(
                    status_code=fault["status_code"],
                    content={
                        "status": "error",
                        "message": fault["message"],
                        "category": "INJECTED_SANDBOX_FAULT",
                    },
                )
        return await call_next(request)

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "service": "n8n-hubspot-sandbox", "ts": _iso(_utc_now())}

    # ------------------------------------------------------------------
    # Admin / Fault Injection / State Inspection
    # ------------------------------------------------------------------
    @app.post("/admin/faults")
    def add_fault(payload: dict[str, Any]) -> dict[str, Any]:
        if "path_prefix" not in payload:
            raise HTTPException(status_code=400, detail="path_prefix is required")
        entry = {
            "path_prefix": str(payload["path_prefix"]),
            "method": str(payload.get("method", "ANY")).upper(),
            "status_code": int(payload.get("status_code", 500)),
            "remaining": int(payload.get("remaining", -1)),
            "message": str(payload.get("message", "Injected sandbox fault")),
        }
        with store._lock:
            store.faults.append(entry)
        return {"added": entry, "active_faults": len(store.faults)}

    @app.delete("/admin/faults")
    def clear_faults() -> dict[str, Any]:
        with store._lock:
            store.faults.clear()
        return {"cleared": True}

    @app.post("/admin/reset")
    def reset_state() -> dict[str, Any]:
        store.reset()
        return {"reset": True}

    @app.get("/admin/state")
    def get_state() -> dict[str, Any]:
        return store.snapshot()

    # ------------------------------------------------------------------
    # Lead Enrichment API (Clearbit/Apollo style)
    # ------------------------------------------------------------------
    @app.get("/enrich/lead")
    def enrich_lead(
        email: str = Query(...),
        domain: str | None = Query(default=None),
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, enrichment_token, "Enrichment")
        resolved_domain = (domain or (email.split("@", 1)[1] if "@" in email else "")).strip().lower()
        if resolved_domain in ENRICHMENT_FIXTURES:
            data = copy.deepcopy(ENRICHMENT_FIXTURES[resolved_domain])
            data["is_freemail"] = False
            data["enriched_email"] = email.lower()
            return data
        if resolved_domain in FREEMAIL_DOMAINS:
            return {
                "company_name": "Personal / Freemail",
                "domain": resolved_domain,
                "employee_count": 1,
                "estimated_arr_usd": 0,
                "industry": "Consumer",
                "tech_stack": [],
                "hq_region": "Unknown",
                "confidence_score": 0.4,
                "is_freemail": True,
                "enriched_email": email.lower(),
            }
        # Generic B2B corporate fallback
        company_guess = resolved_domain.split(".")[0].replace("-", " ").title() or "Unknown Corp"
        return {
            "company_name": f"{company_guess} Inc.",
            "domain": resolved_domain,
            "employee_count": 75,
            "estimated_arr_usd": 6500000,
            "industry": "Technology",
            "tech_stack": ["HubSpot", "Google Workspace"],
            "hq_region": "US",
            "confidence_score": 0.80,
            "is_freemail": False,
            "enriched_email": email.lower(),
        }

    # ------------------------------------------------------------------
    # Slack Incoming Webhook + Interactive Approval Store
    # ------------------------------------------------------------------
    @app.post("/slack/webhook")
    def slack_webhook(payload: dict[str, Any]) -> dict[str, Any]:
        msg_id = store.next_id("msg_")
        now = _iso(_utc_now())
        record = {
            "id": msg_id,
            "ts": now,
            "channel": payload.get("channel", "#revops-approvals"),
            "text": payload.get("text", ""),
            "blocks": payload.get("blocks", []),
            "metadata": payload.get("metadata", {}),
        }
        approval_id = record["metadata"].get("approval_id")
        with store._lock:
            store.slack_messages.append(record)
            if approval_id:
                store.approvals[approval_id] = {
                    "approval_id": approval_id,
                    "status": "pending",
                    "created_at": now,
                    "message_id": msg_id,
                    "metadata": record["metadata"],
                    "decision_by": None,
                    "decision_reason": None,
                }
        return {"ok": True, "ts": now, "message_id": msg_id, "approval_id": approval_id}

    @app.post("/slack/approvals/{approval_id}/decide")
    def decide_approval(approval_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        decision = str(payload.get("decision", "")).lower()
        if decision not in ("approved", "rejected"):
            raise HTTPException(status_code=400, detail="decision must be 'approved' or 'rejected'")
        with store._lock:
            approval = store.approvals.get(approval_id)
            if not approval:
                raise HTTPException(status_code=404, detail=f"Approval {approval_id} not found")
            approval["status"] = decision
            approval["decision_by"] = payload.get("reviewer", "sales-ops@company.com")
            approval["decision_reason"] = payload.get("reason", "")
            approval["decided_at"] = _iso(_utc_now())
            return copy.deepcopy(approval)

    @app.get("/slack/approvals/{approval_id}")
    def get_approval(approval_id: str) -> dict[str, Any]:
        with store._lock:
            approval = store.approvals.get(approval_id)
            if not approval:
                raise HTTPException(status_code=404, detail=f"Approval {approval_id} not found")
            return copy.deepcopy(approval)

    # ------------------------------------------------------------------
    # HubSpot CRM v3 — Contacts
    # ------------------------------------------------------------------
    @app.post("/crm/v3/objects/contacts/search")
    def search_contacts(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        filter_groups = payload.get("filterGroups", [])
        requested_props = payload.get("properties")
        with store._lock:
            matches = [
                _project_search_object(c, DEFAULT_CONTACT_SEARCH_PROPS, requested_props)
                for c in store.contacts.values()
                if _matches_filter_groups(c, filter_groups)
            ]
        return _paginate_search_results(matches, payload)

    @app.post("/crm/v3/objects/contacts", status_code=201)
    def create_contact(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        email = str(props.get("email", "")).strip().lower()
        if not email:
            raise HTTPException(status_code=400, detail="Contact properties.email is required")
        props["email"] = email
        with store._lock:
            for existing in store.contacts.values():
                if existing["properties"].get("email", "").lower() == email:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Contact already exists. Existing ID: {existing['id']}",
                    )
            cid = store.next_id()
            now = _iso(_utc_now())
            obj = {"id": cid, "properties": props, "createdAt": now, "updatedAt": now}
            store.contacts[cid] = obj
            return copy.deepcopy(obj)

    @app.patch("/crm/v3/objects/contacts/{contact_id}")
    def update_contact(
        contact_id: str,
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        with store._lock:
            obj = store.contacts.get(contact_id)
            if not obj:
                raise HTTPException(status_code=404, detail=f"Contact {contact_id} not found")
            obj["properties"].update(props)
            obj["updatedAt"] = _iso(_utc_now())
            return copy.deepcopy(obj)

    @app.get("/crm/v3/objects/contacts/{contact_id}")
    def get_contact(
        contact_id: str,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        with store._lock:
            obj = store.contacts.get(contact_id)
            if not obj:
                raise HTTPException(status_code=404, detail=f"Contact {contact_id} not found")
            return copy.deepcopy(obj)

    # ------------------------------------------------------------------
    # HubSpot CRM v3 — Deals & Notes
    # ------------------------------------------------------------------
    @app.post("/crm/v3/objects/deals/search")
    def search_deals(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        filter_groups = payload.get("filterGroups", [])
        requested_props = payload.get("properties")
        with store._lock:
            matches = [
                _project_search_object(d, DEFAULT_DEAL_SEARCH_PROPS, requested_props)
                for d in store.deals.values()
                if _matches_filter_groups(d, filter_groups)
            ]
        return _paginate_search_results(matches, payload)

    @app.post("/crm/v3/objects/deals", status_code=201)
    def create_deal(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        if not props.get("dealname"):
            raise HTTPException(status_code=400, detail="Deal properties.dealname is required")
        with store._lock:
            did = store.next_id()
            now = _iso(_utc_now())
            obj = {"id": did, "properties": props, "createdAt": now, "updatedAt": now}
            store.deals[did] = obj
            return copy.deepcopy(obj)

    @app.patch("/crm/v3/objects/deals/{deal_id}")
    def update_deal(
        deal_id: str,
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        with store._lock:
            obj = store.deals.get(deal_id)
            if not obj:
                raise HTTPException(status_code=404, detail=f"Deal {deal_id} not found")
            obj["properties"].update(props)
            obj["updatedAt"] = _iso(_utc_now())
            return copy.deepcopy(obj)

    @app.post("/crm/v3/objects/notes", status_code=201)
    def create_note(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        if not props.get("hs_timestamp"):
            raise HTTPException(
                status_code=400,
                detail="HubSpot CRM v3 Notes require properties.hs_timestamp",
            )
        if not props.get("hs_note_body"):
            raise HTTPException(
                status_code=400,
                detail="HubSpot CRM v3 Notes require properties.hs_note_body",
            )
        associations = payload.get("associations", [])
        for assoc in associations:
            to_obj = assoc.get("to") if isinstance(assoc, dict) else None
            types = assoc.get("types") if isinstance(assoc, dict) else None
            if not isinstance(to_obj, dict) or not to_obj.get("id"):
                raise HTTPException(
                    status_code=400,
                    detail="Each note association must specify to.id",
                )
            if not isinstance(types, list) or not types:
                raise HTTPException(
                    status_code=400,
                    detail="Each note association must specify types[] with associationCategory and associationTypeId",
                )
            for t in types:
                if (
                    not isinstance(t, dict)
                    or t.get("associationCategory") not in ("HUBSPOT_DEFINED", "USER_DEFINED", "INTEGRATOR_DEFINED")
                    or not isinstance(t.get("associationTypeId"), int)
                ):
                    raise HTTPException(
                        status_code=400,
                        detail="Invalid HubSpot note association type specification",
                    )
        with store._lock:
            nid = store.next_id()
            now = _iso(_utc_now())
            obj = {
                "id": nid,
                "properties": props,
                "associations": associations,
                "createdAt": now,
            }
            store.notes[nid] = obj
            return copy.deepcopy(obj)

    # ------------------------------------------------------------------
    # HubSpot CRM v4 — Associations (Deal <-> Contact)
    # ------------------------------------------------------------------
    @app.put("/crm/v4/objects/deals/{deal_id}/associations/default/contacts/{contact_id}")
    def associate_deal_contact(
        deal_id: str,
        contact_id: str,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        with store._lock:
            if deal_id not in store.deals:
                raise HTTPException(status_code=404, detail=f"Deal {deal_id} not found")
            if contact_id not in store.contacts:
                raise HTTPException(status_code=404, detail=f"Contact {contact_id} not found")
            key = (deal_id, contact_id)
            for assoc in store.associations:
                if (assoc["fromObjectId"], assoc["toObjectId"]) == key:
                    return copy.deepcopy(assoc)
            record = {
                "fromObjectTypeId": "0-3",
                "fromObjectId": deal_id,
                "toObjectTypeId": "0-1",
                "toObjectId": contact_id,
                "labels": ["deal_to_contact"],
                "createdAt": _iso(_utc_now()),
            }
            store.associations.append(record)
            return copy.deepcopy(record)

    # ------------------------------------------------------------------
    # HubSpot CRM v3 — Custom Object: p_ad_spend (Daily Paid Media Spend)
    # ------------------------------------------------------------------
    @app.post("/crm/v3/objects/p_ad_spend/search")
    def search_ad_spend(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        filter_groups = payload.get("filterGroups", [])
        requested_props = payload.get("properties")
        with store._lock:
            matches = [
                _project_search_object(s, DEFAULT_CUSTOM_SEARCH_PROPS, requested_props)
                for s in store.ad_spend.values()
                if _matches_filter_groups(s, filter_groups)
            ]
        return _paginate_search_results(matches, payload)

    @app.post("/crm/v3/objects/p_ad_spend", status_code=201)
    def create_ad_spend(
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        spend_key = props.get("spend_key")
        if not spend_key:
            raise HTTPException(status_code=400, detail="properties.spend_key is required")
        with store._lock:
            for existing in store.ad_spend.values():
                if existing["properties"].get("spend_key") == spend_key:
                    raise HTTPException(status_code=409, detail=f"spend_key {spend_key} already exists")
            sid = store.next_id()
            now = _iso(_utc_now())
            obj = {"id": sid, "properties": props, "createdAt": now, "updatedAt": now}
            store.ad_spend[sid] = obj
            return copy.deepcopy(obj)

    @app.patch("/crm/v3/objects/p_ad_spend/{spend_id}")
    def update_ad_spend(
        spend_id: str,
        payload: dict[str, Any],
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _require_bearer(authorization, hubspot_token, "HubSpot")
        props = dict(payload.get("properties", {}))
        with store._lock:
            obj = store.ad_spend.get(spend_id)
            if not obj:
                raise HTTPException(status_code=404, detail=f"Ad spend record {spend_id} not found")
            obj["properties"].update(props)
            obj["updatedAt"] = _iso(_utc_now())
            return copy.deepcopy(obj)

    # ------------------------------------------------------------------
    # Dead-Letter Queue (DLQ) API
    # ------------------------------------------------------------------
    @app.post("/dlq/events", status_code=201)
    def enqueue_dlq(payload: dict[str, Any]) -> dict[str, Any]:
        now = _utc_now()
        with store._lock:
            eid = store.next_id("dlq_")
            max_attempts = int(payload.get("max_attempts", 5))
            attempt_count = int(payload.get("attempt_count", 1))
            delay_seconds = int(payload.get("initial_delay_seconds", 0))
            event = {
                "id": eid,
                "workflow_name": payload.get("workflow_name", "unknown"),
                "failed_node": payload.get("failed_node", "unknown"),
                "correlation_id": payload.get("correlation_id", eid),
                "idempotency_key": payload.get("idempotency_key", ""),
                "http_status": payload.get("http_status", 500),
                "error_message": payload.get("error_message", "Unknown failure"),
                "original_payload": payload.get("original_payload", {}),
                "attempt_count": attempt_count,
                "max_attempts": max_attempts,
                "status": "pending",
                "created_at": _iso(now),
                "next_retry_at": _iso(now + timedelta(seconds=delay_seconds)),
                "resolved_at": None,
            }
            store.dlq_events[eid] = event
            return copy.deepcopy(event)

    @app.get("/dlq/events")
    def list_dlq(
        status: str | None = Query(default=None),
        due: bool = Query(default=False),
        ignore_schedule: bool = Query(default=False),
    ) -> dict[str, Any]:
        now_iso = _iso(_utc_now())
        with store._lock:
            items = []
            for ev in store.dlq_events.values():
                if status and ev["status"] != status:
                    continue
                if due and not ignore_schedule and ev["next_retry_at"] > now_iso:
                    continue
                items.append(copy.deepcopy(ev))
        return {"total": len(items), "events": items}

    @app.post("/dlq/events/{event_id}/resolve")
    def resolve_dlq(event_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        with store._lock:
            ev = store.dlq_events.get(event_id)
            if not ev:
                raise HTTPException(status_code=404, detail=f"DLQ event {event_id} not found")
            ev["status"] = "resolved"
            ev["resolved_at"] = _iso(_utc_now())
            if payload:
                ev["resolution_meta"] = payload
            return copy.deepcopy(ev)

    @app.post("/dlq/events/{event_id}/fail")
    def fail_dlq(event_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        with store._lock:
            ev = store.dlq_events.get(event_id)
            if not ev:
                raise HTTPException(status_code=404, detail=f"DLQ event {event_id} not found")
            ev["attempt_count"] += 1
            if payload and payload.get("error_message"):
                ev["error_message"] = payload["error_message"]
            if ev["attempt_count"] >= ev["max_attempts"]:
                ev["status"] = "poison_pill"
            else:
                backoff_s = 30 * (2 ** (ev["attempt_count"] - 1))
                ev["next_retry_at"] = _iso(_utc_now() + timedelta(seconds=backoff_s))
            return copy.deepcopy(ev)

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8787)

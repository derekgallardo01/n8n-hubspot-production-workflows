"""Strict local n8n Workflow JSON Runner.

Parses real importable n8n workflow JSON files, traverses their `connections` graph,
executes every `n8n-nodes-base.code` node's JavaScript inside Node.js (`n8n_js_harness.cjs`),
evaluates `={{ ... }}` expressions in Node.js, and executes real HTTP requests against
the local sandbox server while faithfully enforcing real n8n v1.x runtime contracts:

- Webhook `options.rawBody: true` stores raw bytes in `$binary.data` (base64 + `getBinaryDataBuffer`)
- HTTP Request `method` must be static (no `={{ ... }}` expressions, matching real n8n v4.2)
- HTTP Request `onError: "continueErrorOutput"` emits `{ ...originalItemJson, error: { message, httpCode, description, name, node } }`
- `runOnceForEachItem` Code nodes must return a single `{ json: ... }` object (never an array)
- Paired-item `_lineage` tracking preserves item isolation across IF/Switch branches & converging nodes
- `$('Unexecuted Node')` throws just like real n8n (must check `.isExecuted` or guard in try/catch)
"""

from __future__ import annotations

import base64
import copy
import json
import subprocess
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

HARNESS_PATH = Path(__file__).resolve().parent / "n8n_js_harness.cjs"
VALID_HTTP_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}


class WorkflowExecutionError(RuntimeError):
    """Raised when a workflow fails without an error output branch."""


@dataclass
class NodeRunRecord:
    node_name: str
    node_type: str
    input_count: int
    output_counts: list[int]
    duration_ms: float
    http_attempts: int = 0
    error: str | None = None


@dataclass
class ExecutionResult:
    execution_id: str
    workflow_name: str
    trigger_node: str
    node_runs: list[NodeRunRecord] = field(default_factory=list)
    node_outputs: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    webhook_response: dict[str, Any] | None = None
    errors: list[dict[str, Any]] = field(default_factory=list)

    def to_summary_dict(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "workflow_name": self.workflow_name,
            "trigger_node": self.trigger_node,
            "nodes_executed": [
                {
                    "node": r.node_name,
                    "type": r.node_type,
                    "input_count": r.input_count,
                    "output_counts": r.output_counts,
                    "http_attempts": r.http_attempts,
                    "duration_ms": round(r.duration_ms, 2),
                    "error": r.error,
                }
                for r in self.node_runs
            ],
            "webhook_response": self.webhook_response,
            "errors": self.errors,
        }


def _call_node_harness(payload: dict[str, Any]) -> dict[str, Any]:
    proc = subprocess.run(
        ["node", str(HARNESS_PATH)],
        input=json.dumps(payload),
        text=True,
        capture_output=True,
        check=False,
    )
    stdout = proc.stdout.strip()
    if not stdout:
        raise WorkflowExecutionError(
            f"Node.js harness produced no output (rc={proc.returncode}): {proc.stderr}"
        )
    data = json.loads(stdout)
    if not data.get("ok"):
        raise WorkflowExecutionError(
            f"Node.js execution failed: {data.get('error')} {data.get('stack', '')}"
        )
    return data


def _eval_condition(left: Any, right: Any, operator: dict[str, Any]) -> bool:
    op = operator.get("operation", "equals")
    op_type = operator.get("type", "string")
    if op == "true":
        return bool(left) is True
    if op == "false":
        return bool(left) is False
    if op == "exists":
        return left is not None
    if op == "notEmpty":
        if left is None:
            return False
        if isinstance(left, (str, list, dict)):
            return len(left) > 0
        return True
    if op == "empty":
        if left is None:
            return True
        if isinstance(left, (str, list, dict)):
            return len(left) == 0
        return False

    if op_type == "number":
        try:
            lnum = float(left)
            rnum = float(right)
        except (TypeError, ValueError):
            return False
        if op == "equals":
            return lnum == rnum
        if op == "notEquals":
            return lnum != rnum
        if op == "gt":
            return lnum > rnum
        if op == "gte":
            return lnum >= rnum
        if op == "lt":
            return lnum < rnum
        if op == "lte":
            return lnum <= rnum
        return False

    if op_type == "boolean":
        return bool(left) == bool(right) if op == "equals" else bool(left) != bool(right)

    lstr = "" if left is None else str(left)
    rstr = "" if right is None else str(right)
    if op == "equals":
        return lstr == rstr
    if op == "notEquals":
        return lstr != rstr
    if op == "contains":
        return rstr in lstr
    if op == "startsWith":
        return lstr.startswith(rstr)
    raise WorkflowExecutionError(f"Unsupported n8n condition operator: {operator}")


def _evaluate_condition_group(
    conditions_obj: dict[str, Any],
    item: dict[str, Any],
    item_idx: int,
    items: list[dict[str, Any]],
    node_outputs: dict[str, list[dict[str, Any]]],
    env: dict[str, str],
) -> bool:
    conds = conditions_obj.get("conditions", [])
    combinator = conditions_obj.get("combinator", "and").lower()
    if not conds:
        return True
    resolved_pairs = _call_node_harness(
        {
            "action": "resolve",
            "value": [
                {"left": c.get("leftValue"), "right": c.get("rightValue")} for c in conds
            ],
            "itemJson": item.get("json", {}),
            "itemBinary": item.get("binary", {}),
            "items": items,
            "nodeOutputs": node_outputs,
            "env": env,
            "itemIndex": item_idx,
            "lineage": item.get("_lineage"),
        }
    )["value"]
    results = [
        _eval_condition(pair["left"], pair["right"], cond.get("operator", {}))
        for pair, cond in zip(resolved_pairs, conds)
    ]
    return all(results) if combinator == "and" else any(results)


def validate_workflow_file(workflow_path: Path | str) -> dict[str, Any]:
    """Validate n8n v1.x workflow JSON structure, node schemas, connection graph, secret hygiene & JS syntax."""
    path = Path(workflow_path)
    wf = json.loads(path.read_text(encoding="utf-8"))
    errors: list[str] = []

    for key in ("name", "nodes", "connections", "settings"):
        if key not in wf:
            errors.append(f"Missing top-level key: {key}")

    nodes = wf.get("nodes", [])
    if not isinstance(nodes, list) or not nodes:
        errors.append("Workflow must contain a non-empty 'nodes' list")

    seen_ids: set[str] = set()
    seen_names: set[str] = set()
    code_nodes_checked = 0

    for node in nodes:
        nid = node.get("id")
        nname = node.get("name")
        ntype = node.get("type")
        params = node.get("parameters", {})
        if not nid or not nname or not ntype:
            errors.append(f"Node missing id/name/type: {node}")
            continue
        if nid in seen_ids:
            errors.append(f"Duplicate node id: {nid}")
        if nname in seen_names:
            errors.append(f"Duplicate node name: {nname}")
        seen_ids.add(nid)
        seen_names.add(nname)
        pos = node.get("position")
        if not (isinstance(pos, list) and len(pos) == 2):
            errors.append(f"Node '{nname}' missing valid [x, y] position")

        # Webhook v2 requires webhookId for clean n8n registration on import
        if ntype == "n8n-nodes-base.webhook" and float(node.get("typeVersion", 1)) >= 2:
            if not node.get("webhookId"):
                errors.append(f"Webhook node '{nname}' missing required 'webhookId'")

        # HTTP Request v4.2 method MUST be static (n8n does not support expressions in method)
        if ntype == "n8n-nodes-base.httpRequest":
            method = str(params.get("method", "GET")).upper()
            if method.startswith("=") or method not in VALID_HTTP_METHODS:
                errors.append(
                    f"HTTP Request node '{nname}' has invalid/dynamic method '{params.get('method')}'; "
                    "n8n requires a static HTTP method (use an IF node to branch POST vs PATCH)"
                )

        # IF v2.2 schema checks
        if ntype == "n8n-nodes-base.if" and float(node.get("typeVersion", 1)) >= 2:
            cond_block = params.get("conditions", {})
            if "options" not in cond_block:
                errors.append(f"IF node '{nname}' missing conditions.options block (n8n v2.2)")
            for c in cond_block.get("conditions", []):
                if not c.get("id"):
                    errors.append(f"IF node '{nname}' condition missing required 'id'")

        # Switch v3.2 schema checks
        if ntype == "n8n-nodes-base.switch" and float(node.get("typeVersion", 1)) >= 3:
            for rule in params.get("rules", {}).get("values", []):
                cond_block = rule.get("conditions", {})
                if "options" not in cond_block:
                    errors.append(f"Switch node '{nname}' rule missing conditions.options block (n8n v3.2)")
                for c in cond_block.get("conditions", []):
                    if not c.get("id"):
                        errors.append(f"Switch node '{nname}' condition missing required 'id'")

        if ntype == "n8n-nodes-base.code":
            js_code = params.get("jsCode", "")
            if not js_code.strip():
                errors.append(f"Code node '{nname}' has empty jsCode")
            else:
                try:
                    _call_node_harness({"action": "syntax_check", "jsCode": js_code})
                    code_nodes_checked += 1
                except WorkflowExecutionError as exc:
                    errors.append(f"Code node '{nname}' JS syntax error: {exc}")

    # Secret hygiene check: forbid real-looking hardcoded tokens
    raw_text = path.read_text(encoding="utf-8")
    for forbidden in ("pat-na1-", "pat-eu1-", "xoxb-", "hooks.slack.com/services/T"):
        if forbidden in raw_text:
            errors.append(f"Potential hardcoded live secret pattern found: {forbidden}")

    connections = wf.get("connections", {})
    for src_name, conn_def in connections.items():
        if src_name not in seen_names:
            errors.append(f"Connection source '{src_name}' does not exist in nodes")
        for branch in conn_def.get("main", []):
            for target in branch:
                tname = target.get("node")
                if tname not in seen_names:
                    errors.append(
                        f"Connection from '{src_name}' targets missing node '{tname}'"
                    )

    return {
        "valid": len(errors) == 0,
        "workflow_name": wf.get("name", ""),
        "node_count": len(nodes),
        "code_nodes_checked": code_nodes_checked,
        "errors": errors,
    }


def _record_node_outputs(
    result: ExecutionResult,
    node_name: str,
    branch_items: list[dict[str, Any]],
) -> None:
    """Append emitted items to node_outputs and attach paired-item lineage indices."""
    existing = result.node_outputs.setdefault(node_name, [])
    for item in branch_items:
        idx = len(existing)
        lineage = dict(item.get("_lineage") or {})
        lineage[node_name] = idx
        item["_lineage"] = lineage
        existing.append(copy.deepcopy(item))


class N8nWorkflowRunner:
    """Executes real n8n workflow JSON files against HTTP endpoints."""

    def __init__(
        self,
        env: dict[str, str],
        http_client: httpx.Client | None = None,
        retry_delay_scale: float = 0.01,
    ) -> None:
        self.env = dict(env)
        self._external_client = http_client
        self.retry_delay_scale = retry_delay_scale

    def run_workflow(
        self,
        workflow_path: Path | str,
        trigger_payload: dict[str, Any] | None = None,
        trigger_headers: dict[str, str] | None = None,
        trigger_node_name: str | None = None,
        trigger_raw_body: str | None = None,
    ) -> ExecutionResult:
        wf = json.loads(Path(workflow_path).read_text(encoding="utf-8"))
        nodes_by_name = {n["name"]: n for n in wf["nodes"]}
        connections = wf.get("connections", {})

        # Identify trigger node
        trigger_node = None
        if trigger_node_name:
            trigger_node = nodes_by_name.get(trigger_node_name)
        else:
            for n in wf["nodes"]:
                if n["type"] in (
                    "n8n-nodes-base.webhook",
                    "n8n-nodes-base.scheduleTrigger",
                    "n8n-nodes-base.manualTrigger",
                ):
                    trigger_node = n
                    break
        if trigger_node is None:
            raise WorkflowExecutionError("No trigger node found in workflow")

        result = ExecutionResult(
            execution_id=f"exec_{uuid.uuid4().hex[:12]}",
            workflow_name=wf.get("name", "unnamed"),
            trigger_node=trigger_node["name"],
        )

        # Mirror real n8n Webhook v2 behavior:
        # When options.rawBody === true, raw payload bytes are placed in $binary.data (base64)
        # and $json.body is NOT pre-populated, forcing authentic rawBody binary decoding.
        if trigger_node["type"] == "n8n-nodes-base.webhook":
            raw_body_opt = bool(trigger_node.get("parameters", {}).get("options", {}).get("rawBody", False))
            if trigger_raw_body is not None:
                raw_str = trigger_raw_body
            else:
                raw_str = json.dumps(trigger_payload or {}, separators=(",", ":"), ensure_ascii=False)
            headers_lower = {k.lower(): v for k, v in (trigger_headers or {}).items()}
            if raw_body_opt:
                b64 = base64.b64encode(raw_str.encode("utf-8")).decode("ascii")
                initial_item: dict[str, Any] = {
                    "json": {
                        "headers": headers_lower,
                        "query": {},
                        "body": {},
                    },
                    "binary": {
                        "data": {
                            "data": b64,
                            "mimeType": "application/json",
                            "fileName": "webhook-payload.json",
                        }
                    },
                    "_lineage": {},
                }
            else:
                body_copy = copy.deepcopy(trigger_payload or {})
                initial_item = {
                    "json": {
                        "headers": headers_lower,
                        "body": body_copy,
                        "query": {},
                    },
                    "_lineage": {},
                }
        else:
            initial_item = {
                "json": copy.deepcopy(trigger_payload or {"triggered_at": time.time()}),
                "_lineage": {},
            }

        client = self._external_client or httpx.Client(timeout=15.0, trust_env=False)
        close_client = self._external_client is None
        try:
            queue: list[tuple[str, list[dict[str, Any]]]] = [(trigger_node["name"], [initial_item])]

            while queue:
                current_name, input_items = queue.pop(0)
                if not input_items:
                    continue
                node = nodes_by_name[current_name]
                t0 = time.perf_counter()
                http_attempts = 0
                node_error: str | None = None

                outputs: list[list[dict[str, Any]]]
                ntype = node["type"]

                if ntype in (
                    "n8n-nodes-base.webhook",
                    "n8n-nodes-base.scheduleTrigger",
                    "n8n-nodes-base.manualTrigger",
                    "n8n-nodes-base.noOp",
                ):
                    outputs = [input_items]
                elif ntype == "n8n-nodes-base.code":
                    outputs = [self._exec_code(node, input_items, result.node_outputs)]
                elif ntype == "n8n-nodes-base.if":
                    outputs = self._exec_if(node, input_items, result.node_outputs)
                elif ntype == "n8n-nodes-base.switch":
                    outputs = self._exec_switch(node, input_items, result.node_outputs)
                elif ntype == "n8n-nodes-base.splitOut":
                    outputs = [self._exec_split_out(node, input_items)]
                elif ntype == "n8n-nodes-base.httpRequest":
                    outputs, http_attempts, node_error = self._exec_http(
                        node, input_items, result.node_outputs, client
                    )
                elif ntype == "n8n-nodes-base.respondToWebhook":
                    outputs = [self._exec_respond(node, input_items, result)]
                else:
                    raise WorkflowExecutionError(f"Unsupported node type: {ntype}")

                elapsed_ms = (time.perf_counter() - t0) * 1000.0

                # Record outputs with paired-item lineage across all emitted branches
                recorded_any = False
                for branch in outputs:
                    if branch:
                        _record_node_outputs(result, current_name, branch)
                        recorded_any = True
                if not recorded_any:
                    result.node_outputs.setdefault(current_name, [])

                result.node_runs.append(
                    NodeRunRecord(
                        node_name=current_name,
                        node_type=ntype,
                        input_count=len(input_items),
                        output_counts=[len(b) for b in outputs],
                        duration_ms=elapsed_ms,
                        http_attempts=http_attempts,
                        error=node_error,
                    )
                )
                if node_error:
                    result.errors.append({"node": current_name, "error": node_error})

                # Enqueue downstream connected nodes
                node_conns = connections.get(current_name, {}).get("main", [])
                for out_idx, branch_items in enumerate(outputs):
                    if not branch_items or out_idx >= len(node_conns):
                        continue
                    for edge in node_conns[out_idx]:
                        queue.append((edge["node"], copy.deepcopy(branch_items)))
        finally:
            if close_client:
                client.close()

        return result

    def _exec_code(
        self,
        node: dict[str, Any],
        items: list[dict[str, Any]],
        node_outputs: dict[str, list[dict[str, Any]]],
    ) -> list[dict[str, Any]]:
        params = node.get("parameters", {})
        resp = _call_node_harness(
            {
                "action": "code",
                "jsCode": params.get("jsCode", "return $input.all();"),
                "mode": params.get("mode", "runOnceForAllItems"),
                "items": items,
                "nodeOutputs": node_outputs,
                "env": self.env,
            }
        )
        return resp["items"]

    def _exec_if(
        self,
        node: dict[str, Any],
        items: list[dict[str, Any]],
        node_outputs: dict[str, list[dict[str, Any]]],
    ) -> list[list[dict[str, Any]]]:
        cond_obj = node.get("parameters", {}).get("conditions", {})
        true_items: list[dict[str, Any]] = []
        false_items: list[dict[str, Any]] = []
        for idx, item in enumerate(items):
            matched = _evaluate_condition_group(
                cond_obj, item, idx, items, node_outputs, self.env
            )
            (true_items if matched else false_items).append(item)
        return [true_items, false_items]

    def _exec_switch(
        self,
        node: dict[str, Any],
        items: list[dict[str, Any]],
        node_outputs: dict[str, list[dict[str, Any]]],
    ) -> list[list[dict[str, Any]]]:
        rules = node.get("parameters", {}).get("rules", {}).get("values", [])
        buckets: list[list[dict[str, Any]]] = [[] for _ in range(len(rules) + 1)]
        for idx, item in enumerate(items):
            routed = False
            for r_idx, rule in enumerate(rules):
                cond_obj = rule.get("conditions", {})
                if _evaluate_condition_group(
                    cond_obj, item, idx, items, node_outputs, self.env
                ):
                    buckets[r_idx].append(item)
                    routed = True
                    break
            if not routed:
                buckets[-1].append(item)
        return buckets

    def _exec_split_out(
        self, node: dict[str, Any], items: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        field_name = node.get("parameters", {}).get("fieldToSplitOut", "")
        out: list[dict[str, Any]] = []
        for item in items:
            parent_lineage = dict(item.get("_lineage") or {})
            val = item.get("json", {}).get(field_name, [])
            if isinstance(val, list):
                for elem in val:
                    out.append(
                        {
                            "json": elem if isinstance(elem, dict) else {"value": elem},
                            "_lineage": dict(parent_lineage),
                        }
                    )
        return out

    def _exec_http(
        self,
        node: dict[str, Any],
        items: list[dict[str, Any]],
        node_outputs: dict[str, list[dict[str, Any]]],
        client: httpx.Client,
    ) -> tuple[list[list[dict[str, Any]]], int, str | None]:
        params = node.get("parameters", {})
        raw_method = str(params.get("method", "GET")).upper()
        if raw_method.startswith("=") or raw_method not in VALID_HTTP_METHODS:
            raise WorkflowExecutionError(
                f"HTTP node '{node['name']}' uses invalid/dynamic method '{params.get('method')}'"
            )

        retry_on_fail = bool(node.get("retryOnFail", False))
        max_tries = int(node.get("maxTries", 3)) if retry_on_fail else 1
        wait_ms = int(node.get("waitBetweenTries", 1000))
        continue_error = node.get("onError") == "continueErrorOutput"

        success_items: list[dict[str, Any]] = []
        error_items: list[dict[str, Any]] = []
        total_attempts = 0
        last_err_msg: str | None = None

        for item_idx, item in enumerate(items):
            item_json = item.get("json", {})
            lineage = dict(item.get("_lineage") or {})
            header_params = params.get("headerParameters", {}).get("parameters", [])
            query_params = params.get("queryParameters", {}).get("parameters", [])

            spec = {
                "url": params.get("url", ""),
                "headers": {h["name"]: h["value"] for h in header_params},
                "query": {q["name"]: q["value"] for q in query_params},
                "jsonBody": params.get("jsonBody") if params.get("sendBody") else None,
            }
            resolved = _call_node_harness(
                {
                    "action": "resolve",
                    "value": spec,
                    "itemJson": item_json,
                    "itemBinary": item.get("binary", {}),
                    "items": items,
                    "nodeOutputs": node_outputs,
                    "env": self.env,
                    "itemIndex": item_idx,
                    "lineage": lineage,
                }
            )["value"]

            url = str(resolved["url"])
            headers = {k: str(v) for k, v in (resolved.get("headers") or {}).items()}
            query = {k: str(v) for k, v in (resolved.get("query") or {}).items() if v is not None}
            body = resolved.get("jsonBody")
            if isinstance(body, str) and body.strip():
                try:
                    body = json.loads(body)
                except json.JSONDecodeError:
                    pass

            succeeded = False
            last_status = 0
            last_body: Any = None
            last_exc = ""

            for attempt in range(1, max_tries + 1):
                total_attempts += 1
                try:
                    resp = client.request(
                        raw_method,
                        url,
                        headers=headers,
                        params=query or None,
                        json=body if body is not None else None,
                    )
                    last_status = resp.status_code
                    try:
                        last_body = resp.json()
                    except Exception:
                        last_body = {"raw": resp.text}

                    if 200 <= resp.status_code < 300:
                        if isinstance(last_body, dict):
                            success_items.append({"json": last_body, "_lineage": lineage})
                        else:
                            success_items.append({"json": {"data": last_body}, "_lineage": lineage})
                        succeeded = True
                        break

                    last_exc = f"HTTP {resp.status_code}: {last_body}"
                except Exception as exc:  # noqa: BLE001
                    last_status = 599
                    last_body = {"exception": str(exc)}
                    last_exc = str(exc)

                if attempt < max_tries:
                    time.sleep((wait_ms / 1000.0) * self.retry_delay_scale)

            if not succeeded:
                last_err_msg = last_exc
                if continue_error:
                    # Emit real n8n v1.x continueErrorOutput item shape:
                    # original item JSON merged with `error: { message, httpCode, description, name, node }`
                    err_json = copy.deepcopy(item_json)
                    desc = (
                        last_body.get("detail") or last_body.get("message")
                        if isinstance(last_body, dict)
                        else str(last_body)
                    )
                    err_json["error"] = {
                        "message": last_exc,
                        "httpCode": str(last_status),
                        "description": str(desc or last_exc),
                        "name": "NodeApiError",
                        "node": node["name"],
                    }
                    error_items.append({"json": err_json, "_lineage": lineage})
                else:
                    raise WorkflowExecutionError(
                        f"HTTP node '{node['name']}' failed after {max_tries} attempts: {last_exc}"
                    )

        if continue_error:
            return [success_items, error_items], total_attempts, last_err_msg
        return [success_items], total_attempts, last_err_msg

    def _exec_respond(
        self,
        node: dict[str, Any],
        items: list[dict[str, Any]],
        result: ExecutionResult,
    ) -> list[dict[str, Any]]:
        params = node.get("parameters", {})
        first_item = items[0] if items else {"json": {}, "binary": {}, "_lineage": {}}
        resolved = _call_node_harness(
            {
                "action": "resolve",
                "value": {
                    "statusCode": params.get("options", {}).get("responseCode", 200),
                    "body": params.get("responseBody", "={{ $json }}"),
                },
                "itemJson": first_item.get("json", {}),
                "itemBinary": first_item.get("binary", {}),
                "items": items,
                "nodeOutputs": result.node_outputs,
                "env": self.env,
                "itemIndex": 0,
                "lineage": first_item.get("_lineage"),
            }
        )["value"]
        body = resolved["body"]
        if isinstance(body, str):
            try:
                body = json.loads(body)
            except json.JSONDecodeError:
                pass
        result.webhook_response = {
            "status_code": int(resolved["statusCode"]),
            "body": body,
        }
        return items

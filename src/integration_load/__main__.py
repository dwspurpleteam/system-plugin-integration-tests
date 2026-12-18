from __future__ import annotations

import argparse
import base64
import hashlib
import html
import hmac
import json
import os
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def load_env(path: Path) -> None:
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def epoch() -> int:
    return int(time.time())


def b64(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode().rstrip("=")


def signed_webhook(body: str, api_key: str, api_secret: str) -> str:
    header = b64(b'{"alg":"HS256","typ":"JWT"}')
    claims = {
        "iss": api_key,
        "exp": epoch() + 60,
        "sha256": base64.b64encode(hashlib.sha256(body.encode()).digest()).decode(),
    }
    payload = b64(json.dumps(claims, separators=(",", ":")).encode())
    unsigned = f"{header}.{payload}".encode()
    signature = hmac.new(api_secret.encode(), unsigned, hashlib.sha256).digest()
    return f"Bearer {header}.{payload}.{b64(signature)}"


def request_json(url: str, method: str, body=None, headers=None, timeout=10):
    request_headers = {"Accept": "application/json"}
    if body is not None:
        request_headers["Content-Type"] = "application/json"
    request_headers.update(headers or {})
    data = json.dumps(body, separators=(",", ":")).encode() if body is not None else None
    request = Request(url, data=data, method=method, headers=request_headers)
    started = time.perf_counter()
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            try:
                parsed = json.loads(raw) if raw else None
            except json.JSONDecodeError:
                parsed = raw
            return {"ok": 200 <= response.status < 300, "status": response.status,
                    "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                    "body": parsed}
    except HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        return {"ok": False, "status": exc.code,
                "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                "error": str(exc), "body": raw}
    except (URLError, TimeoutError, OSError) as exc:
        return {"ok": False, "status": None,
                "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                "error": str(exc)}


def request_raw(url: str, method: str, data: bytes, headers=None, timeout=10):
    request = Request(url, data=data, method=method, headers=headers or {})
    started = time.perf_counter()
    try:
        with urlopen(request, timeout=timeout) as response:
            return {"ok": 200 <= response.status < 300, "status": response.status,
                    "latency_ms": round((time.perf_counter() - started) * 1000, 2)}
    except HTTPError as exc:
        return {"ok": False, "status": exc.code,
                "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                "error": str(exc)}
    except (URLError, TimeoutError, OSError) as exc:
        return {"ok": False, "status": None,
                "latency_ms": round((time.perf_counter() - started) * 1000, 2),
                "error": str(exc)}


def headers_from_env():
    headers = {}
    token = os.environ.get("AUTH_TOKEN", "")
    cookie = os.environ.get("PLATFORM_COOKIE", "")
    if token and token != "replace-me":
        headers["Authorization"] = f"Bearer {token}"
    if cookie:
        headers["Cookie"] = cookie
    return headers


def webhook_body(event, call_id, participant_id, event_id):
    body = {
        "id": event_id,
        "event": event,
        "createdAt": epoch(),
        "room": {"sid": call_id, "name": call_id},
    }
    if participant_id:
        body["participant"] = {"identity": participant_id}
    return json.dumps(body, separators=(",", ":"))


def send_webhook(url, event, call_id, participant_id, event_id, api_key, api_secret, timeout):
    body = webhook_body(event, call_id, participant_id, event_id)
    headers = {
        "Content-Type": "application/webhook+json",
        "Authorization": signed_webhook(body, api_key, api_secret).removeprefix("Bearer "),
    }
    return request_raw(url, "POST", body.encode(), headers={**headers, "X-Test-Event-Id": event_id}, timeout=timeout) | {
        "event": event, "event_id": event_id, "participant_id": participant_id,
    }


def wait_for(url, predicate, headers, timeout, interval=0.2):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = request_json(url, "GET", headers=headers, timeout=timeout)
        if last["ok"] and predicate(last.get("body")):
            return last
        time.sleep(interval)
    return last or {"ok": False, "error": "no response"}


def participant_ids(snapshot, key):
    return {item.get("participantId") for item in (snapshot or {}).get(key, [])}


def run_call(index, profile, cfg, run_id):
    manager = cfg["manager_url"].rstrip("/")
    plugin = cfg["plugin_url"].rstrip("/")
    webhook = cfg["webhook_url"]
    call_id = f"RM_LOAD_{run_id}_{index:05d}"
    participants = [f"load-{run_id}-{index:05d}-{n:03d}" for n in range(profile["participants_per_call"])]
    common_headers = headers_from_env()
    timeout = cfg["timeout"]
    activation_id = None
    events = []
    errors = []
    started = time.perf_counter()

    activation_payload = {
        "callId": call_id,
        "pluginId": cfg["plugin_id"],
        "requestedBy": f"integration-load-{run_id}",
        "idempotencyKey": f"{run_id}-{index}",
    }
    if cfg["plugin_version"]:
        activation_payload["pluginVersion"] = cfg["plugin_version"]
    if cfg["registry_id"]:
        activation_payload["pluginRegistryId"] = cfg["registry_id"]

    registered = request_json(f"{manager}/v1/activations", "POST", activation_payload, common_headers, timeout)
    if not registered["ok"]:
        return {"call_id": call_id, "events": [], "errors": ["activation_register"], "activation": registered}

    activation_id = (registered.get("body") or {}).get("activationId")
    if not activation_id:
        return {"call_id": call_id, "events": [], "errors": ["activation_id_missing"], "activation": registered}

    activation_url = f"{manager}/v1/activations/{activation_id}"
    activation = wait_for(activation_url, lambda body: (body or {}).get("state") in {"ACTIVE", "FAILED"},
                          common_headers, cfg["activation_timeout"])
    observation = None
    if not activation or (activation.get("body") or {}).get("state") != "ACTIVE":
        errors.append("activation_not_active")
        observed_at = time.monotonic()
        late = wait_for(activation_url, lambda body: (body or {}).get("state") in {"ACTIVE", "FAILED"},
                        common_headers, 60)
        state = ((late or {}).get("body") or {}).get("state")
        observation = {"state": state,
                       "seconds_after_timeout": round(time.monotonic() - observed_at, 2)}


    state_url = f"{plugin}/api/calls/{call_id}/participants"
    tracking = wait_for(state_url, lambda body: (body or {}).get("status") == "TRACKING",
                        common_headers, cfg["activation_timeout"])
    if not tracking or not tracking["ok"]:
        errors.append("plugin_not_tracking")

    event_index = 0

    def emit(event, participant_id=""):
        nonlocal event_index
        event_index += 1
        event_id = f"{run_id}-{index}-{event_index}"
        result = send_webhook(webhook, event, call_id, participant_id, event_id,
                              cfg["livekit_key"], cfg["livekit_secret"], timeout)
        events.append(result)
        if not result["ok"]:
            errors.append(f"webhook_{event}")
        if profile["delay_ms"]:
            time.sleep(profile["delay_ms"] / 1000)
        return event_id

    if not errors:
        if profile.get("mode") == "out_of_order":
            emit("participant_left", participants[0])
        for participant in participants:
            event_id = emit("participant_joined", participant)
            if profile.get("duplicate_first_join") and participant == participants[0]:
                duplicate = send_webhook(webhook, "participant_joined", call_id, participant, event_id,
                                         cfg["livekit_key"], cfg["livekit_secret"], timeout)
                duplicate["duplicate"] = True
                events.append(duplicate)
        for participant in participants:
            emit("participant_left", participant)
        emit("room_finished")

    final_state = wait_for(state_url, lambda body: (body or {}).get("status") == "ENDED",
                           common_headers, cfg["final_timeout"]) if not errors else None
    if not final_state or not final_state["ok"]:
        errors.append("plugin_not_ended")
    else:
        snapshot = final_state.get("body") or {}
        left = participant_ids(snapshot, "left")
        if profile.get("mode") != "out_of_order" and not set(participants).issubset(left):
            errors.append("participants_missing_from_left")
        if snapshot.get("status") != "ENDED":
            errors.append("wrong_final_status")

    deactivate = request_json(f"{manager}/v1/activations/{activation_id}/deactivate", "POST",
                              {"requestedBy": f"integration-load-{run_id}"}, common_headers, timeout)
    if not deactivate["ok"] and deactivate["status"] not in {404, 409}:
        errors.append("deactivation_failed")
    stopped = wait_for(activation_url, lambda body: (body or {}).get("state") == "STOPPED",
                      common_headers, cfg["activation_timeout"])
    if not stopped or (stopped.get("body") or {}).get("state") != "STOPPED":
        errors.append("activation_not_stopped")

    return {
        "call_id": call_id, "activation_id": activation_id, "participants": participants,
        "activation_observation": observation,
        "events": events, "activation": activation, "tracking": tracking,
        "final_state": final_state, "deactivation": deactivate, "stopped": stopped, "errors": errors,
        "duration_ms": round((time.perf_counter() - started) * 1000, 2),
    }


def percentile(values, ratio):
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[min(len(ordered) - 1, round((len(ordered) - 1) * ratio))], 2)


def write_reports(report, reports):
    def table(headers, rows):
        def row(values, tag):
            cells = (f"<{tag}>{html.escape(str(value))}</{tag}>" for value in values)
            return "<tr>" + "".join(cells) + "</tr>"
        return ("<table><thead>" + row(headers, "th") + "</thead><tbody>"
                + "".join(row(values, "td") for values in rows) + "</tbody></table>")

    def state(call, response, field):
        return ((call.get(response) or {}).get("body") or {}).get(field, "Unavailable")

    def call_row(call):
        observation = call.get("activation_observation") or {}
        errors = call.get("errors", [])
        final = ("Check skipped" if call.get("final_state") is None and errors
                 else state(call, "final_state", "status"))
        late_state = observation.get("state") or ("No response" if observation else "Not observed")
        return (call["call_id"], call.get("activation_id") or "-", state(call, "activation", "state"),
                late_state, observation.get("seconds_after_timeout", "-"),
                state(call, "tracking", "status"), len(call.get("events", [])), final,
                state(call, "stopped", "state"), call.get("duration_ms", "-"), ", ".join(errors) or "None")

    results = report["results"]
    observed = [call["activation_observation"] for call in results if call.get("activation_observation")]
    delays = [item["seconds_after_timeout"] for item in observed if item["state"] == "ACTIVE"]
    summary = {
        "observed_calls": len(observed),
        "active_after_timeout": len(delays),
        "failed_after_timeout": sum(item["state"] == "FAILED" for item in observed),
        "no_terminal_state_observed": sum(item["state"] not in {"ACTIVE", "FAILED"} for item in observed),
        "min_seconds_after_timeout": min(delays, default=None),
        "max_seconds_after_timeout": max(delays, default=None),
    }
    report["activation_observation_summary"] = summary
    document = """<!doctype html><html lang="en"><meta charset="utf-8"><title>Acceptance report</title>
<style>body{font:16px system-ui;margin:2rem;color:#17233a;background:#f7f9fc}
table{width:100%;border-collapse:collapse;background:white;margin-bottom:1.5rem}
th,td{text-align:left;padding:.5rem;border-bottom:1px solid #dce3ee}
th{background:#e8eef8}section{overflow-x:auto}summary{cursor:pointer}</style><body>"""
    document += "<h1>Acceptance report: " + html.escape(report["status"]) + "</h1>"
    document += table(("Run", "Profile", "Workers", "Calls", "Calls with errors", "Events"),
                      [(report["test_run_id"], report["profile"], report["workers"],
                        f"{report['calls']}/{report['expected_calls']}", report["failed_calls"],
                        f"{report['events']}/{report['expected_events']}")])
    document += ("<h2>Activation after the deadline</h2>"
                 "<p>Late activation still fails the original deadline. "
                 "The test skips webhook events and the final Attendance check for those calls.</p>")
    document += table(("Original timeout (s)", "Extra window (s)", "Observed", "Reached ACTIVE",
                       "Reached FAILED", "No terminal state observed", "Min delay (s)", "Max delay (s)"),
                      [(report.get("activation_timeout_seconds", "Unavailable"),
                        report["activation_observation_window_seconds"], *summary.values())])
    document += "<h2>Acceptance checks</h2>" + table(
        ("Check", "Result"), [(key, "PASS" if value else "FAIL") for key, value in report["gates"].items()])
    metric = report["metrics"]["webhook_latency_ms"]
    limits = report["thresholds"]
    document += "<h2>Webhook latency (ms)</h2>" + table(
        ("Samples", "Mean", "p50", "p95", "p95 limit", "p99", "p99 limit"),
        [(metric["count"], metric["avg"], metric["p50"], metric["p95"],
          limits.get("p95_webhook_ms"), metric["p99"], limits.get("p99_webhook_ms"))])
    headers = ("Call", "Activation ID", "Manager at initial check", "Manager after deadline",
               "Observed after (s)", "Attendance tracking", "Events", "Final Attendance",
               "Manager after cleanup", "Duration (ms)", "Errors")
    document += "<h2>Calls with errors</h2><section>" + table(
        headers, [call_row(call) for call in results if call.get("errors")]) + "</section>"
    document += "<details><summary>Calls without errors</summary><section>" + table(
        headers, [call_row(call) for call in results if not call.get("errors")]) + "</section></details>"
    (reports / "latest.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    (reports / "latest.html").write_text(document + "</body></html>", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description="Acceptance test: Plugin Manager + attendance + StreamAPI")
    parser.add_argument("--config", required=True)
    parser.add_argument("--profile", default="smoke")
    parser.add_argument("--env-file", required=True)
    args = parser.parse_args()
    load_env(Path(args.env_file))
    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    profile = config["profiles"].get(args.profile)
    if profile is None:
        raise SystemExit(f"Unknown profile: {args.profile}")

    required = ["PLUGIN_MANAGER_URL", "PLUGIN_URL", "STREAMAPI_WEBHOOK_URL",
                "LIVEKIT_API_KEY", "LIVEKIT_API_SECRET"]
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise SystemExit("Заполните в .env: " + ", ".join(missing))

    cfg = {
        "manager_url": os.environ["PLUGIN_MANAGER_URL"],
        "plugin_url": os.environ["PLUGIN_URL"],
        "webhook_url": os.environ["STREAMAPI_WEBHOOK_URL"],
        "livekit_key": os.environ["LIVEKIT_API_KEY"],
        "livekit_secret": os.environ["LIVEKIT_API_SECRET"],
        "plugin_id": os.environ.get("PLUGIN_ID", "attendance"),
        "plugin_version": os.environ.get("PLUGIN_VERSION", "1.0.2"),
        "registry_id": os.environ.get("PLUGIN_REGISTRY_ID", "local"),
        "timeout": float(os.environ.get("HTTP_TIMEOUT_SECONDS", "10")),
        "activation_timeout": float(os.environ.get("ACTIVATION_TIMEOUT_SECONDS", "15")),
        "final_timeout": float(os.environ.get("FINAL_STATE_TIMEOUT_SECONDS", "10")),
    }
    run_id = uuid.uuid4().hex[:12]
    print(f"profile={args.profile} calls={profile['calls']} workers={profile['workers']} run={run_id}")
    calls = []
    with ThreadPoolExecutor(max_workers=profile["workers"]) as executor:
        futures = [executor.submit(run_call, n, profile, cfg, run_id) for n in range(profile["calls"])]
        for future in as_completed(futures):
            try:
                calls.append(future.result())
            except Exception as exc:
                calls.append({"call_id": "worker-error", "errors": [repr(exc)], "events": []})
            if len(calls) % max(1, profile["calls"] // 10) == 0:
                print(f"completed={len(calls)}/{profile['calls']}")

    latencies = [event["latency_ms"] for call in calls for event in call.get("events", [])
                 if event.get("latency_ms") is not None]
    failed = [call for call in calls if call.get("errors")]
    expected_events = profile["participants_per_call"] * 2 + 1
    if profile.get("mode") == "out_of_order":
        expected_events += 1
    if profile.get("duplicate_first_join"):
        expected_events += 1
    def response_body(call, name):
        response = call.get(name)
        body = response.get("body") if isinstance(response, dict) else None
        return body if isinstance(body, dict) else {}

    gates = {
        "all_calls_completed": len(calls) == profile["calls"],
        "all_calls_without_errors": not failed,
        "expected_event_count": all(len(call.get("events", [])) == expected_events for call in calls),
        "activation_and_tracking": all(response_body(call, "activation").get("state") == "ACTIVE"
                                       and response_body(call, "tracking").get("status") == "TRACKING"
                                       for call in calls),
        "final_attendance_state": all(response_body(call, "final_state").get("status") == "ENDED"
                                      for call in calls),
    }
    threshold = profile.get("thresholds", {})
    if latencies:
        gates["p95_webhook_latency"] = percentile(latencies, .95) <= threshold.get("p95_webhook_ms", float("inf"))
        gates["p99_webhook_latency"] = percentile(latencies, .99) <= threshold.get("p99_webhook_ms", float("inf"))
    report = {
        "status": "PASS" if all(gates.values()) else "FAIL", "profile": args.profile,
        "test_run_id": run_id, "started_at": utc_now(), "calls": len(calls),
        "expected_calls": profile["calls"], "events": sum(len(call.get("events", [])) for call in calls),
        "failed_calls": len(failed), "gates": gates, "thresholds": threshold,
        "metrics": {"webhook_latency_ms": {"count": len(latencies), "avg": round(mean(latencies), 2) if latencies else None,
                                            "p50": percentile(latencies, .50), "p95": percentile(latencies, .95),
                                            "p99": percentile(latencies, .99)}},
        "results": sorted(calls, key=lambda item: item.get("call_id", "")),
    }
    reports = Path("reports")
    reports.mkdir(exist_ok=True)
    report.update(workers=profile["workers"], expected_events=profile["calls"] * expected_events,
                  activation_timeout_seconds=cfg["activation_timeout"],
                  activation_observation_window_seconds=60)
    write_reports(report, reports)
    print(f"status={report['status']} report=reports/latest.json")
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        raise SystemExit(130)


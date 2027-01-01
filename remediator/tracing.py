"""Explains where a slow route spends its time, from request traces.

`analyze` reduces raw traces to a small summary that goes on the incident: time per operation,
and the N+1 pattern if there is one, meaning a dependency called over and over, one call after
the other, from the same line under the same parent span. The summary, not the traces, is what
the reasoner sees.

`calls_to` and `follow` join the two halves of a call between services: the client span in the caller
and the request that it became in the service it called.

Traces are dicts as served by the service's `/internal/traces`: `trace_id`, `span_id`, `parent_id` (the
caller's client span, or None), `method`, `path`, `status`, `duration_ms`, `request` (or None) and
`spans`, each with `id`, `parent` (None when directly under the request), `name`, `start_ms`,
`duration_ms`, `error` and OpenTelemetry `attributes`.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

MIN_REPEATS = 3            # calls from one place under one parent before it counts as N+1
MIN_SHARE = 0.5            # of request time an N+1 must account for to be named as the cause
SEQUENTIAL = 0.9           # calls whose union covers less of their sum than this ran in parallel
MAX_OPERATIONS = 5
MAX_MESSAGE = 200           # characters of an error message quoted in a summary


def slowest_path(by_path: dict[str, dict[str, Any]]) -> tuple[str, str] | None:
    """(route, stat) with the worst p95, or worst max for sources without a per-route p95."""
    busy = {p: s for p, s in by_path.items() if s.get("requests")}
    if not busy:
        return None
    stat = "p95_ms" if all("p95_ms" in s for s in busy.values()) else "max_ms"
    return max(busy, key=lambda p: busy[p].get(stat, 0.0)), stat


def slow_route(metrics: dict[str, Any], detection: dict[str, Any] | None) -> str | None:
    """The route to explain: the one furthest above its own baseline, else the slowest."""
    routes = (detection or {}).get("routes") or []
    if routes:
        return routes[0]["path"]
    slowest = slowest_path(metrics.get("by_path") or {})
    return slowest[0] if slowest else None


def _union_ms(intervals: list[tuple[float, float]]) -> float:
    total, end = 0.0, float("-inf")
    for lo, hi in sorted(intervals):
        if hi > end:
            total += hi - max(lo, end)
            end = hi
    return total


def _interval(span: dict[str, Any]) -> tuple[float, float]:
    return span["start_ms"], span["start_ms"] + span["duration_ms"]


def _self_ms(span: dict[str, Any], children: list[dict[str, Any]]) -> float:
    """Time in the span that none of its children account for."""
    lo, hi = _interval(span)
    clipped = [(max(lo, a), min(hi, b)) for a, b in map(_interval, children)]
    return span["duration_ms"] - _union_ms([(a, b) for a, b in clipped if b > a])


def _operations(traces: list[dict[str, Any]], total_ms: float) -> list[dict[str, Any]]:
    acc: dict[str, list[float]] = defaultdict(lambda: [0, 0.0, 0.0])  # calls, sum, self
    services = {}  # operation -> the service it calls, for calls to another service
    for t in traces:
        children = defaultdict(list)
        for s in t["spans"]:
            children[s["parent"]].append(s)
        for s in t["spans"]:
            a = acc[s["name"]]
            a[0] += 1
            a[1] += s["duration_ms"]
            a[2] += _self_ms(s, children[s["id"]])
            if service := s["attributes"].get("peer.service"):
                services[s["name"]] = service
    ops = [{"name": name, "calls_per_request": round(calls / len(traces), 1), "avg_ms": round(ms / calls, 1),
            "share": round(self_ms / total_ms, 3), **({"service": services[name]} if name in services else {})}
           for name, (calls, ms, self_ms) in acc.items()]
    return sorted(ops, key=lambda o: o["share"], reverse=True)[:MAX_OPERATIONS]


def _n_plus_one(traces: list[dict[str, Any]], total_ms: float) -> dict[str, Any] | None:
    found: dict[tuple, list[tuple[dict, list[dict], float]]] = defaultdict(list)
    for t in traces:
        groups = defaultdict(list)
        for s in t["spans"]:
            a = s["attributes"]
            if a.get("app.caller.file") and a.get("app.caller.line"):
                key = (s["name"], a["app.caller.file"], a["app.caller.line"])
                groups[(s["parent"], key)].append(s)
        for (_, key), spans in groups.items():
            busy = _union_ms([_interval(s) for s in spans])
            if len(spans) >= MIN_REPEATS and busy >= SEQUENTIAL * sum(s["duration_ms"] for s in spans):
                found[key].append((t, spans, busy))
    if not found:
        return None
    (name, file, line), hits = max(found.items(), key=lambda kv: sum(busy for *_, busy in kv[1]))
    share = sum(busy for *_, busy in hits) / total_ms
    if share < MIN_SHARE:
        return None
    # A request to replay: the one with the most calls among those that succeeded and were captured.
    replayable = [(t, spans) for t, spans, _ in hits if t.get("request") and (t.get("status") or 500) < 400]
    example = max(replayable, key=lambda h: len(h[1]), default=None)
    calls = sum(len(spans) for _, spans, _ in hits)
    attrs = hits[0][1][0]["attributes"]
    return {"name": name, "file": file, "line": line, "function": attrs.get("app.caller.function"),
            "client_file": attrs.get("code.file.path"), "client_function": attrs.get("code.function.name"),
            "calls_per_request": round(calls / len(hits), 1),
            "avg_ms": round(sum(s["duration_ms"] for _, spans, _ in hits for s in spans) / calls, 1),
            "share": round(share, 3),
            "example": {"request": example[0]["request"], "status": example[0]["status"],
                        "calls": len(example[1])} if example else None}


def analyze(traces: list[dict[str, Any]], path: str | None = None) -> dict[str, Any] | None:
    """Summary of the traces of one route (all of them if `path` is None), or None without data."""
    traces = [t for t in traces if path is None or t.get("path") == path]
    total_ms = sum(t["duration_ms"] for t in traces)
    if not traces or total_ms <= 0:
        return None
    return {"path": path, "traces": len(traces), "avg_ms": round(total_ms / len(traces), 1),
            "operations": _operations(traces, total_ms), "n_plus_one": _n_plus_one(traces, total_ms)}


def calls_to(service: str, traces: list[dict[str, Any]], failed: bool) -> list[dict[str, Any]]:
    """The call to `service` that matters in each request: the last one that failed, or the slowest one.
    Requests without such a call are left out."""
    out = []
    for t in traces:
        calls = [s for s in t["spans"] if s["attributes"].get("peer.service") == service
                 and (s.get("error") or not failed)]
        if calls:
            s = max(calls, key=lambda s: s["start_ms"] if failed else s["duration_ms"])
            out.append({"trace_id": t["trace_id"], "span_id": s["id"], "path": t["path"],
                        "duration_ms": s["duration_ms"]})
    return out


def follow(service: str, calls: list[dict[str, Any]], traces: list[dict[str, Any]],
           errors: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """For each call, the request that it became in `service`, given that service's traces and captured errors.

    Matched on the caller's span id, which the caller generated, and not on the trace id alone: that one
    can come from a client, who may send the same one with every request.
    """
    requests = {(t["trace_id"], t["parent_id"]): t for t in traces if t.get("parent_id")}
    raised = {(e["trace_id"], e["span_id"]): e for e in errors if e.get("trace_id")}
    out = []
    for call in calls:
        found = None
        if t := requests.get((call["trace_id"], call["span_id"])):
            found = {k: t[k] for k in ("span_id", "method", "path", "status", "duration_ms")}
            if e := raised.get((t["trace_id"], t["span_id"])):
                frame = (e.get("frames") or [{}])[-1]
                found["error"] = {"type": e["type"], "message": e["message"][:MAX_MESSAGE],
                                  "file": frame.get("file"), "line": frame.get("line")}
        out.append({"trace_id": call["trace_id"], "path": call["path"], "call_ms": call["duration_ms"],
                    "request": found, "summary": _describe_call(service, call, found)})
    return out


def _describe_call(service: str, call: dict[str, Any], found: dict[str, Any] | None) -> str:
    waited = f"{call['path']} waited {call['duration_ms']:.0f} ms"
    if found is None:  # never arrived, still running, or no longer kept
        return f"{waited} for a call with no finished request in {service}'s traces"
    text = (f"{waited} for {service} {found['method']} {found['path']}, which answered {found['status']} "
            f"in {found['duration_ms']:.0f} ms")
    if e := found.get("error"):
        text += f" ({e['type']}: {e['message']}" + (f", at {e['file']}:{e['line']})" if e["file"] else ")")
    return text

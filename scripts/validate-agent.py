#!/usr/bin/env python3
"""Run isolated agent JVMs and verify their actual console exports; no collector."""
import json
import pathlib
import re
import subprocess
import sys

root = pathlib.Path(__file__).resolve().parents[1]
output = root / "build/agent"
output.mkdir(parents=True, exist_ok=True)
arguments = sys.argv[1:]
existing = "--existing" in arguments
modes = [arg for arg in arguments if arg != "--existing"] or ["sampled", "unsampled", "disabled"]
assert all(mode in {"sampled", "unsampled", "disabled"} for mode in modes)
summaries = []
for mode in modes:
    log = output / f"{mode}.log"
    # A supplied existing export can be verified without repeating the application.
    if not existing:
        with log.open("w") as stream:
            subprocess.run(["./gradlew", "agentValidation", "--warning-mode", "fail", f"-PagentMode={mode}"],
                           cwd=root, stdout=stream, stderr=subprocess.STDOUT, check=True, timeout=90)
    text = log.read_text()
    assert "BUILD SUCCESSFUL" in text, f"{mode}: application failed; inspect {log}"
    result = json.loads(next(line.split("AGENT_RESULT ", 1)[1] for line in text.splitlines() if "AGENT_RESULT " in line))
    spans = []
    metric_lines = []
    for line in text.splitlines():
        if "OtlpJsonLoggingSpanExporter - " in line:
            data = json.loads(line.split("OtlpJsonLoggingSpanExporter - ", 1)[1])
            for scope in data["scopeSpans"]:
                spans.extend(scope.get("spans", []))
        if "LoggingMetricExporter - metric:" in line and "InstrumentationScopeInfo{name=jpgmq," in line:
            metric_lines.append(line.split(", data=", 1)[1])
    if mode == "sampled":
        origins = {(context.split("-")[1], context.split("-")[2]) for context in result["contexts"]}
        receive = next(span for span in spans if span["name"] == "poll agent")
        assert {(link["traceId"], link["spanId"]) for link in receive["links"]} == origins
        assert receive["parentSpanId"] == result["processing"]
        exported = {(span["traceId"], span["spanId"]) for span in spans}
        assert origins <= exported, "A propagated context has no exported origin."
        assert len([span for span in spans if span["name"] == "publish agent"]) == 2
    else:
        assert not spans, f"{mode}: unexpectedly exported spans"
        if mode == "unsampled":
            assert all(int(context.split("-")[3], 16) & 1 == 0 for context in result["contexts"])
        else:
            assert result["contexts"] == [None, None, None]
    allowed = {"messaging.system.name", "messaging.operation.name", "messaging.operation.type", "error.type"}
    series = []
    for line in metric_lines:
        attrs = re.findall(r"(?:\battributes|\bgetAttributes)=\{([^{}]*)\}", line)
        series.append(len(attrs))
        for attributes in attrs:
            assert all(pair.split("=", 1)[0] in allowed for pair in attributes.split(", ") if pair), attributes
    if mode != "disabled":
        assert metric_lines, f"{mode}: no exported domain metrics"
        assert "name=messaging.client.sent.messages" in text and "name=messaging.client.consumed.messages" in text
        duration_lines = [line for line in text.splitlines() if "name=messaging.client.operation.duration," in line]
        assert duration_lines and all("getBoundaries=[0.005," in line for line in duration_lines), "Exported latency buckets do not resolve milliseconds."
    else:
        assert not metric_lines
    summary = {"mode": mode, "exported_spans": len(spans), "domain_metrics": len(metric_lines),
               "max_series_per_metric": max(series, default=0), "coroutine_and_header_checks": "passed"}
    summaries.append(summary)
    print(json.dumps(summary))
(output / "summary.json").write_text(json.dumps(summaries, indent=4) + "\n")

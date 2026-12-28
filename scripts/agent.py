"""Validate the example's OTLP JSON exports from the pinned Java agent."""
from collections import Counter, defaultdict
import json
import subprocess

from fixture import database, root

SYSTEM = "messaging.system.name"
DEST = "messaging.destination.name"
GROUP = "messaging.consumer.group.name"
OP = "messaging.operation.name"
TYPE = "messaging.operation.type"
COUNT = "messaging.batch.message_count"
WORK = "jpgmq.cleanup.operation"
BOUNDS = [0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0]


def attributes(item):
    result = {}
    for pair in item.get("attributes", []):
        key, value = pair["key"], pair["value"]
        assert key not in result and len(value) == 1, pair
        result[key] = int(value["intValue"]) if "intValue" in value else value["stringValue"]
    return result


def labels(op, topic="orders", group=None):
    result = {SYSTEM: "jpgmq", DEST: topic, OP: op}
    if group:
        result[GROUP] = group
    return result


def operation(op, topic="orders", group=None):
    kind = {"poll": "receive", "commit": "settle"}.get(op, "send")
    return {**labels(op, topic, group), TYPE: kind}


def identity(span):
    return span["traceId"], span["spanId"]


def span_attributes(span):
    # Two attributes come from the agent. Only the numeric thread ID varies.
    attrs = attributes(span)
    assert attrs.pop("thread.id", 0) > 0
    return attrs


def take_span(remaining, name, expected):
    matches = [s for s, attrs in remaining if s["name"] == name and attrs == expected]
    assert len(matches) == 1, (expected, [a for _, a in remaining])
    span = matches[0]
    remaining.remove((span, expected))
    return span


def check_links(span, origins):
    assert Counter(map(identity, span["links"])) == Counter(map(identity, origins)), span["name"]
    assert all(not attributes(link) for link in span["links"])


def check_spans(spans):
    shop = {s["name"]: s for s in spans["shop"]}
    assert len(spans["shop"]) == 2 and set(shop) == {"checkout", "dispatch"}
    jdbc = spans["io.opentelemetry.jdbc"]
    remaining = [(s, span_attributes(s)) for s in spans["jpgmq"]]

    def take(op, topic="orders", group=None, count=None, parent=None, links=()):
        attrs = operation(op, topic, group)
        if count is not None:
            attrs[COUNT] = count
        thread = "main"
        if op == "send":
            thread = "jpgmq-send"
        if op == "commit" and group != "billing":
            thread = "jpgmq-consumer"
        attrs["thread.name"] = thread
        span = take_span(remaining, f"{op} {topic}", attrs)
        assert span["kind"] == (4 if op.startswith("publish") else 3)
        assert not span.get("status", {}).get("code") and not span.get("events")
        if parent:
            assert (span["traceId"], span["parentSpanId"]) == identity(shop[parent])
        else:
            assert not span.get("parentSpanId")
        check_links(span, links)
        children = [attributes(s) for s in jdbc if (s["traceId"], s.get("parentSpanId")) == identity(span)]
        if op == "commit":
            assert children
            if group == "billing":
                assert sum("INSERT INTO history" in c["db.statement"] for c in children) == 2
        elif op != "poll":
            assert any("INSERT INTO jpgmq.log_" in c["db.statement"] for c in children), attrs
        return span

    created = take("publish_in_transaction", count=1, parent="checkout")
    take("send", count=1, links=[shop["checkout"]])
    shipped = take("publish", parent="dispatch")
    origins = [created, shop["checkout"], shipped]
    take("poll", group="audit", count=3, parent="dispatch", links=origins)
    take("commit", group="audit", count=3, parent="dispatch")
    prices = take("publish", "prices", count=2)
    take("poll", "prices", "initial-prices", 2, links=[prices])
    take("commit", "prices", "initial-prices", 2)
    take("poll", group="billing", count=2, links=origins[:2])
    take("poll", group="billing", count=1, links=[shipped])
    take("commit", group="billing", count=2)
    assert not remaining, [a for _, a in remaining]
    assert any(s.get("parentSpanId") == shop["dispatch"]["spanId"] and
               "WITH me AS" in attributes(s).get("db.statement", "") for s in jdbc)


DURATION = "messaging.client.operation.duration"
SENT = "messaging.client.sent.messages"
CONSUMED = "messaging.client.consumed.messages"
WAIT = "jpgmq.send.buffer.duration"
TOTALS = {
    DURATION: [(operation("publish_in_transaction"), 1), (operation("send"), 1),
               (operation("publish"), 1), (operation("publish", "prices"), 1)],
    SENT: [(labels("send"), 1), (labels("publish"), 1), (labels("publish", "prices"), 2)],
    CONSUMED: [],
    WAIT: [({DEST: "orders"}, 1)],
}
GROUPS = {"audit": "orders", "billing": "orders", "initial-prices": "prices"}
for group, topic in GROUPS.items():
    TOTALS[DURATION].extend([(operation("poll", topic, group), 1 if topic == "prices" else 2),
                             (operation("commit", topic, group), 1)])
    TOTALS[CONSUMED].append((labels("poll", topic, group), 2 if topic == "prices" else 3))

GAUGES = {"jpgmq.consumer.lag": "{message}", "jpgmq.consumer.partitions": "{partition}",
          "jpgmq.consumer.last_poll": "s", "jpgmq.send.buffer.messages": "{message}", "jpgmq.send.buffer.size": "By"}


INSTRUMENTS = {name: ("gauge", unit) for name, unit in GAUGES.items()}
INSTRUMENTS.update({
    DURATION: ("histogram", "s"), WAIT: ("histogram", "s"),
    SENT: ("sum", "{message}"), CONSUMED: ("sum", "{message}"),
    "jpgmq.cleanup.duration": ("histogram", "s"), "jpgmq.cleanup.overdue_topics": ("gauge", "{topic}"),
})


def point_value(point, kind, name):
    if kind == "histogram":
        assert point["explicitBounds"] == BOUNDS, name
        counts = list(map(int, point["bucketCounts"]))
        assert len(counts) == len(BOUNDS) + 1 and sum(counts) == int(point["count"])
        return int(point["count"])
    return point["asDouble"] if name == "jpgmq.consumer.last_poll" else int(point["asInt"])


def check_metric(metric, sampled):
    name = metric["name"]
    kind, unit = INSTRUMENTS[name]
    assert metric["unit"] == unit and kind in metric, name
    if kind == "sum":
        assert metric[kind]["isMonotonic"]
    points = metric[kind]["dataPoints"]
    assert points, name
    values = {}
    for point in points:
        attrs = attributes(point)
        value = point_value(point, kind, name)
        assert value >= 0
        if name in TOTALS:
            assert any(attrs == expected for expected, _ in TOTALS[name]), (name, attrs)
            key = frozenset(attrs.items())
            assert key not in values
            values[key] = value
        elif name.startswith("jpgmq.consumer."):
            assert attrs in [{GROUP: g, DEST: t} for g, t in GROUPS.items()], attrs
            if attrs[GROUP] == "audit" and name != "jpgmq.consumer.last_poll":
                assert value == (1 if name.endswith("partitions") else 0)
        elif name.startswith("jpgmq.send."):
            assert attrs == {DEST: "orders"}
            charge = 68 + (75 if sampled else 0)
            assert value in (0, charge if name.endswith("size") else 1)
        elif name == "jpgmq.cleanup.duration":
            # An automatic pass may fall inside this short run.
            assert attrs in [{WORK: "look"}, {WORK: "report"}, {WORK: "check", DEST: "orders"},
                             {WORK: "check", DEST: "prices"}], attrs
        else:
            assert name == "jpgmq.cleanup.overdue_topics" and not attrs and value == 0, name
    return values


def check_metrics(metrics, sampled):
    # Gauges disappear on close. Counters and histograms are cumulative.
    latest = {}
    for metric in metrics:
        latest[metric["name"]] = check_metric(metric, sampled)
    assert GAUGES.keys() <= latest.keys(), latest.keys()
    for name, series in TOTALS.items():
        expected = {frozenset(attrs.items()): n for attrs, n in series}
        assert latest.get(name) == expected, (name, latest.get(name))


def verify(lines, mode, version):
    spans = defaultdict(list)
    metrics = []
    completed = loaded = False
    for line in lines:
        completed |= line.strip() == "seed completed"
        loaded |= "opentelemetry-javaagent - version: 2.33.1" in line
        if "OtlpJsonLogging" not in line or "Exporter - " not in line:
            continue
        export = json.loads(line.split("Exporter - ", 1)[1])
        assert mode != "disabled", "Disabled SDK exported telemetry"
        service, = [a["value"]["stringValue"] for a in export["resource"]["attributes"] if a["key"] == "service.name"]
        assert service == "jpgmq-" + mode
        for key in ("scopeSpans", "scopeMetrics"):
            for data in export.get(key, []):
                scope = data["scope"]
                if scope["name"] == "jpgmq":
                    assert scope["version"] == version
                    metrics.extend(data.get("metrics", []))
                if "spans" in data:
                    spans[scope["name"]].extend(data["spans"])
    assert loaded and completed, f"{mode}: agent or application did not run"
    if mode == "sampled":
        check_spans(spans)
    else:
        assert not spans, f"{mode}: unexpected spans"
    if mode != "disabled":
        check_metrics(metrics, mode == "sampled")
    return {"mode": mode, "spans": {k: len(v) for k, v in spans.items()},
            "metrics": sorted({m["name"] for m in metrics})}


def run(mode, version, agent):
    # Keep resource attributes, SQL and environment details out of retained logs.
    libs = root / "examples/consumer/build/install/jpgmq-consumer-example/lib"
    sampler = "always_off" if mode == "unsampled" else "always_on"
    command = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=2", f"-javaagent:{agent}",
               f"-Dotel.service.name=jpgmq-{mode}", "-Dotel.traces.exporter=logging-otlp",
               "-Dotel.metrics.exporter=logging-otlp", "-Dotel.logs.exporter=none",
               "-Dotel.metric.export.interval=150", f"-Dotel.traces.sampler={sampler}",
               "-Dotel.sdk.disabled=" + str(mode == "disabled").lower(), "-cp", str(libs / "*"), "example.MainKt", "seed"]
    with database() as env:
        output = subprocess.run(command, env={k: v for k, v in env.items() if not k.startswith("OTEL_")},
                                capture_output=True, text=True, check=True, timeout=90)
    return verify((output.stdout + output.stderr).splitlines(), mode, version)

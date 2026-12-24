import unittest

import agent


def encoded(attrs):
    return [{"key": k, "value": {"intValue" if isinstance(v, int) else "stringValue": str(v)}}
            for k, v in attrs.items()]


def broken(attrs):
    changed = dict(attrs)
    value = changed.pop("messaging.destination.name")
    yield changed
    yield {**changed, "messaging.topic": value}
    yield {**attrs, "key": "unbounded"}


class AgentTest(unittest.TestCase):
    def test_span_requires_exact_attributes(self):
        expected = {**agent.operation("poll", group="audit"), agent.COUNT: 3, "thread.name": "main"}

        def take(attrs):
            span = {"name": "poll orders", "attributes": encoded(attrs)}
            return agent.take_span([(span, agent.span_attributes(span))], "poll orders", expected)

        attrs = {**expected, "thread.id": 3}
        take(attrs)
        for variant in [*broken(attrs), expected]:
            with self.subTest(variant=variant), self.assertRaises(AssertionError):
                take(variant)

    def test_each_point_requires_exact_attributes(self):
        attrs = agent.labels("poll", group="billing")
        point = {"asInt": "3", "attributes": encoded(attrs)}
        other = {"asInt": "3", "attributes": encoded(agent.labels("poll", group="audit"))}
        metric = {"name": agent.CONSUMED, "unit": "{message}",
                  "sum": {"isMonotonic": True, "dataPoints": [other, point]}}
        agent.check_metric(metric, True)
        for variant in broken(attrs):
            point["attributes"] = encoded(variant)
            with self.subTest(variant=variant), self.assertRaises(AssertionError):
                agent.check_metric(metric, True)

    def test_unit_and_buckets_of_every_series(self):
        def duration(op):
            return {"count": "1", "attributes": encoded(agent.operation(op)),
                    "explicitBounds": agent.BOUNDS[:], "bucketCounts": ["1"] + ["0"] * len(agent.BOUNDS)}

        points = [duration("send"), duration("publish")]
        metric = {"name": agent.DURATION, "unit": "s", "histogram": {"dataPoints": points}}
        agent.check_metric(metric, False)
        with self.assertRaises(AssertionError):
            agent.check_metric({**metric, "unit": "ms"}, False)
        points[1]["explicitBounds"][1] = 1
        with self.assertRaises(AssertionError):
            agent.check_metric(metric, False)

    def test_links_match_both_ids_and_multiplicity(self):
        origin = {"traceId": "a", "spanId": "b"}
        agent.check_links({"links": [origin]}, [origin])
        for links in ([], [origin, origin], [dict(origin, traceId="c")], [dict(origin, spanId="d")]):
            with self.subTest(links=links), self.assertRaises(AssertionError):
                agent.check_links({"name": "send orders", "links": links}, [origin])

    def test_wrong_mode_and_empty_output_fail(self):
        for mode in ("sampled", "unsampled", "disabled"):
            with self.assertRaises(AssertionError):
                agent.verify(["seed completed"], mode, "1.0")
        with self.assertRaises(AssertionError):
            agent.verify(['OtlpJsonLoggingSpanExporter - {"resource":{"attributes":['
                          '{"key":"service.name","value":{"stringValue":"jpgmq-disabled"}}]}}'], "sampled", "1.0")

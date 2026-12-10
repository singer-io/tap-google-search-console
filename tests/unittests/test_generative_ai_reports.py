import json
import unittest
from unittest import mock

from tap_google_search_console.discover import get_schemas
from tap_google_search_console.streams import (
    PerformanceReportGenerativeAiCountry,
    PerformanceReportGenerativeAiDate,
    PerformanceReportGenerativeAiDevice,
    PerformanceReportGenerativeAiPage,
)

GENERATIVE_AI_STREAMS = [
    PerformanceReportGenerativeAiDate,
    PerformanceReportGenerativeAiCountry,
    PerformanceReportGenerativeAiDevice,
    PerformanceReportGenerativeAiPage,
]


class FakeClient:
    """Returns one page of rows for the first request and no rows afterwards."""

    def __init__(self, rows):
        self.rows = rows
        self.bodies = []

    def post(self, path, endpoint=None, data=None):
        self.bodies.append(json.loads(data))
        if len(self.bodies) == 1:
            return {"rows": self.rows, "responseAggregationType": "byPage"}
        return {"responseAggregationType": "byPage"}


class TestGenerativeAiReports(unittest.TestCase):
    def test_payload_requests_generative_ai_scope(self):
        for stream_class in GENERATIVE_AI_STREAMS:
            with self.subTest(stream=stream_class.tap_stream_id):
                stream = stream_class(config={})
                for sub_type in stream.sub_types:
                    payload = stream.make_payload(sub_type, "2026-06-01", "2026-06-30", {})
                    self.assertEqual(payload["scope"], "generativeAi")
                    self.assertEqual(payload["type"], sub_type)
                    self.assertEqual(payload["aggregationType"], "auto")
                    self.assertEqual(payload["dimensions"][0], "date")

    def test_sub_types_are_supported_by_generative_ai_scope(self):
        for stream_class in GENERATIVE_AI_STREAMS:
            with self.subTest(stream=stream_class.tap_stream_id):
                self.assertLessEqual(set(stream_class.sub_types), {"discover", "web", "webMultimodal"})
        self.assertNotIn("discover", PerformanceReportGenerativeAiDevice.sub_types)

    def test_bookmark_starts_at_first_day_with_data(self):
        stream = PerformanceReportGenerativeAiDate(config={})
        self.assertEqual(
            stream.get_bookmark({}, stream.tap_stream_id, "sc-domain:example.com", "web", "2024-01-01T00:00:00Z"),
            "2026-05-18T00:00:00Z",
        )

    def test_bookmark_after_first_day_with_data_is_kept(self):
        stream = PerformanceReportGenerativeAiDate(config={})
        state = {"bookmarks": {stream.tap_stream_id: {"sc-domain:example.com": {"web": "2026-07-01T00:00:00.000000Z"}}}}
        self.assertEqual(
            stream.get_bookmark(state, stream.tap_stream_id, "sc-domain:example.com", "web", "2024-01-01T00:00:00Z"),
            "2026-07-01T00:00:00.000000Z",
        )

    def test_schemas_have_no_position(self):
        schemas, _ = get_schemas()
        for stream_class in GENERATIVE_AI_STREAMS:
            with self.subTest(stream=stream_class.tap_stream_id):
                properties = schemas[stream_class.tap_stream_id]["properties"]
                self.assertNotIn("position", properties)
                self.assertLessEqual(set(stream_class.key_properties), set(properties))

    @mock.patch("tap_google_search_console.streams.abstract.write_state")
    @mock.patch("tap_google_search_console.streams.abstract.write_record")
    def test_sync_writes_rows_with_search_type(self, mocked_write_record, mocked_write_state):
        rows = [{"keys": ["2026-05-18", "https://example.com/a"], "clicks": 3, "impressions": 40, "ctr": 0.075}]
        client = FakeClient(rows)
        stream = PerformanceReportGenerativeAiPage(
            client=client, config={"site_urls": "sc-domain:example.com", "start_date": "2024-01-01T00:00:00Z"}
        )
        stream.sub_types = ["web"]
        schemas, schema_metadata = get_schemas()
        stream_metadata = {tuple(m["breadcrumb"]): m["metadata"] for m in schema_metadata[stream.tap_stream_id]}

        stream.sync({}, schemas[stream.tap_stream_id], stream_metadata)

        first_body = client.bodies[0]
        self.assertEqual(first_body["startDate"], "2026-05-18")
        self.assertEqual(first_body["scope"], "generativeAi")
        self.assertEqual(first_body["type"], "web")
        stream_name, record = mocked_write_record.call_args_list[0].args
        self.assertEqual(stream_name, "performance_report_generative_ai_page")
        self.assertEqual(record["search_type"], "web")
        self.assertEqual(record["site_url"], "sc-domain:example.com")
        self.assertEqual(record["page"], "https://example.com/a")
        self.assertEqual(record["clicks"], 3)
        self.assertNotIn("position", record)

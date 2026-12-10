import json
import unittest
from datetime import datetime, timezone
from unittest import mock

from tap_google_search_console.streams import PerformanceReportCountry

SITE = "sc-domain:example.com"


class FakeClient:
    """Returns `rows_per_day` rows for every day of a window that falls in `days_with_data`."""

    def __init__(self, days_with_data, rows_per_day=1):
        self.days_with_data = days_with_data
        self.rows_per_day = rows_per_day
        self.bodies = []

    def post(self, path, endpoint=None, data=None):
        body = json.loads(data)
        self.bodies.append(body)
        days = [d for d in self.days_with_data if body["startDate"] <= d <= body["endDate"]]
        rows = [{"keys": [day, f"C{i:02d}"], "clicks": 1, "impressions": 2, "ctr": 0.5, "position": 1.0}
                for day in days for i in range(self.rows_per_day)]
        page = rows[body["startRow"]:body["startRow"] + body["rowLimit"]]
        return {"rows": page, "responseAggregationType": "byProperty"} if page else {
            "responseAggregationType": "byProperty"}


@mock.patch("tap_google_search_console.streams.abstract.write_state")
@mock.patch("tap_google_search_console.streams.abstract.write_record")
class TestDateWindows(unittest.TestCase):
    def sync(self, client, row_limit=10000):
        stream = PerformanceReportCountry(client=client, config={"site_urls": SITE, "start_date": "2026-01-01T00:00:00Z"})
        stream.now_dt_tm = datetime(2026, 4, 15, tzinfo=timezone.utc)
        stream.row_limit = row_limit
        stream.get_records_for_sub_type(SITE, "web", {}, {}, {})
        return [(b["startDate"], b["endDate"]) for b in client.bodies if b["startRow"] == 0]

    def test_empty_window_does_not_skip_the_next_window(self, mocked_write_record, mocked_write_state):
        windows = self.sync(FakeClient(days_with_data=["2026-02-10"]))

        self.assertEqual(
            windows,
            [("2026-01-01", "2026-01-31"), ("2026-01-31", "2026-03-02"), ("2026-03-02", "2026-04-01"),
             ("2026-04-01", "2026-04-15")],
        )
        self.assertEqual(mocked_write_record.call_count, 1)

    def test_window_ending_on_a_full_page_does_not_skip_the_next_window(
        self, mocked_write_record, mocked_write_state
    ):
        windows = self.sync(FakeClient(days_with_data=["2026-01-10", "2026-02-10"], rows_per_day=5), row_limit=5)

        self.assertEqual(windows[:2], [("2026-01-01", "2026-01-31"), ("2026-01-31", "2026-03-02")])
        self.assertEqual(mocked_write_record.call_count, 10)

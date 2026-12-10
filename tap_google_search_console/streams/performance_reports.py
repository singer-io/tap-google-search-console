from typing import Dict

from singer import utils
from singer.logger import get_logger

from .abstract import IncrementalTableStream

LOGGER = get_logger()


class PerformanceReportCustom(IncrementalTableStream):
    """Class Representing the `performance_report_custom` Stream."""

    tap_stream_id = "performance_report_custom"
    key_properties = ["site_url", "search_type", "date", "dimensions_hash_key"]
    valid_replication_keys = ("date",)

    body_params = {"aggregationType": "auto"}
    dimension_list = ["date", "country", "device", "page", "query"]


class PerformanceReportDate(IncrementalTableStream):
    """Class Representing the `performance_report_date` Stream."""

    tap_stream_id = "performance_report_date"
    key_properties = ["site_url", "search_type", "date"]
    valid_replication_keys = ("date",)

    body_params = {"aggregationType": "byProperty", "dimensions": ["date"]}


class PerformanceReportCountry(IncrementalTableStream):
    """Class Representing the `performance_report_country` Stream."""

    tap_stream_id = "performance_report_country"
    key_properties = ["site_url", "search_type", "date", "country"]
    valid_replication_keys = ("date",)

    body_params = {"aggregationType": "byProperty", "dimensions": ["date", "country"]}


class PerformanceReportDevices(IncrementalTableStream):
    """Class Representing the `performance_report_device` Stream."""

    tap_stream_id = "performance_report_device"
    key_properties = ["site_url", "search_type", "date", "device"]
    # Excluding discover sub_type since Requests for Discover cannot be grouped by device.
    # this also overwrites the sub_types attribute declared for class IncrementalTableStream
    # in abstract.py
    sub_types = ["googleNews", "image", "news", "video", "web"]
    valid_replication_keys = ("date",)

    body_params = {"aggregationType": "byProperty", "dimensions": ["date", "device"]}


class PerformanceReportPage(IncrementalTableStream):
    """Class Representing the `performance_report_page` Stream."""

    tap_stream_id = "performance_report_page"
    key_properties = ["site_url", "search_type", "date", "page"]
    valid_replication_keys = ("date", "page")

    body_params = {"aggregationType": "byPage", "dimensions": ["date", "page"]}


class PerformanceReportQuery(IncrementalTableStream):
    """Class Representing the `performance_report_query` Stream."""

    tap_stream_id = "performance_report_query"
    key_properties = ["site_url", "search_type", "date", "query"]
    # Excluding discover and googleNews since query seems to be an invalid argument while
    # grouping data for discover and googleNews
    # this also overwrites the sub_types attribute declared for class IncrementalTableStream
    # in abstract.py
    sub_types = ["image", "news", "video", "web"]
    valid_replication_keys = ("date",)

    body_params = {"aggregationType": "byProperty", "dimensions": ["date", "query"]}


class GenerativeAiReport(IncrementalTableStream):
    """Base class for reports on performance in generative AI features only."""

    sub_types = ["discover", "web", "webMultimodal"]
    valid_replication_keys = ("date",)
    data_start_date = "2026-05-18T00:00:00Z"

    @classmethod
    def get_bookmark(cls, state: Dict, stream: str, site: str, sub_type: str, default: str) -> str:
        """Fetches the bookmark, moved forward to the first day with generative AI data."""
        bookmark = super().get_bookmark(state, stream, site, sub_type, default)
        return max(bookmark, cls.data_start_date, key=utils.strptime_to_utc)


class PerformanceReportGenerativeAiDate(GenerativeAiReport):
    """Class Representing the `performance_report_generative_ai_date` Stream."""

    tap_stream_id = "performance_report_generative_ai_date"
    key_properties = ["site_url", "search_type", "date"]

    body_params = {"aggregationType": "auto", "scope": "generativeAi", "dimensions": ["date"]}


class PerformanceReportGenerativeAiCountry(GenerativeAiReport):
    """Class Representing the `performance_report_generative_ai_country` Stream."""

    tap_stream_id = "performance_report_generative_ai_country"
    key_properties = ["site_url", "search_type", "date", "country"]

    body_params = {"aggregationType": "auto", "scope": "generativeAi", "dimensions": ["date", "country"]}


class PerformanceReportGenerativeAiDevice(GenerativeAiReport):
    """Class Representing the `performance_report_generative_ai_device` Stream."""

    tap_stream_id = "performance_report_generative_ai_device"
    key_properties = ["site_url", "search_type", "date", "device"]
    # Requests for Discover cannot be grouped by device
    sub_types = ["web", "webMultimodal"]

    body_params = {"aggregationType": "auto", "scope": "generativeAi", "dimensions": ["date", "device"]}


class PerformanceReportGenerativeAiPage(GenerativeAiReport):
    """Class Representing the `performance_report_generative_ai_page` Stream."""

    tap_stream_id = "performance_report_generative_ai_page"
    key_properties = ["site_url", "search_type", "date", "page"]

    body_params = {"aggregationType": "auto", "scope": "generativeAi", "dimensions": ["date", "page"]}

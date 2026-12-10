from .performance_reports import (
    PerformanceReportCountry,
    PerformanceReportCustom,
    PerformanceReportDate,
    PerformanceReportDevices,
    PerformanceReportGenerativeAiCountry,
    PerformanceReportGenerativeAiDate,
    PerformanceReportGenerativeAiDevice,
    PerformanceReportGenerativeAiPage,
    PerformanceReportPage,
    PerformanceReportQuery,
)
from .sitemaps import Sitemaps
from .sites import Sites

STREAMS = {
    Sites.tap_stream_id: Sites,
    Sitemaps.tap_stream_id: Sitemaps,
    PerformanceReportCustom.tap_stream_id: PerformanceReportCustom,
    PerformanceReportDate.tap_stream_id: PerformanceReportDate,
    PerformanceReportCountry.tap_stream_id: PerformanceReportCountry,
    PerformanceReportDevices.tap_stream_id: PerformanceReportDevices,
    PerformanceReportPage.tap_stream_id: PerformanceReportPage,
    PerformanceReportQuery.tap_stream_id: PerformanceReportQuery,
    PerformanceReportGenerativeAiDate.tap_stream_id: PerformanceReportGenerativeAiDate,
    PerformanceReportGenerativeAiCountry.tap_stream_id: PerformanceReportGenerativeAiCountry,
    PerformanceReportGenerativeAiDevice.tap_stream_id: PerformanceReportGenerativeAiDevice,
    PerformanceReportGenerativeAiPage.tap_stream_id: PerformanceReportGenerativeAiPage,
}

"""RSS 2.0 XML feed generator for detected water and air quality anomalies."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections.abc import Sequence
from datetime import UTC, datetime
from email.utils import format_datetime

from app.models import Anomaly, ensure_utc

RSS_FEED_TITLE = "LWAQAAS — Local Water & Air Quality Anomaly Alerts"
RSS_FEED_DESCRIPTION = (
    "Real-time statistical (24h rolling Z-score) and AirNow AQI threshold anomaly alerts "
    "for local air and water quality sensors."
)


_ILLEGAL_XML_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _sanitize_xml_text(value: str) -> str:
    """Strip ASCII control characters forbidden in XML 1.0 documents."""
    return _ILLEGAL_XML_CHARS_RE.sub("", value)


def _format_rfc2822(dt: datetime) -> str:
    """Format a datetime as an RFC 2822 GMT timestamp required by RSS 2.0."""
    return format_datetime(ensure_utc(dt), usegmt=True)


def _format_anomaly_description(anomaly: Anomaly) -> str:
    """Build a human-readable plain-text summary for an RSS item description."""
    parts = [
        f"Severity: {anomaly.severity.upper()}",
        f"Source: {anomaly.source}",
        f"Station: {anomaly.station_id}",
        f"Metric: {anomaly.metric}",
        f"Value: {anomaly.value:g}",
        f"Reason: {anomaly.reason}",
    ]
    if anomaly.rolling_mean is not None:
        parts.append(f"24h Mean: {anomaly.rolling_mean:.2f}")
    if anomaly.rolling_std is not None:
        parts.append(f"24h Std Dev: {anomaly.rolling_std:.2f}")
    if anomaly.z_score is not None:
        parts.append(f"Z-score: {anomaly.z_score:.2f}")
    return " | ".join(parts)


def build_anomalies_rss(
    anomalies: Sequence[Anomaly],
    *,
    base_url: str = "http://localhost:8000",
    ttl_minutes: int = 15,
    generated_at: datetime | None = None,
) -> str:
    """Serialize up to 20 recent `Anomaly` records into a valid RSS 2.0 XML document."""
    clean_base = base_url.strip().rstrip("/") or "http://localhost:8000"
    now_utc = ensure_utc(generated_at) if generated_at is not None else datetime.now(UTC)

    rss_el = ET.Element("rss", attrib={"version": "2.0"})
    channel = ET.SubElement(rss_el, "channel")

    ET.SubElement(channel, "title").text = RSS_FEED_TITLE
    ET.SubElement(channel, "link").text = f"{clean_base}/"
    ET.SubElement(channel, "description").text = RSS_FEED_DESCRIPTION
    ET.SubElement(channel, "language").text = "en-us"
    ET.SubElement(channel, "lastBuildDate").text = _format_rfc2822(now_utc)
    ET.SubElement(channel, "ttl").text = str(max(1, ttl_minutes))

    for anomaly in list(anomalies)[:20]:
        item = ET.SubElement(channel, "item")
        item_id = anomaly.id if anomaly.id is not None else anomaly.reading_id
        ET.SubElement(item, "title").text = _sanitize_xml_text(
            f"[{anomaly.severity.upper()}] {anomaly.source.upper()} "
            f"{anomaly.metric} = {anomaly.value:g} ({anomaly.station_id})"
        )
        ET.SubElement(item, "link").text = f"{clean_base}/anomalies"
        guid = ET.SubElement(item, "guid", attrib={"isPermaLink": "false"})
        guid.text = f"lwaqaas-anomaly-{item_id}"
        ET.SubElement(item, "pubDate").text = _format_rfc2822(anomaly.detected_at)
        ET.SubElement(item, "category").text = _sanitize_xml_text(anomaly.severity)
        ET.SubElement(item, "description").text = _sanitize_xml_text(
            _format_anomaly_description(anomaly)
        )

    ET.indent(rss_el, space="  ")
    xml_body = ET.tostring(rss_el, encoding="unicode")
    return f'<?xml version="1.0" encoding="UTF-8"?>\n{xml_body}\n'

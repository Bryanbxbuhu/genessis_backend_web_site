"""Narrow correction to Miami's December 2026 G20 travel guidance."""

from copy import deepcopy
from datetime import date, datetime
from zoneinfo import ZoneInfo

COUNTY_URL = "https://www.miamidade.gov/global/news-item.page?Mduid_news=news1796160279599388"
ROAD_GUIDANCE = "Allow extra time in Miami-Dade Dec. 10–16 due to G20 road closures and detours."
TROLLEY_GUIDANCE = "The City of Doral says its trolley service will be suspended Dec. 10–15."
TRAVEL_GUIDANCE = f"Planned travel advisory: {ROAD_GUIDANCE} {TROLLEY_GUIDANCE} The summit is Dec. 14–15."


def _about_g20(value):
    return isinstance(value, str) and "g20" in value.casefold()


def correct_miami_g20(report, city_key, *, today=None):
    """Restore planned G20 guidance without changing freshness or incident totals."""
    if city_key != "miami":
        return report
    today = today or datetime.now(ZoneInfo("America/New_York")).date()
    if not date(2026, 12, 7) <= today <= date(2026, 12, 16):
        return report

    result = deepcopy(report)
    # The web and PDF can read different aliases. Keep one advisory in each
    # populated priority list, and create the top-level fallback if absent.
    summary = result.get("executive_summary")
    if not any(isinstance(result.get(key), list) for key in ("priority_actions", "top_actions")):
        result["top_actions"] = []
    for container in (result, summary):
        if not isinstance(container, dict):
            continue
        for key in ("priority_actions", "top_actions"):
            actions = container.get(key)
            if isinstance(actions, list):
                container[key] = [TRAVEL_GUIDANCE, *(action for action in actions if not _about_g20(action))]

    county_source = {"name": "Miami-Dade County", "type": "Official", "url": COUNTY_URL}
    contacts = result.get("contacts_sources")
    if not isinstance(result.get("sources"), list):
        result["sources"] = []
    for container in (result, contacts):
        if not isinstance(container, dict) or not isinstance(container.get("sources"), list):
            continue
        sources = container["sources"]
        if not any(isinstance(source, dict) and source.get("url") == COUNTY_URL for source in sources):
            sources.append(county_source.copy())

    current = result.get("current_incidents")
    for container in (result, current):
        if not isinstance(container, dict):
            continue
        for key in ("incidents", "incidents_table_rows"):
            rows = container.get(key)
            if not isinstance(rows, list):
                continue
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if any(_about_g20(row.get(k)) for k in ("impact", "summary", "headline", "title")):
                    row["impact"] = TRAVEL_GUIDANCE
                    row["url"] = COUNTY_URL

    for key in ("opsec", "opsec_section"):
        section = result.get(key)
        if not isinstance(section, dict) or not isinstance(section.get("contextual_tips"), list):
            continue
        for row in section["contextual_tips"]:
            if isinstance(row, dict) and any(
                _about_g20(row.get(k)) for k in ("tip", "guidance", "why_now", "reason")
            ):
                row["tip"] = ROAD_GUIDANCE
                row["why_now"] = TROLLEY_GUIDANCE
                row["evidence"] = [COUNTY_URL]
    return result

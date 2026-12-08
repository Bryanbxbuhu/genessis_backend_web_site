"""Narrow correction to Miami's December 2026 G20 travel guidance."""

from copy import deepcopy
from datetime import date, datetime
from zoneinfo import ZoneInfo

COUNTY_URL = "https://www.miamidade.gov/global/news-item.page?Mduid_news=news1796160279599388"
ROAD_GUIDANCE = "Allow extra time in Miami-Dade Dec. 10–16 due to G20 road closures and detours."
TROLLEY_GUIDANCE = "The City of Doral says its trolley service will be suspended Dec. 10–15."
TRAVEL_GUIDANCE = f"{ROAD_GUIDANCE} {TROLLEY_GUIDANCE}"


def _about_g20(value):
    return isinstance(value, str) and "g20" in value.casefold()


def correct_miami_g20(report, city_key, *, today=None):
    """Replace existing G20 guidance without changing freshness or unrelated fields."""
    if city_key != "miami":
        return report
    today = today or datetime.now(ZoneInfo("America/New_York")).date()
    if not date(2026, 12, 7) <= today <= date(2026, 12, 16):
        return report

    result = deepcopy(report)
    summary = result.get("executive_summary")
    for container in (result, summary):
        if not isinstance(container, dict):
            continue
        for key in ("priority_actions", "top_actions"):
            actions = container.get(key)
            if isinstance(actions, list):
                for i, action in enumerate(actions):
                    if _about_g20(action):
                        actions[i] = TRAVEL_GUIDANCE
                        break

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

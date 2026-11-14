"""Install Chromium, retrying transient browser/OS-package download failures."""

import argparse
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def region_needs_browser(region, *, cities=None, sources=None):
    """Return whether a region's sync uses a Playwright-scraped source.

    Scheduled jobs skip PDF rendering, so sources of type ``playwright`` are
    their only use of Chromium. A source without a city applies to every region.
    """
    from helpers.region_scope import select_city_keys_for_region

    if cities is None or sources is None:
        import config

        cities, sources = config.CITIES, config.SOURCES

    city_keys = set(select_city_keys_for_region(cities, region))
    return any(
        source.get("type") == "playwright"
        and source.get("enabled", True)
        and (source.get("city_key") is None or source.get("city_key") in city_keys)
        for source in sources
    )


def install_chromium(*, with_deps=False, attempts=3):
    command = [sys.executable, "-m", "playwright", "install"]
    if with_deps:
        command.append("--with-deps")
    command.append("chromium")
    for attempt in range(1, attempts + 1):
        result = subprocess.run(command)
        if result.returncode == 0:
            return 0
        if attempt == attempts:
            return result.returncode
        delay = 15 * attempt
        print(f"Chromium installation failed (attempt {attempt}/{attempts}); retrying in {delay}s.", flush=True)
        time.sleep(delay)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--with-deps", action="store_true")
    parser.add_argument(
        "--region",
        help="install only if this region (americas, europe, asia) has a Playwright source",
    )
    args = parser.parse_args()
    if args.region and not region_needs_browser(args.region):
        print(f"No Playwright sources for region '{args.region}'; skipping Chromium installation.")
        raise SystemExit(0)
    raise SystemExit(install_chromium(with_deps=args.with_deps))

from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from scripts.install_playwright import install_chromium


class ChromiumInstallTests(TestCase):
    @patch("scripts.install_playwright.time.sleep")
    @patch("scripts.install_playwright.subprocess.run")
    def test_success_needs_no_retry(self, run, sleep):
        run.return_value = SimpleNamespace(returncode=0)
        self.assertEqual(install_chromium(with_deps=True), 0)
        self.assertEqual(run.call_args.args[0][-2:], ["--with-deps", "chromium"])
        run.assert_called_once()
        sleep.assert_not_called()

    @patch("scripts.install_playwright.time.sleep")
    @patch("scripts.install_playwright.subprocess.run")
    def test_transient_failure_retries(self, run, sleep):
        run.side_effect = [SimpleNamespace(returncode=100), SimpleNamespace(returncode=0)]
        self.assertEqual(install_chromium(), 0)
        self.assertEqual(run.call_count, 2)
        sleep.assert_called_once_with(15)

    @patch("scripts.install_playwright.time.sleep")
    @patch("scripts.install_playwright.subprocess.run")
    def test_exhausted_retries_preserve_failure(self, run, sleep):
        run.return_value = SimpleNamespace(returncode=100)
        self.assertEqual(install_chromium(), 100)
        self.assertEqual(run.call_count, 3)
        self.assertEqual(sleep.call_count, 2)


class RegionBrowserNeedTests(TestCase):
    SOURCES = [
        {"type": "playwright", "enabled": True, "city_key": "miami"},
        {"type": "playwright", "enabled": False, "city_key": "tokyo"},
        {"type": "rss", "enabled": True, "city_key": "paris"},
    ]
    CITIES = {key: {"enabled": True} for key in ("miami", "tokyo", "paris")}

    def _needs(self, region):
        from scripts.install_playwright import region_needs_browser

        return region_needs_browser(region, cities=self.CITIES, sources=self.SOURCES)

    def test_region_with_enabled_playwright_source_needs_browser(self):
        self.assertTrue(self._needs("americas"))

    def test_region_without_playwright_source_skips_browser(self):
        self.assertFalse(self._needs("europe"))

    def test_disabled_playwright_source_does_not_need_browser(self):
        self.assertFalse(self._needs("asia"))

    def test_global_playwright_source_needs_browser_everywhere(self):
        sources = self.SOURCES + [{"type": "playwright", "enabled": True, "city_key": None}]
        from scripts.install_playwright import region_needs_browser

        self.assertTrue(region_needs_browser("europe", cities=self.CITIES, sources=sources))

    @patch("scripts.install_playwright.subprocess.run")
    def test_real_config_matches_workflow_expectations(self, run):
        from scripts.install_playwright import region_needs_browser

        self.assertTrue(region_needs_browser("americas"))
        run.assert_not_called()

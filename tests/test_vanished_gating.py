"""What _run_scrape_and_save hands the save, and when it only gives notice.

Only a run that read the site's full list can tell which indexed series are
gone from the site, so only such a run passes that list (catalogue_slugs) to
the save, whose site-changes screen lists the gone series with the new ones:

  * a full or new-only run passes its list -- even when it scraped nothing,
    because a new-only run with no new series still has to say whether the
    index and the site are in sync, and offer what is gone;
  * a run that fetched no list passes none, and afterwards only repeats the
    startup report's notice -- minus what it just scraped.

bs.to tracks no subscription or watchlist state, so it has no account-page
runs, which the sibling scrapers do not judge anything gone from either.

The assertions are on what the function chose, not on what the collaborators
did with it -- that is control flow this function owns, so stubbing the
collaborators does not hollow the test out.

Run with:  python -m unittest discover -s tests
"""

import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main  # noqa: E402

SLUG_PREFIX = "/serie"
HOST = "https://burningseries.ac"


def entry(slug):
    """A catalogue/scrape row, carrying only the fields the gating reads."""
    return {"title": slug, "link": f"{SLUG_PREFIX}/{slug}", "url": f"{HOST}{SLUG_PREFIX}/{slug}"}


class FakeScraper:
    """The whole surface _run_scrape_and_save touches."""

    def __init__(self, series_data, all_discovered_series):
        self.series_data = series_data
        self.all_discovered_series = all_discovered_series
        self.failed_links = []
        self.paused = False
        self.site_url = HOST
        self.run_kwargs = None

    def run(self, **kwargs):
        self.run_kwargs = kwargs

    def clear_checkpoint(self):
        pass


class FakeIndexManager:
    def __init__(self, _path=None):
        self.series_index = {}


class _GatingTest(unittest.TestCase):
    def setUp(self):
        self.scraped = [entry("alpha")]
        self.catalogue = [entry("alpha"), entry("beta")]

        # bs.to's save returns (saved, changes), not a single value.
        self.save = mock.MagicMock(return_value=(True, {}))
        self.notify = mock.MagicMock()
        patches = {
            "IndexManager": FakeIndexManager,
            "_notify_vanished_at_startup": self.notify,
            "confirm_and_save_changes": self.save,
            "print_scraped_series_status": mock.MagicMock(),
            "ACTIVE_SITE_URL": HOST,
        }
        for name, value in patches.items():
            patcher = mock.patch.object(main, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_scrape(self, *, catalogue=True, run_kwargs=None):
        """Drive one run; return what it printed."""
        scraper = FakeScraper(self.scraped, self.catalogue if catalogue else None)
        out = StringIO()
        with mock.patch.object(main, "BsToScraper", lambda: scraper), redirect_stdout(out):
            main._run_scrape_and_save(
                run_kwargs=run_kwargs or {},
                description="test run",
                success_msg="done",
                no_data_msg="nothing",
            )
        self.scraper = scraper
        return out.getvalue()

    @property
    def passed_catalogue(self):
        return self.save.call_args.kwargs["catalogue_slugs"]


class FullCatalogueRunTests(_GatingTest):
    def test_the_save_is_given_the_sites_list_not_the_scraped_subset(self):
        """Anything indexed but absent from the list is what "gone" means."""
        self.run_scrape()
        self.assertEqual(self.passed_catalogue, {"alpha", "beta"})

    def test_the_save_can_check_gone_pages_with_this_runs_scraper(self):
        self.run_scrape()
        self.assertIs(self.save.call_args.kwargs["scraper"], self.scraper)

    def test_no_notice_afterwards(self):
        """The screen already listed what is gone; the notice would repeat it."""
        self.run_scrape()
        self.notify.assert_not_called()


class NewOnlyRunTests(_GatingTest):
    def test_the_save_is_given_the_sites_list(self):
        self.run_scrape(run_kwargs={"new_only": True})
        self.assertEqual(self.passed_catalogue, {"alpha", "beta"})

    def test_nothing_new_still_goes_to_the_save_and_is_no_warning(self):
        """No new series means the index is in sync, not that something failed."""
        self.scraped = []
        out = self.run_scrape(run_kwargs={"new_only": True})
        self.save.assert_called_once()
        self.assertEqual(self.passed_catalogue, {"alpha", "beta"})
        self.assertNotIn("⚠ nothing", out)
        self.assertNotIn("✓ done", out)


class TargetedRunTests(_GatingTest):
    """No list was fetched, so there is no evidence of anything gone."""

    def test_no_list_is_passed(self):
        self.run_scrape(catalogue=False)
        self.assertIsNone(self.passed_catalogue)

    def test_the_user_is_notified_rather_than_prompted(self):
        self.run_scrape(catalogue=False, run_kwargs={"url_list": [f"{HOST}{SLUG_PREFIX}/alpha"]})
        self.notify.assert_called_once()

    def test_what_the_run_just_scraped_counts_as_alive(self):
        """A freshly scraped entry must not be reported vanished by a stale report."""
        self.run_scrape(catalogue=False)
        self.assertEqual(self.notify.call_args.kwargs["seen_slugs"], {"alpha"})

    def test_a_run_that_read_nothing_says_so(self):
        self.scraped = []
        out = self.run_scrape(catalogue=False)
        self.save.assert_not_called()
        self.assertIn("⚠ nothing", out)


class DeclinedSaveTests(_GatingTest):
    def test_no_success_message_and_no_notice(self):
        self.save.return_value = (False, None)
        out = self.run_scrape(catalogue=False)
        self.assertNotIn("✓ done", out)
        self.notify.assert_not_called()


if __name__ == "__main__":
    unittest.main()

"""A change reaches a prompt only when a second read of the site agrees with it.

One scrape is one read, and one read can come back short: a page cut off, a
season list missing an entry, a watched mark that flickered. Before the save
asks about anything, every indexed series the scrape found changed is read a
second time -- every season from its own page, so the two reads take
different paths to the same data -- and only what both reads show reaches the
prompts. A season both reads leave out is also read at its own address, since
a short season list would fool both reads alike. Whatever the second read does
not confirm stays as the index has it and is named on screen; the next scrape
looks again. Without a scraper (a test, a script) the first read decides, as
it always did.
"""

from __future__ import annotations

import asyncio
import json
import unittest
from unittest import mock

import httpx

import src.scraper as sc
from src import index_manager as im
from tests import test_series_page_reuse as reuse
from tests._support import SUPPORTS_SUBSCRIPTIONS, FakeResponse, captured_output, episode, season, series, write_index

PARSE = sc._parse_episodes
SCRAPER_CLS = sc.BsToScraper
BASE = "https://bs.cine.to"
SLUG = "show"


def season_url(label, slug=SLUG, language="de"):
    return f"{BASE}/serie/{slug}/{label}/{language}"


def _season(label, episodes=12, watched=0, **extra):
    return season(str(label), episodes=episodes, watched=watched, url=season_url(label), **extra)


def _show(*seasons, title="Show", slug=SLUG, **extra):
    return series(title, slug=slug, seasons=list(seasons), **extra)


class _Answers:
    """Answer every prompt with *answer*, recording what was asked."""

    def __init__(self, answer="y"):
        self.answer = answer
        self.asked: list[str] = []

    def __call__(self, prompt=""):
        self.asked.append(prompt)
        return self.answer


class _SecondRead:
    """A scraper whose read_again answers from *results* (series url -> result) and *pages* (season url -> count)."""

    def __init__(self, results=None, pages=None, error=None):
        self.results = results or {}
        self.pages = pages or {}
        self.error = error
        self.series_asked: list[str] = []
        self.seasons_asked: list[str] = []

    async def read_again(self, series_entries, season_urls):
        self.series_asked = [entry["url"] for entry in series_entries]
        self.seasons_asked = list(season_urls)
        if self.error:
            raise self.error
        results = {url: self.results[url] for url in self.series_asked if url in self.results}
        return results, {url: self.pages[url] for url in season_urls if url in self.pages}


def _save(index, scraped, reader, answer="y"):
    """Save *scraped* over an index of *index*; return (result, saved entries by title, output, prompts)."""
    path = write_index(index)
    manager = im.IndexManager(path)
    answers = _Answers(answer)
    with mock.patch("builtins.input", answers), captured_output() as out:
        result = im.confirm_and_save_changes(scraped, "test", manager, scraper=reader)
    with open(path, encoding="utf-8") as f:
        saved = {entry["title"]: entry for entry in json.load(f)}
    return result, saved, out.getvalue(), answers.asked


def _numbers(entry, label):
    for s in entry["seasons"]:
        if s["season"] == str(label):
            return [ep["number"] for ep in s["episodes"]]
    return None


def _asked(prompts, words):
    return any(words in prompt for prompt in prompts)


class RemovedEpisodesTests(unittest.TestCase):
    def test_episodes_both_reads_leave_out_are_offered_as_gone_from_the_site(self):
        first, second = _show(_season(1, 10)), _show(_season(1, 10))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, prompts = _save([_show(_season(1, 12))], [first], reader)
        self.assertIn("2 episode(s) are gone from the site", out)
        self.assertIn("confirmed by a second read", out)
        self.assertTrue(_asked(prompts, "DELETE these episodes"))
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 11)))

    def test_an_episode_the_second_read_still_lists_is_kept_and_named(self):
        first, second = _show(_season(1, 10)), _show(_season(1, 11))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, _prompts = _save([_show(_season(1, 12))], [first], reader)
        self.assertIn("1 episode(s) are gone from the site", out)
        self.assertIn("removed episode(s) 11", out)
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 12)))

    def test_nothing_is_offered_for_deletion_when_the_second_read_lists_it_all(self):
        first, second = _show(_season(1, 10)), _show(_season(1, 12))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, prompts = _save([_show(_season(1, 12))], [first], reader)
        self.assertFalse(_asked(prompts, "DELETE"))
        self.assertIn("Confirmed by the second read: 0 of 2 change(s)", out)
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 13)))


class RemovedSeasonsTests(unittest.TestCase):
    def setUp(self):
        self.index = _show(_season(1, 10), _season(9, eps=[episode(8)]))
        self.first = _show(_season(1, 10))

    def _save_with(self, second=None, pages=None):
        reader = _SecondRead({self.first["url"]: second or _show(_season(1, 10))}, pages=pages)
        result = _save([self.index], [self.first], reader)
        return (*result, reader)

    def test_a_season_both_reads_and_its_own_page_leave_out_is_offered_as_gone(self):
        _ok, saved, out, prompts, reader = self._save_with(pages={season_url(9): 0})
        self.assertEqual(reader.seasons_asked, [season_url(9)])
        self.assertIn("1 season(s) are gone from the site", out)
        self.assertIn("each season's own page", out)
        self.assertTrue(_asked(prompts, "DELETE these whole seasons"))
        self.assertEqual([s["season"] for s in saved["Show"]["seasons"]], ["1"])

    def test_a_season_whose_own_page_still_lists_episodes_is_kept(self):
        _ok, saved, out, prompts, _reader = self._save_with(pages={season_url(9): 1})
        self.assertFalse(_asked(prompts, "DELETE"))
        self.assertIn("season 9 gone -- not confirmed, its own page still lists 1 episode(s)", out)
        self.assertEqual(_numbers(saved["Show"], 9), [8])

    def test_a_season_whose_own_page_could_not_be_read_is_kept(self):
        _ok, saved, out, prompts, _reader = self._save_with(pages={})
        self.assertFalse(_asked(prompts, "DELETE"))
        self.assertIn("its own page could not be checked", out)
        self.assertEqual(_numbers(saved["Show"], 9), [8])

    def test_a_season_only_one_read_lists_is_kept(self):
        second = _show(_season(1, 10), _season(9, eps=[episode(8)]))
        _ok, saved, out, prompts, _reader = self._save_with(second=second, pages={season_url(9): 0})
        self.assertFalse(_asked(prompts, "DELETE"))
        self.assertIn("season 9 gone -- not confirmed, the two reads disagree", out)
        self.assertEqual(_numbers(saved["Show"], 9), [8])


class WatchedTests(unittest.TestCase):
    def test_watched_marks_both_reads_show_are_offered(self):
        first, second = _show(_season(1, watched=3)), _show(_season(1, watched=3))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, prompts = _save([_show(_season(1))], [first], reader)
        self.assertTrue(_asked(prompts, "marked as WATCHED"))
        self.assertIn("3 episode(s) would change from UNWATCHED to WATCHED", out)
        self.assertEqual(saved["Show"]["watched_episodes"], 3)

    def test_a_watched_mark_the_second_read_does_not_show_is_held_back(self):
        first, second = _show(_season(1, watched=3)), _show(_season(1, watched=2))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, _prompts = _save([_show(_season(1))], [first], reader)
        self.assertIn("2 episode(s) would change from UNWATCHED to WATCHED", out)
        self.assertIn("now watched 3", out)
        self.assertEqual(saved["Show"]["watched_episodes"], 2)

    def test_an_unwatched_mark_has_to_be_read_twice_too(self):
        first, second = _show(_season(1)), _show(_season(1, watched=3))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, prompts = _save([_show(_season(1, watched=3))], [first], reader)
        self.assertFalse(_asked(prompts, "UNWATCHED"))
        self.assertIn("now unwatched 1, 2, 3", out)
        self.assertEqual(saved["Show"]["watched_episodes"], 3)


class NewEpisodesTests(unittest.TestCase):
    def test_a_new_episode_the_second_read_does_not_list_is_not_added(self):
        first, second = _show(_season(1, 12)), _show(_season(1, 11))
        reader = _SecondRead({first["url"]: second})
        _ok, saved, out, _prompts = _save([_show(_season(1, 10))], [first], reader)
        self.assertIn("new episode(s) 12", out)
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 12)))


@unittest.skipUnless(SUPPORTS_SUBSCRIPTIONS, "this site has no subscribe/watchlist feature")
class SubscriptionTests(unittest.TestCase):
    def test_a_subscription_change_has_to_be_read_twice(self):
        first = _show(_season(1), subscribed=True, watchlist=False)
        second = _show(_season(1), subscribed=False, watchlist=False)
        reader = _SecondRead({first["url"]: second})
        index = _show(_season(1), subscribed=False, watchlist=False)
        _ok, saved, out, prompts = _save([index], [first], reader)
        self.assertFalse(_asked(prompts, "subscription/watchlist"))
        self.assertIn("Sub ✗→✓", out)
        self.assertFalse(saved["Show"]["subscribed"])


class FailedSecondReadTests(unittest.TestCase):
    def test_a_series_the_second_read_could_not_read_keeps_all_its_changes_back(self):
        first = _show(_season(1, 10, watched=4))
        failed = {
            "title": "Show",
            "url": first["url"],
            "seasons": [],
            "_error": True,
            "_error_reason": "503 server error",
        }
        reader = _SecondRead({first["url"]: failed})
        _ok, saved, out, prompts = _save([_show(_season(1, 12))], [first], reader)
        self.assertFalse(_asked(prompts, "DELETE") or _asked(prompts, "WATCHED"))
        self.assertIn("1 series could not be read a second time", out)
        self.assertIn("503 server error", out)
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 13)))
        self.assertEqual(saved["Show"]["watched_episodes"], 0)

    def test_a_second_read_that_cannot_sign_in_confirms_nothing(self):
        first = _show(_season(1, 10, watched=4))
        reader = _SecondRead(error=RuntimeError("Login failed — check credentials"))
        _ok, saved, out, prompts = _save([_show(_season(1, 12))], [first], reader)
        self.assertFalse(_asked(prompts, "DELETE") or _asked(prompts, "WATCHED"))
        self.assertIn("The second read failed", out)
        self.assertIn("Nothing confirmed to save", out)
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 13)))


class ScopeTests(unittest.TestCase):
    def test_only_series_with_changes_are_read_again(self):
        changed, same = _show(_season(1, 10)), _show(_season(1), title="Other", slug="other")
        reader = _SecondRead({changed["url"]: _show(_season(1, 10))})
        _save([_show(_season(1, 12)), _show(_season(1), title="Other", slug="other")], [changed, same], reader)
        self.assertEqual(reader.series_asked, [changed["url"]])
        self.assertEqual(reader.seasons_asked, [])

    def test_nothing_is_read_again_when_nothing_changed(self):
        reader = _SecondRead()
        _ok, _saved, out, _prompts = _save([_show(_season(1))], [_show(_season(1))], reader)
        self.assertEqual(reader.series_asked, [])
        self.assertIn("already up to date", out)

    def test_without_a_scraper_the_first_read_decides_as_before(self):
        _ok, saved, out, prompts = _save([_show(_season(1, 12))], [_show(_season(1, 10))], None)
        self.assertIn("2 episode(s) are in the index but NOT in this scrape", out)
        self.assertNotIn("second read", out)
        self.assertTrue(_asked(prompts, "DELETE these episodes"))
        self.assertEqual(_numbers(saved["Show"], 1), list(range(1, 11)))


class AgreedSeriesTests(unittest.TestCase):
    """_agreed_series on its own: what two reads agree on, and the index's state elsewhere."""

    def test_rows_the_reads_agree_on_come_from_the_first_read(self):
        old = _show(_season(1, 3))
        first = _show(_season(1, eps=[episode(1, watched=True), episode(2), episode(4)]))
        second = _show(_season(1, eps=[episode(1, watched=True), episode(2), episode(4)]))
        agreed, kept = im._agreed_series(old, first, second)
        self.assertEqual(kept, {})
        self.assertEqual(
            [(e["number"], e["watched"]) for e in agreed["seasons"][0]["episodes"]], [(1, True), (2, False), (4, False)]
        )
        self.assertEqual((agreed["total_episodes"], agreed["watched_episodes"]), (3, 1))

    def test_rows_the_reads_disagree_on_are_the_indexs(self):
        old = _show(_season(1, eps=[episode(1), episode(2), episode(3, watched=True)]))
        first = _show(_season(1, eps=[episode(1, watched=True), episode(4)]))
        second = _show(_season(1, eps=[episode(1), episode(2), episode(3, watched=True), episode(5)]))
        agreed, _kept = im._agreed_series(old, first, second)
        rows = [(e["number"], e["watched"]) for e in agreed["seasons"][0]["episodes"]]
        self.assertEqual(rows, [(1, False), (2, False), (3, True)])


def _page(rows=(), *, table=True):
    body = "".join(f"<tr><td>{n}</td><td><strong>Episode {n}</strong></td></tr>" for n in rows)
    markup = f'<table class="episodes">{body}</table>' if table else "<p>nothing here</p>"
    return f"<html><body>{markup}</body></html>"


class _OneAnswer:
    """A client that answers every GET with one response, or raises *error*."""

    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error
        self.requests: list[str] = []

    async def get(self, url, **_kwargs):
        self.requests.append(url)
        if self.error:
            raise self.error
        return self.response


class SeasonPageTests(unittest.TestCase):
    """season_page_episodes: a season's own page answers yes (a count), no (0) or cannot tell (None)."""

    URL = season_url(9)

    def _count(self, response=None, error=None, url=URL):
        scraper = SCRAPER_CLS()
        scraper.site_url = BASE
        client = _OneAnswer(response, error)
        with mock.patch.object(sc, "_BACKOFF_BASE", 0):
            count = asyncio.run(scraper.season_page_episodes(client, url))  # type: ignore[arg-type]
        return count, client.requests

    def test_a_page_listing_episodes_counts_them(self):
        self.assertEqual(self._count(FakeResponse(200, _page([1, 2, 3]), url=self.URL))[0], 3)

    def test_an_empty_table_is_no_episodes(self):
        self.assertEqual(self._count(FakeResponse(200, _page([]), url=self.URL))[0], 0)

    def test_a_page_that_lands_on_another_season_is_no_episodes(self):
        # bs.to sends a season number it does not have to the first season:
        # /serie/x/77/en lands on /serie/x/1, whose episodes are not season 77's.
        self.assertEqual(self._count(FakeResponse(200, _page([1, 2]), url=f"{BASE}/serie/{SLUG}/1"))[0], 0)

    def test_a_page_in_another_language_of_the_same_season_counts(self):
        self.assertEqual(self._count(FakeResponse(200, _page([1, 2]), url=f"{BASE}/serie/{SLUG}/9"))[0], 2)

    def test_a_page_that_lands_on_no_season_cannot_tell(self):
        self.assertIsNone(self._count(FakeResponse(200, _page([1, 2]), url=f"{BASE}/serie/{SLUG}"))[0])

    def test_not_found_is_no_episodes(self):
        self.assertEqual(self._count(FakeResponse(404, "", url=self.URL))[0], 0)

    def test_a_server_error_cannot_tell(self):
        self.assertIsNone(self._count(FakeResponse(500, "", url=self.URL))[0])

    def test_a_page_without_an_episode_table_cannot_tell(self):
        self.assertIsNone(self._count(FakeResponse(200, _page(table=False), url=self.URL))[0])

    def test_a_transport_error_cannot_tell(self):
        self.assertIsNone(self._count(error=httpx.ConnectError("dropped"))[0])

    def test_an_address_naming_no_season_is_not_even_fetched(self):
        count, requests = self._count(FakeResponse(200, _page([1]), url=self.URL), url=f"{BASE}/serie/{SLUG}")
        self.assertIsNone(count)
        self.assertEqual(requests, [])

    def test_the_page_is_read_on_the_active_host(self):
        _count, requests = self._count(
            FakeResponse(200, _page([1]), url=self.URL), url=f"https://burningseries.ac/serie/{SLUG}/9/de"
        )
        self.assertEqual(requests, [self.URL])


class _ReuseClient(reuse._Client):
    closed = False

    async def aclose(self):
        self.closed = True


class ReadAgainTests(unittest.TestCase):
    def _read_again(self, seasons_extra=None, season_urls=()):
        pages = reuse.season_pages()
        pages.update(seasons_extra or {})
        client = _ReuseClient(reuse.series_page(reuse.shown("1")), pages)
        scraper = SCRAPER_CLS()

        async def login():
            return client

        scraper._login_for_pool = login  # type: ignore[method-assign]
        entry = {"title": "Test Series", "url": reuse.SERIES_URL, "link": f"/serie/{reuse.SLUG}"}
        with mock.patch.object(sc, "_ANON_REREAD_DELAY", (0.0, 0.0)), captured_output():
            results, counts = asyncio.run(scraper.read_again([entry], list(season_urls)))
        return client, results, counts

    def test_every_season_comes_from_its_own_page(self):
        client, results, _counts = self._read_again()
        result = results[reuse.SERIES_URL]
        self.assertFalse(result.get("_error"), result)
        self.assertEqual([client.fetched(n) for n in reuse.SEASONS], [1, 1, 1])
        result.pop("scrape_duration_seconds", None)
        self.assertEqual(result, reuse._scrape(reuse._Client(client.series, reuse.season_pages())))

    def test_seasons_named_are_read_at_their_own_address(self):
        empty = reuse.page('<table class="episodes"></table>')
        client, _results, counts = self._read_again({"9": empty}, [reuse.season_url("9")])
        self.assertEqual(counts, {reuse.season_url("9"): 0})
        self.assertTrue(client.closed)


class ShortReadTests(unittest.TestCase):
    """A season page is read whole or not at all: a row the selectors miss fails the page.

    A row left out would otherwise show up as an episode gone from the site.
    """

    @staticmethod
    def _rows(*classes):
        rows = "".join(
            f'<tr class="{c}"><th class="episode-number-cell">{n}</th></tr>' for n, c in enumerate(classes, 1)
        )
        return sc.make_doc(f'<html><body><table class="episode-table"><tbody>{rows}</tbody></table></body></html>')

    def test_a_table_read_row_for_row_is_a_full_read(self):
        episodes = PARSE(self._rows("episode-row", "episode-row", "episode-row"))
        self.assertEqual([ep["number"] for ep in episodes or []], [1, 2, 3])

    def test_a_row_the_selectors_miss_fails_the_page(self):
        self.assertIsNone(PARSE(self._rows("episode-row", "episode-line", "episode-row")))

    def test_rows_no_selector_matches_fail_the_page_instead_of_reading_as_empty(self):
        self.assertIsNone(PARSE(self._rows("episode-line", "episode-line")))

    def test_a_second_classic_table_fails_the_page(self):
        table = '<table class="episodes"><tr><td>1</td><td><strong>One</strong></td></tr></table>'
        self.assertIsNone(PARSE(sc.make_doc(f"<html><body>{table}{table}</body></html>")))


if __name__ == "__main__":
    unittest.main()

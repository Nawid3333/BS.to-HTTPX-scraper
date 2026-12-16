"""The site-changes screen: new, gone and renamed series on one y/n.

The site is the record and the index mirrors it. Every save starts with one
screen listing the series the site added, the ones it no longer lists (only
when the run read the site's full list), and the ones it renamed at the same
link; one y writes all of it in one save, and n -- or end of input, or a run
of unusable answers -- leaves the index exactly as it was, to be shown again
by the next scrape. That n is the answer for a scrape that read the site
while it was having problems.

bs.to's save returns (saved, changes); these tests read only saved.

It replaced a per-row table (delete/keep/swap/link/re-scrape/open/open-all,
each with its own follow-up prompts), a second cleanup pass after the save,
an ignore list, a separate y/n per renamed series and a separate y/n for new
series. Before a series is called gone, its own page is read once: a page
that still opens keeps it, one that could not be read keeps it for now, and a
link that now leads to another series is shown as "moved to" it.
"""

from __future__ import annotations

import json
import unittest
from unittest import mock

from src import index_manager as im
from tests._support import SUPPORTS_SUBSCRIPTIONS, captured_output, episode, season, series, write_index

ALLOW_EVERYTHING = dict.fromkeys(
    (
        "new_series",
        "new_episodes",
        "watched",
        "unwatched",
        "subscribe",
        "unsubscribe",
        "watchlist_add",
        "watchlist_remove",
        "title_ger",
        "title_eng",
        "episode_remove",
        "season_remove",
    ),
    True,
)

TITLES = ("Marian", "Geheimnisvoller Sherwood Forrest", "Die Krönung", "Der König der Wälder")


def _show(title, slug, *, titles=TITLES, **extra):
    """A one-season series whose episodes carry *titles*."""
    eps = [episode(n, title=t) for n, t in enumerate(titles, 1)]
    return series(title, slug=slug, seasons=[season(1, eps=eps)], **extra)


def _read(path):
    with open(path, encoding="utf-8") as f:
        return {e["title"]: e for e in json.load(f)}


def _slugs(*entries):
    return {im._extract_slug(e) for e in entries}


class _Answers:
    """Answer the site-changes screen with *apply* and the final save with *save*."""

    def __init__(self, apply="y", save="y"):
        self.apply = apply
        self.save = save
        self.asked: list[str] = []

    def __call__(self, prompt=""):
        self.asked.append(prompt)
        if "Apply to the index" in prompt:
            return self.apply
        return self.save

    @property
    def screens(self):
        return sum("Apply to the index" in p for p in self.asked)


def _page(url, *, reachable=False, gone=False, final_url=None):
    return {"url": url, "final_url": final_url or url, "reachable": reachable, "gone": gone}


class _Pages:
    """A scraper whose check_series_pages answers from *answers* (url -> page)."""

    def __init__(self, answers=None, error=None):
        self.answers = answers or {}
        self.error = error
        self.asked: list[str] = []

    async def check_series_pages(self, urls):
        self.asked.extend(urls)
        if self.error:
            raise self.error
        return {url: self.answers[url] for url in urls if url in self.answers}


_FROM_SETUP = object()


class _ScreenCase(unittest.TestCase):
    def setUp(self):
        self.kept = series("Kept", slug="kept")
        self.gone = series("Gone", slug="gone", watched=3)
        self.old_name = series("Old Name", slug="renamed", watched=2, added_date="2026-01-01")
        self.path = write_index([self.kept, self.gone, self.old_name])
        self.manager = im.IndexManager(self.path)
        self.newcomer = series("Newcomer", slug="newcomer", watched=2)
        if SUPPORTS_SUBSCRIPTIONS:
            self.newcomer["subscribed"] = True
        self.new_name = series("New Name", slug="renamed", watched=2)
        self.scraped = [series("Kept", slug="kept"), self.new_name, self.newcomer]
        self.catalogue = _slugs(self.kept, self.old_name, self.newcomer)

    def _save(self, answers, scraped=None, catalogue=_FROM_SETUP, scraper=None):
        catalogue = self.catalogue if catalogue is _FROM_SETUP else catalogue
        with (
            mock.patch.object(im, "_prompt_watch_status_changes", return_value=dict(ALLOW_EVERYTHING)),
            mock.patch("builtins.input", answers),
            captured_output() as out,
        ):
            saved, _changes = im.confirm_and_save_changes(
                self.scraped if scraped is None else scraped,
                "test",
                self.manager,
                catalogue_slugs=catalogue,
                scraper=scraper,
            )
        self.out = out.getvalue()
        return saved


class OneAnswerTests(_ScreenCase):
    def test_one_y_adds_removes_and_renames_in_one_screen(self):
        answers = _Answers()
        self.assertTrue(self._save(answers))
        self.assertEqual(answers.screens, 1)
        self.assertEqual(sorted(_read(self.path)), ["Kept", "New Name", "Newcomer"])

    def test_nothing_else_asks_about_them(self):
        """No per-series rename prompt, no new-series gate, no delete confirmation."""
        answers = _Answers()
        self._save(answers)
        self.assertEqual(len(answers.asked), 1, answers.asked)

    def test_a_new_series_is_taken_over_exactly_as_the_site_shows_it(self):
        self._save(_Answers())
        added = _read(self.path)["Newcomer"]
        self.assertEqual(added["watched_episodes"], 2)
        if SUPPORTS_SUBSCRIPTIONS:
            self.assertTrue(added["subscribed"])
        self.assertTrue(added["added_date"])

    def test_a_renamed_series_keeps_its_history(self):
        """bs.to keeps no alt_titles: the title is all a rename changes."""
        self._save(_Answers())
        renamed = _read(self.path)["New Name"]
        self.assertEqual(renamed["watched_episodes"], 2)
        self.assertEqual(renamed["added_date"], "2026-01-01")

    def test_the_screen_lists_all_three_kinds(self):
        self._save(_Answers())
        self.assertIn("1 new, 1 gone, 1 renamed", self.out)
        self.assertIn("+ Newcomer", self.out)
        self.assertIn("− Gone", self.out)
        self.assertIn("~ Old Name → New Name", self.out)

    def test_the_removed_series_are_listed_for_the_users_notes(self):
        self._save(_Answers())
        report = self.manager.index_file.replace("series_index.json", "vanished_series_report.json")
        with open(report, encoding="utf-8") as f:
            entries = json.load(f)["entries"]
        self.assertEqual([e["title"] for e in entries], ["Gone"])
        self.assertIn("3/12 watched", entries[0]["progress"])


class DeclineTests(_ScreenCase):
    def test_n_leaves_the_index_exactly_as_it_was(self):
        with open(self.path, encoding="utf-8") as f:
            before = f.read()
        for answer in ("n", "", "j", "yes"):
            with self.subTest(answer=answer):
                self._save(_Answers(apply=answer))
                with open(self.path, encoding="utf-8") as f:
                    self.assertEqual(f.read(), before)

    def test_n_is_shown_again_by_the_next_scrape(self):
        first, second = _Answers(apply="n"), _Answers(apply="n")
        self._save(first)
        self._save(second)
        self.assertEqual((first.screens, second.screens), (1, 1))

    def test_a_declined_screen_does_not_sneak_in_through_the_save(self):
        """The rest of the save is still asked, but never about these series."""
        answers = _Answers(apply="n")
        kept_newer = series("Kept", slug="kept", watched=4)
        self._save(answers, scraped=[kept_newer, self.new_name, self.newcomer])
        on_disk = _read(self.path)
        self.assertEqual(sorted(on_disk), ["Gone", "Kept", "Old Name"])
        self.assertEqual(on_disk["Kept"]["watched_episodes"], 4)

    def test_end_of_input_changes_nothing(self):
        with open(self.path, encoding="utf-8") as f:
            before = f.read()
        with (
            mock.patch.object(im, "_prompt_watch_status_changes", return_value=dict(ALLOW_EVERYTHING)),
            mock.patch("builtins.input", side_effect=EOFError),
            captured_output(),
        ):
            self.assertFalse(
                im.confirm_and_save_changes(self.scraped, "test", self.manager, catalogue_slugs=self.catalogue)[0]
            )
        with open(self.path, encoding="utf-8") as f:
            self.assertEqual(f.read(), before)


class WithoutTheSitesListTests(_ScreenCase):
    def test_nothing_is_gone_without_the_sites_list(self):
        """A url-list, account or partial run read no list: no evidence."""
        answers = _Answers()
        self._save(answers, catalogue=None)
        self.assertEqual(sorted(_read(self.path)), ["Gone", "Kept", "New Name", "Newcomer"])
        self.assertNotIn("gone", self.out)


class InSyncTests(_ScreenCase):
    def test_in_sync_says_so_and_asks_nothing(self):
        answers = _Answers()
        catalogue = _slugs(self.kept, self.gone, self.old_name)
        scraped = [series("Kept", slug="kept"), series("Gone", slug="gone", watched=3), self.old_name]
        self.assertTrue(self._save(answers, scraped=scraped, catalogue=catalogue))
        self.assertIn("Index and site are in sync", self.out)
        self.assertEqual(answers.asked, [])

    def test_a_run_that_scraped_nothing_still_offers_what_is_gone(self):
        """The new-only run with no new series: it used to end on a warning."""
        answers = _Answers()
        self.assertTrue(self._save(answers, scraped=[], catalogue=_slugs(self.kept, self.old_name)))
        self.assertEqual(answers.screens, 1)
        self.assertEqual(sorted(_read(self.path)), ["Kept", "Old Name"])


class RefusedWriteTests(_ScreenCase):
    def test_a_file_changed_on_disk_and_kept_is_not_reported_as_saved(self):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(" ")
        with open(self.path, encoding="utf-8") as f:
            before = f.read()
        # Apply: y; replace the changed file anyway: n.
        answers = iter(["y", "n"])
        with (
            mock.patch("builtins.input", lambda _prompt="": next(answers)),
            captured_output(),
        ):
            self.assertFalse(
                im.confirm_and_save_changes(self.scraped, "test", self.manager, catalogue_slugs=self.catalogue)[0]
            )
        with open(self.path, encoding="utf-8") as f:
            self.assertEqual(f.read(), before)
        self.assertIn("Gone", self.manager.series_index)


class GonePageTests(_ScreenCase):
    """A series missing from the list is read once at its own page first."""

    def test_a_page_that_still_opens_keeps_the_series(self):
        pages = _Pages({self.gone["url"]: _page(self.gone["url"], reachable=True)})
        answers = _Answers()
        self._save(answers, scraper=pages)
        self.assertIn("Gone", _read(self.path))
        self.assertIn("page still opens", self.out)
        self.assertEqual(pages.asked, [self.gone["url"]])

    def test_a_page_that_could_not_be_read_keeps_it_for_now(self):
        pages = _Pages({self.gone["url"]: _page(self.gone["url"])})
        self._save(_Answers(), scraper=pages)
        self.assertIn("Gone", _read(self.path))
        self.assertIn("could not be checked", self.out)

    def test_a_check_that_fails_outright_keeps_everything_and_the_save_goes_on(self):
        pages = _Pages(error=RuntimeError("Login failed"))
        self.assertTrue(self._save(_Answers(), scraper=pages))
        self.assertIn("Gone", _read(self.path))
        self.assertIn("Newcomer", _read(self.path))

    def test_the_sites_not_found_answer_is_gone(self):
        pages = _Pages({self.gone["url"]: _page(self.gone["url"], gone=True)})
        self._save(_Answers(), scraper=pages)
        self.assertNotIn("Gone", _read(self.path))

    def test_a_link_that_now_leads_to_a_new_series_is_shown_as_moved_to_it(self):
        url = self.gone["url"]
        pages = _Pages({url: _page(url, reachable=True, final_url=self.newcomer["url"])})
        self._save(_Answers(apply="n"), scraper=pages)
        self.assertIn("moved to: Newcomer", self.out)

    def test_a_link_that_leads_to_no_series_page_is_gone(self):
        url = self.gone["url"]
        home = url[: url.index("/", len("https://"))] + "/"
        pages = _Pages({url: _page(url, reachable=True, final_url=home)})
        self._save(_Answers(), scraper=pages)
        self.assertNotIn("Gone", _read(self.path))


class SuccessorHintTests(unittest.TestCase):
    """The "probably now" hint: only a hint, nothing is carried over."""

    OLD = _show("Robin Hood no Daibouken", "Robin-Hood-no-Daibouken")
    NEW = _show(
        "Robin Hood no Daibouken | The Great Adventures of Robin Hood",
        "Robin-Hood-no-Daibouken-The-Great-Adventures-of-Robin-Hood",
    )

    @staticmethod
    def _hint(gone, *added, moved=None):
        return im._probable_successors(
            {gone["title"]: gone}, {entry["title"]: entry for entry in added}, moved or {}
        ).get(gone["title"])

    def test_a_pipe_separated_rename_is_named(self):
        self.assertEqual(self._hint(self.OLD, self.NEW), self.NEW["title"])

    def test_matching_episode_titles_name_a_rename_the_title_misses(self):
        old = _show("Haus des Geldes", "haus-des-geldes")
        new = _show("Money Heist", "money-heist")
        self.assertLess(im._score_match(old["title"], old["url"], new["title"], new["url"]), 0.75)
        self.assertEqual(self._hint(old, new), "Money Heist")

    def test_generic_episode_titles_are_no_evidence(self):
        generic = ("Folge 1", "Folge 2", "Episode 3", "4")
        old = _show("Haus des Geldes", "haus-des-geldes", titles=generic)
        self.assertIsNone(self._hint(old, _show("Money Heist", "money-heist", titles=generic)))

    def test_too_few_titles_are_no_evidence(self):
        old = _show("Haus des Geldes", "haus-des-geldes", titles=TITLES[:2])
        self.assertIsNone(self._hint(old, _show("Money Heist", "money-heist", titles=TITLES[:2])))

    def test_episode_evidence_outranks_a_similar_name(self):
        old = _show("Money Heist", "money-heist")
        lookalike = _show("Money Heist: Korea", "money-heist-korea", titles=("A", "B", "C", "D"))
        same_show = _show("Haus des Geldes", "haus-des-geldes")
        self.assertEqual(self._hint(old, lookalike, same_show), "Haus des Geldes")

    def test_a_redirect_names_its_target_whatever_the_titles_say(self):
        old = _show("Something Else", "something-else", titles=("A", "B", "C", "D"))
        self.assertEqual(self._hint(old, self.NEW, moved={old["title"]: self.NEW["url"]}), self.NEW["title"])

    def test_each_new_series_is_named_once(self):
        first = _show("Robin Hood no Daibouken", "robin-hood-one")
        second = _show("Robin Hood no Daibouken (TV)", "robin-hood-two")
        hints = im._probable_successors({"First": first, "Second": second}, {self.NEW["title"]: self.NEW}, {})
        self.assertEqual(list(hints.values()), [self.NEW["title"]])

    def test_the_hint_appears_on_the_screen_with_both_progress_lines(self):
        path = write_index([self.OLD])
        manager = im.IndexManager(path)
        with mock.patch("builtins.input", return_value="n"), captured_output() as out:
            im.confirm_and_save_changes([self.NEW], "test", manager, catalogue_slugs=_slugs(self.NEW))
        self.assertIn(f"probably now: {self.NEW['title']}", out.getvalue())


class NotAScrapeResultTests(unittest.TestCase):
    """A failed placeholder or a catalogue stub is never offered as new."""

    def test_neither_reaches_the_screen(self):
        path = write_index([series("Kept", slug="kept")])
        manager = im.IndexManager(path)
        new = series("New", slug="new")
        placeholder = dict(new, seasons=[], _error=True, _error_reason="timeout")
        stub = {key: series("Stub", slug="stub")[key] for key in ("title", "link", "url")}
        with mock.patch("builtins.input", side_effect=AssertionError("nothing to ask")), captured_output():
            im.confirm_and_save_changes([placeholder, stub], "test", manager)
        self.assertEqual(sorted(_read(path)), ["Kept"])


if __name__ == "__main__":
    unittest.main()

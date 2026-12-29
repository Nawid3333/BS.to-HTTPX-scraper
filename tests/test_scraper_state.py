"""The on-disk state a run carries between invocations.

The checkpoint, failed list, ignore list and pause file are what make a scrape
resumable and interruptible. They were almost entirely untested, and every one
of them is read at the start of a run to decide what work to skip -- so a
misread here silently changes what gets scraped, without an error anywhere.

Every test points the scraper's state files at a tmp_path, so nothing here can
touch the real data/ directory.

Style note for future edits
---------------------------
The scraper reads its file paths from instance attributes set in __init__, so
redirecting them is a matter of assigning four attributes -- that is what
``scraper`` does below. Prefer that over monkeypatching module constants: it
survives a refactor that moves where the defaults come from.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
from unittest import mock

import pytest

import src.scraper as sc
from src.scraper import _retry_after_seconds
from tests._support import FakeResponse

from src.scraper import BsToScraper as Scraper  # isort: skip


@pytest.fixture
def scraper(tmp_path):
    """A scraper whose every state file lives in tmp_path."""
    instance = Scraper()
    instance.checkpoint_file = str(tmp_path / ".scrape_checkpoint.json")
    instance.failed_file = str(tmp_path / ".failed_series.json")
    instance.ignore_file = str(tmp_path / ".ignored_series.json")
    instance.pause_file = str(tmp_path / ".pause_scraping")
    return instance


# ── checkpoint ──────────────────────────────────────────────────────────────


class TestCheckpoint:
    def test_no_checkpoint_reads_as_nothing_completed(self, scraper):
        assert scraper.load_checkpoint() is False
        assert scraper.completed_links == set()

    def test_a_saved_checkpoint_round_trips(self, scraper):
        scraper.completed_links = {"/serie/a", "/serie/b"}
        scraper._checkpoint_mode = "all"
        scraper.series_data = [{"link": link, "seasons": []} for link in scraper.completed_links]
        scraper.save_checkpoint()

        fresh = Scraper()
        fresh.checkpoint_file = scraper.checkpoint_file
        assert fresh.load_checkpoint() is True
        assert fresh.completed_links == {"/serie/a", "/serie/b"}
        assert fresh._checkpoint_mode == "all"

    def test_an_empty_checkpoint_is_not_treated_as_a_resume(self, scraper):
        """Older versions wrote one when a run failed before its first series."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": [], "mode": "new_only", "series_data": []}, fh)
        assert scraper.load_checkpoint() is False, "nothing completed means there is nothing to resume"

    @pytest.mark.parametrize("saved", [["/series/s0"], {"completed_links": ["/series/s0"], "mode": "all_series"}])
    def test_a_checkpoint_that_only_lists_links_resumes_nothing(self, scraper, tmp_path, saved):
        """Older versions wrote these; a resume skipped every series and its result reached no index."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(saved, fh)
        assert Scraper.get_checkpoint_mode(str(tmp_path)) is None
        assert scraper.load_checkpoint() is False
        assert scraper.completed_links == set()

    def test_a_corrupt_checkpoint_does_not_abort_the_run(self, scraper):
        """Resuming is an optimisation; a bad file must cost the resume, not the run."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            fh.write("{not json")
        assert scraper.load_checkpoint() is False

    def test_clearing_removes_the_file_and_is_safe_to_repeat(self, scraper):
        scraper.completed_links = {"/serie/a"}
        scraper.series_data = [{"link": link, "seasons": []} for link in scraper.completed_links]
        scraper.save_checkpoint()
        scraper.clear_checkpoint()
        assert not os.path.exists(scraper.checkpoint_file)
        scraper.clear_checkpoint()  # must not raise on an already-absent file

    def test_a_checkpoint_that_cannot_be_removed_still_counts_as_there(self, scraper):
        """A pause then said there was nothing to resume, and the menu offered it."""
        scraper.completed_links = {"/serie/a"}
        scraper.series_data = [{"link": "/serie/a", "seasons": []}]
        scraper.save_checkpoint()
        with mock.patch.object(sc.os, "remove", side_effect=PermissionError("locked")):
            scraper.clear_checkpoint()
        assert scraper.earlier_checkpoint and not scraper.resumable
        scraper.clear_checkpoint()
        assert not scraper.earlier_checkpoint

    @pytest.mark.parametrize("has_results", [True, False])
    def test_a_checkpoint_that_cannot_be_removed_keeps_its_journal(self, scraper, has_results):
        """Alone the periodic checkpoint names links without a single result."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/serie/a"], "mode": "all_series"}, fh)
        if has_results:
            sc._append_journal(scraper.checkpoint_journal, [{"link": "/serie/a", "seasons": []}])
        remove = os.remove

        def locked(path):
            if path == scraper.checkpoint_file:
                raise PermissionError("locked")
            remove(path)

        with mock.patch.object(sc.os, "remove", locked):
            scraper.clear_checkpoint()
        assert scraper.earlier_checkpoint is has_results
        assert scraper.load_checkpoint() is has_results

    def test_the_mode_can_be_read_without_building_a_scraper(self, scraper, tmp_path):
        """main.py asks this before deciding whether to offer a resume."""
        assert Scraper.get_checkpoint_mode(str(tmp_path)) is None
        scraper._checkpoint_mode = "new_only"
        scraper.completed_links = {"/serie/a"}
        scraper.series_data = [{"link": link, "seasons": []} for link in scraper.completed_links]
        scraper.save_checkpoint()
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == "new_only"

    def test_a_corrupt_file_is_reported_as_unreadable(self, tmp_path):
        """As None it was never mentioned, and the next run replaced it."""
        (tmp_path / ".scrape_checkpoint.json").write_text("{not json", encoding="utf-8")
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == sc.UNREADABLE_CHECKPOINT

    def test_a_checkpoint_that_names_no_run_type_is_still_offered(self, scraper, tmp_path):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0"], "series_data": [{"link": "/series/s0", "seasons": []}]}, fh)
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == sc.UNKNOWN_CHECKPOINT_MODE

    def test_a_checkpoint_that_names_no_run_type_takes_the_resuming_run_s(self, scraper, tmp_path):
        """Option 3 resumed one, and it was saved again as a batch run."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0"], "series_data": [{"link": "/series/s0", "seasons": []}]}, fh)

        async def pool(**_kwargs):
            raise sc.ScrapingPausedError("paused")

        scraper._async_run = pool
        scraper.run(resume_only=True, checkpoint_mode="unwatched")
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == "unwatched"

    def test_a_journal_that_cannot_be_read_does_not_make_its_series_undone(self, scraper, tmp_path):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0"], "mode": "all_series"}, fh)
        os.mkdir(scraper.checkpoint_journal)  # opening a folder fails with an OSError on every system
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == sc.UNREADABLE_CHECKPOINT

    def test_a_complete_checkpoint_does_not_need_its_journal(self, scraper, tmp_path):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            saved = {
                "completed_links": ["/series/s0"],
                "mode": "all_series",
                "series_data": [{"link": "/series/s0", "seasons": []}],
            }
            json.dump(saved, fh)
        os.mkdir(scraper.checkpoint_journal)
        assert Scraper.get_checkpoint_mode(str(tmp_path)) == "all_series"
        assert scraper.load_checkpoint() is True

    def test_a_loaded_checkpoint_is_not_one_this_run_saved(self, scraper):
        """Counted as saved, it kept the run's periodic saves from writing."""
        scraper.completed_links = {"/series/s0"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}]
        scraper.save_checkpoint()
        assert scraper.resumable
        assert scraper.load_checkpoint() is True
        assert scraper.earlier_checkpoint and not scraper.resumable

    def test_a_failed_save_leaves_its_traceback_in_the_log_file(self, scraper, caplog):
        scraper.completed_links = {"/series/s0"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}]
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")):
            scraper._write_periodic_checkpoint(scraper.series_data)
            scraper.save_checkpoint()
        with mock.patch.object(sc, "_append_journal", side_effect=OSError("disk full")):
            scraper._write_periodic_checkpoint([*scraper.series_data, {"link": "/x", "seasons": []}])
        traces = [record for record in caplog.records if record.exc_info]
        assert len(traces) == 3
        assert not [record for record in traces if sc.term.for_console(record)]

    def test_a_resume_that_cannot_read_its_checkpoint_leaves_it_alone(self, scraper):
        """It said "not found", started fresh and replaced the saved run."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            fh.write("{not json")
        scraper._async_run = mock.Mock(side_effect=AssertionError("must not scrape"))
        with pytest.raises(sc.CheckpointUnreadableError):
            scraper.run(resume_only=True)
        with open(scraper.checkpoint_file, encoding="utf-8") as fh:
            assert fh.read() == "{not json"


# ── failed and ignored lists ────────────────────────────────────────────────


class TestFailedSeries:
    def test_an_absent_file_reads_as_no_failures(self, scraper):
        assert scraper.load_failed_series() == []

    def test_failures_round_trip(self, scraper):
        scraper.failed_links = [{"url": "https://x/serie/a", "title": "A", "reason": "timeout"}]
        scraper.save_failed_series()
        assert [entry["title"] for entry in scraper.load_failed_series()] == ["A"]

    def test_a_list_that_cannot_be_saved_says_what_that_costs(self, scraper, caplog):
        scraper.failed_links = [{"url": "https://x.test/a", "reason": "HTTP 503"}]
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")):
            scraper.save_failed_series()
        line, trace = caplog.records
        assert "a retry will miss failures of this run: disk full" in line.getMessage()
        assert sc.term.for_console(line)
        assert trace.exc_info and not sc.term.for_console(trace)

    def test_a_corrupt_file_reads_as_empty_rather_than_raising(self, scraper):
        with open(scraper.failed_file, "w", encoding="utf-8") as fh:
            fh.write("[[[")
        assert scraper.load_failed_series() == []

    def test_a_file_holding_the_wrong_shape_is_ignored(self, scraper):
        with open(scraper.failed_file, "w", encoding="utf-8") as fh:
            json.dump({"not": "a list"}, fh)
        assert scraper.load_failed_series() == []

    def test_writing_an_empty_list_removes_the_file(self, scraper):
        """A stale file would read as failures that no longer exist.

        Targets _write_failed_entries rather than save_failed_series because
        that is the primitive all three scrapers share; their save_* wrappers
        deliberately differ (S.to is merge-only and takes no replace flag).
        """
        scraper.failed_links = [{"url": "https://x/serie/a", "title": "A", "reason": "timeout"}]
        scraper.save_failed_series()
        assert os.path.exists(scraper.failed_file)
        with scraper._lock:
            scraper._write_failed_entries([])
        assert not os.path.exists(scraper.failed_file)


class TestIgnoredSeries:
    def test_an_absent_file_reads_as_nothing_ignored(self, scraper):
        assert scraper.load_ignored_series() == []
        assert scraper.get_ignored_slugs() == set()

    def test_slugs_are_extracted_from_ignored_urls(self, scraper):
        with open(scraper.ignore_file, "w", encoding="utf-8") as fh:
            json.dump([{"url": "https://x/serie/naruto"}, {"url": "https://x/serie/bleach"}], fh)
        assert scraper.get_ignored_slugs() == {"naruto", "bleach"}

    def test_an_unparseable_url_does_not_become_a_slug(self, scraper):
        """'unknown' must never end up in the set and silently ignore a real series."""
        with open(scraper.ignore_file, "w", encoding="utf-8") as fh:
            json.dump([{"url": "not-a-url"}, {"url": "https://x/serie/naruto"}], fh)
        assert scraper.get_ignored_slugs() == {"naruto"}

    def test_a_corrupt_ignore_file_ignores_nothing(self, scraper):
        with open(scraper.ignore_file, "w", encoding="utf-8") as fh:
            fh.write("nope")
        assert scraper.load_ignored_series() == []


# ── pause file ──────────────────────────────────────────────────────────────


class TestPauseFile:
    def test_creating_then_clearing(self, scraper):
        scraper._create_pause_file()
        assert os.path.exists(scraper.pause_file)
        scraper._clear_pause_file()
        assert not os.path.exists(scraper.pause_file)

    def test_clearing_an_absent_pause_file_is_harmless(self, scraper):
        scraper._clear_pause_file()

    def test_the_pause_check_is_cached_but_notices_the_file(self, scraper):
        """_check_pause caches for a moment so it can be called in a hot loop."""
        scraper._last_pause_check = 0.0
        assert scraper._check_pause() is False
        scraper._create_pause_file()
        scraper._last_pause_check = 0.0
        assert scraper._check_pause() is True


# ── resume filtering ────────────────────────────────────────────────────────


class TestFilterCompleted:
    def test_nothing_completed_returns_the_list_unchanged(self, scraper):
        series_list = [{"link": "/serie/a"}, {"link": "/serie/b"}]
        assert scraper._filter_completed(series_list) == series_list

    def test_completed_entries_are_dropped(self, scraper):
        scraper.completed_links = {"/serie/a"}
        remaining = scraper._filter_completed([{"link": "/serie/a"}, {"link": "/serie/b"}])
        assert [entry["link"] for entry in remaining] == ["/serie/b"]

    def test_everything_completed_returns_none_to_stop_the_run(self, scraper):
        """None is the signal that there is no work left, not an error."""
        scraper.completed_links = {"/serie/a"}
        assert scraper._filter_completed([{"link": "/serie/a"}]) is None


# ── Retry-After parsing ─────────────────────────────────────────────────────


class TestRetryAfter:
    def test_a_numeric_header_is_used(self):
        assert _retry_after_seconds(FakeResponse(429, headers={"Retry-After": "30"})) == 30.0

    def test_a_missing_header_yields_none(self):
        assert _retry_after_seconds(FakeResponse(429)) is None

    def test_an_http_date_yields_none_so_the_backoff_takes_over(self):
        """Not supported; None means "use our own doubling", which is safe."""
        response = FakeResponse(429, headers={"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"})
        assert _retry_after_seconds(response) is None

    def test_a_nonsense_header_yields_none(self):
        assert _retry_after_seconds(FakeResponse(429, headers={"Retry-After": "soon"})) is None


# ── the periodic checkpoint and its journal ─────────────────────────────────
# Links here are opaque strings: the checkpoint never parses them, so one
# neutral shape serves all three sites.


def _items(count, prefix="s"):
    return [
        {"title": f"{prefix.upper()}{n}", "link": f"/series/{prefix}{n}", "url": f"https://x.test/series/{prefix}{n}"}
        for n in range(count)
    ]


def _fake_pool(scraper, fail=()):
    """Workers that "scrape" instantly; links in `fail` come back as errors."""

    async def scrape(_client, info):
        if info["link"] in fail:
            return scraper._error_result(info, "boom")
        return {
            "title": info["title"],
            "link": info["link"],
            "url": info["url"],
            "total_episodes": 3,
            "watched_episodes": 1,
            "seasons": [{"season": "1", "episodes": []}],
        }

    scraper._scrape_one_series = scrape
    scraper._acquire_client = lambda: asyncio.sleep(0, result=object())
    scraper._release_client = lambda: asyncio.sleep(0)


def _after_a_crash(scraper):
    """A new process reading what the old one left on disk."""
    fresh = Scraper()
    fresh.checkpoint_file = scraper.checkpoint_file
    fresh.load_checkpoint()
    return fresh


class TestPeriodicCheckpointKeepsItsResults:
    """The periodic checkpoint used to record links and none of their results.

    Only the final, pause and error paths wrote the data. A run that ended any
    other way -- the console window closed, a crash -- left a checkpoint that
    named hundreds of series as done, a resume skipped them all, and their
    results never reached the index.
    """

    @pytest.fixture(autouse=True)
    def _small_interval(self, monkeypatch):
        monkeypatch.setattr(sc, "CHECKPOINT_EVERY", 10)

    def test_a_crash_after_a_periodic_save_loses_no_scraped_series(self, scraper):
        _fake_pool(scraper)
        asyncio.run(scraper._scrape_list(_items(25), num_workers=3))
        # The process dies here: run()'s final save never happens.
        resumed = _after_a_crash(scraper)
        # The second save was asked for after 20 and also takes what finished meanwhile.
        assert len(resumed.completed_links) >= 20
        assert {entry["link"] for entry in resumed.series_data} == resumed.completed_links
        remaining = resumed._filter_completed(_items(25)) or []
        assert len(remaining) == 25 - len(resumed.completed_links)

    def test_a_run_whose_series_all_failed_so_far_writes_no_empty_checkpoint(self, scraper):
        _fake_pool(scraper, fail={entry["link"] for entry in _items(10)})
        asyncio.run(scraper._scrape_list(_items(10), num_workers=1))
        assert not os.path.exists(scraper.checkpoint_file)

    def test_a_series_that_failed_is_tried_again_after_a_crash(self, scraper):
        """Its failure lived only in memory, so skipping it would leave no trace."""
        _fake_pool(scraper, fail={"/series/s3"})
        asyncio.run(scraper._scrape_list(_items(20), num_workers=1))
        resumed = _after_a_crash(scraper)
        assert "/series/s3" not in resumed.completed_links
        assert "/series/s4" in resumed.completed_links

    def test_a_resumed_run_keeps_the_results_its_paused_predecessor_saved(self, scraper):
        """A resumed run's periodic save used to drop the paused run's data from the file."""
        scraper.completed_links = {"/series/p0", "/series/p1"}
        scraper.series_data = [entry | {"seasons": [], "total_episodes": 3} for entry in _items(2, prefix="p")]
        scraper._checkpoint_mode = "all_series"
        scraper.save_checkpoint()

        resumed = _after_a_crash(scraper)
        _fake_pool(resumed)
        asyncio.run(resumed._scrape_list(_items(10), num_workers=2))

        again = _after_a_crash(resumed)
        links = {entry["link"] for entry in again.series_data}
        assert {"/series/p0", "/series/p1"} <= links
        assert len(links) == 12

    def test_a_line_torn_by_a_crash_is_skipped_and_does_not_eat_the_next_batch(self, tmp_path):
        journal = str(tmp_path / "journal.jsonl")
        with open(journal, "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"link": "/a", "seasons": []}) + "\n" + '{"link": "/b", "tit')
        sc._append_journal(journal, [{"link": "/c", "seasons": []}])
        assert [entry["link"] for entry in sc._read_journal(journal)] == ["/a", "/c"]

    def test_results_on_disk_but_never_recorded_as_done_are_not_loaded(self, scraper):
        """The run died between journaling a batch and recording its links."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/y"], "mode": "all_series"}, fh)
        sc._append_journal(
            scraper.checkpoint_journal, [{"link": "/series/y", "seasons": []}, {"link": "/series/x", "seasons": []}]
        )
        assert _after_a_crash(scraper).series_data == [{"link": "/series/y", "seasons": []}]

    def test_a_journal_the_last_save_left_behind_does_not_replace_newer_results(self, scraper):
        """The run died, or could not delete it, right after its full save."""
        newer = {"link": "/series/s0", "seasons": [], "total_episodes": 12}
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0", "/series/s1"], "series_data": [newer]}, fh)
        older = {"link": "/series/s0", "seasons": [], "total_episodes": 0}
        sc._append_journal(scraper.checkpoint_journal, [older, {"link": "/series/s1", "seasons": []}])
        assert _after_a_crash(scraper).series_data == [newer, {"link": "/series/s1", "seasons": []}]

    def test_discarding_a_checkpoint_removes_its_journal(self, scraper, tmp_path):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/x"], "mode": "all_series"}, fh)
        sc._append_journal(scraper.checkpoint_journal, [{"link": "/series/x", "seasons": []}])
        Scraper.discard_checkpoint(str(tmp_path))
        assert not os.path.exists(scraper.checkpoint_file)
        assert not os.path.exists(scraper.checkpoint_journal)

    def test_clearing_a_checkpoint_removes_its_journal(self, scraper):
        sc._append_journal(scraper.checkpoint_journal, [{"link": "/series/x", "seasons": []}])
        scraper.clear_checkpoint()
        assert not os.path.exists(scraper.checkpoint_journal)


class TestAResumeRetriesWhatFailed:
    """A failed series used to be saved as completed.

    Every series an outage cost counted as done, so the resume skipped them
    all and only the retry option ever read them again.
    """

    @staticmethod
    def _run(scraper, count, **kwargs):
        async def pool(**_kwargs):
            await scraper._scrape_list(_items(count), num_workers=1)
            if not kwargs.get("resume_only"):
                raise sc.SiteRequestError("down")

        scraper._async_run = pool
        scraper.run(**kwargs)

    def test_a_run_in_which_every_series_failed_leaves_nothing_to_resume(self, scraper):
        _fake_pool(scraper, fail={"/series/s0", "/series/s1"})
        with pytest.raises(sc.SiteRequestError):
            self._run(scraper, 2)
        assert not os.path.exists(scraper.checkpoint_file)
        assert not scraper.resumable
        assert len(scraper.load_failed_series()) == 2

    def test_a_resume_scrapes_the_failed_series_again(self, scraper):
        _fake_pool(scraper, fail={"/series/s1"})
        with pytest.raises(sc.SiteRequestError):
            self._run(scraper, 3)
        assert scraper.resumable

        resumed = Scraper()
        for name in ("checkpoint_file", "failed_file", "ignore_file", "pause_file"):
            setattr(resumed, name, getattr(scraper, name))
        _fake_pool(resumed)
        self._run(resumed, 3, resume_only=True)
        assert sorted(entry["link"] for entry in resumed.series_data) == ["/series/s0", "/series/s1", "/series/s2"]
        assert not [entry for entry in resumed.series_data if entry.get("_error")]
        assert resumed.load_failed_series() == [], "it succeeded, so it leaves the failed list"

    def test_error_entries_stay_out_of_the_saved_results(self, scraper):
        scraper.completed_links = {"/series/s0", "/series/s1"}
        scraper._errored_links = {"/series/s1"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}, {"link": "/series/s1", "_error": True}]
        scraper.save_checkpoint()
        with open(scraper.checkpoint_file, encoding="utf-8") as fh:
            saved = json.load(fh)
        assert saved["completed_links"] == ["/series/s0"]
        assert saved["series_data"] == [{"link": "/series/s0", "seasons": []}]

    def test_a_checkpoint_of_an_older_version_gives_its_failed_series_back(self, scraper):
        saved = {
            "completed_links": ["/series/s0", "/series/s1"],
            "mode": "all_series",
            "series_data": [{"link": "/series/s0", "seasons": []}, {"link": "/series/s1", "_error": True}],
        }
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(saved, fh)
        assert scraper.load_checkpoint() is True
        assert scraper.completed_links == {"/series/s0"}
        assert scraper.series_data == [{"link": "/series/s0", "seasons": []}]

    def test_a_failure_an_older_version_saved_without_an_entry_is_given_back_too(self, scraper):
        saved = {
            "completed_links": ["/series/s0", "/series/s1"],
            "mode": "all_series",
            "series_data": [{"link": "/series/s0", "seasons": []}],
        }
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(saved, fh)
        assert scraper.load_checkpoint() is True
        assert scraper.completed_links == {"/series/s0"}

    def test_a_catalogue_listing_an_older_version_saved_is_no_result(self, scraper):
        """Up to 2.2.4 a flagged rename was added as title, link and url, even after it failed."""
        listing = {"title": "S1", "link": "/series/s1", "url": "https://x.test/series/s1"}
        done = {"title": "S0", "link": "/series/s0", "seasons": []}
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "completed_links": ["/series/s0", "/series/s1"],
                    "mode": "new_only",
                    "series_data": [done, {"link": "/series/s1", "_error": True}, listing],
                },
                fh,
            )
        assert scraper.load_checkpoint() is True
        assert scraper.completed_links == {"/series/s0"}
        assert scraper.series_data == [done]

    @pytest.mark.parametrize(
        "results",
        [[], [{"link": "/series/s1", "_error": True}], [{"title": "S1", "link": "/series/s1", "url": "u"}]],
    )
    def test_the_menu_offers_only_what_the_loader_accepts(self, scraper, tmp_path, results):
        """An all-failed checkpoint of an older version was offered, then "not found"."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s1"], "mode": "all_series", "series_data": results}, fh)
        assert Scraper.get_checkpoint_mode(str(tmp_path)) is None
        assert scraper.load_checkpoint() is False

    def test_a_fresh_run_does_not_mix_with_a_checkpoint_that_was_not_offered(self, scraper):
        """With the disk full, the stale file stayed beside the new run's journal."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0"], "mode": "all_series", "series_data": []}, fh)
        _fake_pool(scraper)
        with (
            mock.patch.object(sc, "CHECKPOINT_EVERY", 1),
            mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")),
            pytest.raises(sc.SiteRequestError),
        ):
            self._run(scraper, 2)
        assert _after_a_crash(scraper).completed_links == set()

    def test_a_failure_a_resumed_run_of_an_older_version_carried_on_is_given_back(self, scraper):
        """Its periodic save knew only its own failures, not those it was resumed with."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump({"completed_links": ["/series/s0", "/series/s1"], "mode": "all_series"}, fh)
        sc._append_journal(scraper.checkpoint_journal, [{"link": "/series/s0", "seasons": []}])
        assert scraper.load_checkpoint() is True
        assert scraper.completed_links == {"/series/s0"}

    def test_links_whose_results_never_reached_the_journal_are_scraped_again(self, scraper):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            saved = {"completed_links": ["/series/s0", "/series/s1"], "mode": "all_series"}
            json.dump(saved, fh)
        sc._append_journal(scraper.checkpoint_journal, [{"link": "/series/s1", "seasons": []}])
        assert _after_a_crash(scraper).completed_links == {"/series/s1"}

    @pytest.mark.parametrize("broken", ["_append_journal", "atomic_write_json"])
    def test_the_save_after_a_failed_one_catches_up(self, scraper, broken):
        """Whichever of the two files could not be written, nothing is missing or doubled."""
        results = [{"link": "/series/s0", "seasons": []}]
        scraper.completed_links = {"/series/s0"}
        scraper._write_periodic_checkpoint(results)
        results.append({"link": "/series/s1", "seasons": []})
        scraper.completed_links.add("/series/s1")
        with mock.patch.object(sc, broken, side_effect=OSError("disk full")):
            scraper._write_periodic_checkpoint(results)
        assert _after_a_crash(scraper).completed_links == {"/series/s0"}
        scraper._write_periodic_checkpoint(results)
        after = _after_a_crash(scraper)
        assert after.completed_links == scraper.completed_links
        assert after.series_data == results
        assert len(sc._read_journal(scraper.checkpoint_journal)) == 2

    def test_a_series_that_finishes_during_a_save_is_left_to_the_next(self, scraper):
        """The workers go on while the thread writes."""
        results = [{"link": "/series/s0", "seasons": []}]
        scraper.completed_links = {"/series/s0"}
        append = sc._append_journal

        def meanwhile(path, entries):
            results.append({"link": "/series/s1", "seasons": []})
            scraper.completed_links.add("/series/s1")
            append(path, entries)

        with mock.patch.object(sc, "_append_journal", meanwhile):
            scraper._write_periodic_checkpoint(results)
        assert _after_a_crash(scraper).completed_links == {"/series/s0"}
        with open(scraper.checkpoint_file, encoding="utf-8") as fh:
            assert json.load(fh)["completed_links"] == ["/series/s0"]
        scraper._write_periodic_checkpoint(results)
        assert _after_a_crash(scraper).series_data == results

    def test_a_failed_append_does_not_cost_the_checkpoint_the_run_came_from(self, scraper):
        """The next periodic save replaced that file, and its results were nowhere."""
        scraper.completed_links = {"/series/s0"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}]
        scraper.save_checkpoint()
        resumed = _after_a_crash(scraper)
        with mock.patch.object(sc, "_append_journal", side_effect=OSError("disk full")):
            resumed._write_periodic_checkpoint(resumed.series_data)
        assert _after_a_crash(resumed).series_data == [{"link": "/series/s0", "seasons": []}]
        resumed._write_periodic_checkpoint(resumed.series_data)
        assert _after_a_crash(resumed).series_data == [{"link": "/series/s0", "seasons": []}]

    def test_a_link_whose_result_was_lost_is_not_saved_as_done(self, scraper):
        """A second Ctrl+C can end the run before its results are handed over."""
        scraper.completed_links = {"/series/s0"}
        scraper.save_checkpoint()
        assert not os.path.exists(scraper.checkpoint_file)
        assert not scraper.resumable

    def test_a_late_periodic_save_does_not_replace_the_last_one(self, scraper):
        scraper.completed_links = {"/series/s0", "/series/s1"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}, {"link": "/series/s1", "seasons": []}]
        scraper.save_checkpoint()
        scraper._write_periodic_checkpoint(scraper.series_data)
        assert len(_after_a_crash(scraper).series_data) == 2

    def test_the_first_batch_after_a_resume_is_saved_at_once(self, scraper):
        scraper.completed_links = {"/series/s0"}
        scraper._write_periodic_checkpoint([{"link": "/series/s0", "seasons": []}])
        resumed = _after_a_crash(scraper)
        resumed.completed_links.add("/series/s1")
        resumed.series_data.append({"link": "/series/s1", "seasons": []})
        resumed._write_periodic_checkpoint(resumed.series_data)
        assert _after_a_crash(resumed).completed_links == {"/series/s0", "/series/s1"}

    def test_a_save_that_fails_after_a_good_one_leaves_the_earlier_checkpoint(self, scraper):
        scraper.completed_links = {"/series/s0"}
        scraper.series_data = [{"link": "/series/s0", "seasons": []}]
        scraper.save_checkpoint()
        assert scraper.resumable and not scraper.earlier_checkpoint
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")):
            scraper.save_checkpoint()
        assert scraper.earlier_checkpoint and not scraper.resumable

    def test_a_failed_series_is_not_scraped_twice_within_one_run(self, scraper):
        _fake_pool(scraper, fail={"/series/s1"})
        asyncio.run(scraper._scrape_list(_items(3), num_workers=1))
        remaining = scraper._filter_completed(_items(4))
        assert [entry["link"] for entry in remaining] == ["/series/s3"]


class TestRunsThatKeepNoCheckpoint:
    """A single-anime add or a nested rescrape used to wipe a paused run's checkpoint.

    The single-URL path cleared the checkpoint after its scrape, run() then
    wrote a "single" one in its place, and main.py deleted that afterwards;
    the rescrapes main.py offers after a save did the same as "batch" runs.
    The paused run the user meant to resume was gone either way.
    """

    @staticmethod
    def _paused_checkpoint(scraper):
        scraper.completed_links = {"/series/p0"}
        scraper.series_data = [entry | {"seasons": []} for entry in _items(1, prefix="p")]
        scraper._checkpoint_mode = "all_series"
        scraper.save_checkpoint()
        with open(scraper.checkpoint_file, "rb") as fh:
            return fh.read()

    @staticmethod
    def _run(scraper, **kwargs):
        async def nothing(**_kwargs):
            return None

        scraper._async_run = nothing
        scraper.series_data = []
        scraper.completed_links = set()
        scraper.run(**kwargs)
        scraper.clear_checkpoint()  # what main.py does after a run that was not paused

    def test_a_single_url_run_leaves_a_paused_checkpoint_alone(self, scraper):
        before = self._paused_checkpoint(scraper)
        self._run(scraper, single_url="https://x.test/series/one")
        with open(scraper.checkpoint_file, "rb") as fh:
            assert fh.read() == before

    def test_a_run_started_without_a_checkpoint_leaves_it_alone(self, scraper):
        before = self._paused_checkpoint(scraper)
        self._run(scraper, url_list=["https://x.test/series/one"], checkpoint=False)
        with open(scraper.checkpoint_file, "rb") as fh:
            assert fh.read() == before

    def test_an_ordinary_run_still_owns_its_checkpoint(self, scraper):
        self._run(scraper, url_list=["https://x.test/series/one"])
        assert not os.path.exists(scraper.checkpoint_file)


class TestRunPutsCtrlCBack:
    """run() installed its Ctrl+C handler and never removed it.

    After the first scrape Ctrl+C never quit the program again: at the menu it
    printed "Pause requested" and left a pause file behind, and the genre
    scrape, which never reads that file, could not be interrupted at all.
    """

    def test_the_previous_handler_is_back_after_a_run(self, scraper):
        before = signal.getsignal(signal.SIGINT)

        async def nothing(**_kwargs):
            assert signal.getsignal(signal.SIGINT) is not before, "the pause handler was not installed"

        scraper._async_run = nothing
        scraper.run(checkpoint=False)
        assert signal.getsignal(signal.SIGINT) is before

    def test_the_previous_handler_is_back_after_a_run_that_failed(self, scraper):
        before = signal.getsignal(signal.SIGINT)

        async def boom(**_kwargs):
            raise RuntimeError("login failed")

        scraper._async_run = boom
        with pytest.raises(RuntimeError):
            scraper.run(checkpoint=False)
        assert signal.getsignal(signal.SIGINT) is before

    def test_a_pause_asked_for_after_the_workers_stopped_leaves_no_file(self, scraper):
        async def late_ctrl_c(**_kwargs):
            scraper._create_pause_file()

        scraper._async_run = late_ctrl_c
        scraper.run(checkpoint=False)
        assert not os.path.exists(scraper.pause_file)

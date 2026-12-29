"""How a run reports a site that cannot be reached.

On 2026-12-28 s.to took no connections for twenty seconds. The run stopped, as
it should, but reported it as a bug: a hundred lines of traceback, an error
that ended in "Login page fetch failed: " because httpx raises its timeouts
without text, and an empty checkpoint that the menu offered to resume and the
run then said did not exist.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from unittest import mock

import httpx
import pytest

import main
import src.scraper as sc
from src.scraper import SiteRequestError

from src.scraper import BsToScraper as Scraper  # isort: skip

LINK = "/serie/alpha"


@pytest.fixture
def scraper(tmp_path):
    """A scraper whose every state file lives in tmp_path."""
    instance = Scraper()
    instance.site_url = "https://site.test"
    instance.checkpoint_file = str(tmp_path / ".scrape_checkpoint.json")
    instance.failed_file = str(tmp_path / ".failed_series.json")
    instance.ignore_file = str(tmp_path / ".ignored_series.json")
    instance.pause_file = str(tmp_path / ".pause_scraping")
    return instance


@pytest.fixture(autouse=True)
def _keep_out_of_the_real_log():
    with mock.patch.object(main._file_handler, "emit"):
        yield


def _fail_with(scraper, exc):
    async def fail(**_kwargs):
        raise exc

    scraper._async_run = fail


def _run_from_menu(scraper, save=None, **run_kwargs):
    """What a menu option does, with `scraper` standing in for the one it builds.

    The save is cut off: a run with results would go on to the real index.
    `save` takes its place.
    """
    with (
        mock.patch.object(main, "BsToScraper", return_value=scraper),
        mock.patch.object(main, "ACTIVE_SITE_URL", "https://site.test"),
        mock.patch.object(main, "IndexManager"),
        mock.patch.object(main, "confirm_and_save_changes", save or mock.Mock(return_value=(False, None))),
    ):
        return main._run_scrape_and_save(run_kwargs=run_kwargs, description="d", success_msg="s", no_data_msg="n")


class TestErrorText:
    def test_a_timeout_without_text_names_itself(self):
        assert sc.error_text(httpx.ConnectTimeout("")) == "no answer in time (ConnectTimeout)"

    def test_any_other_error_without_text_names_itself(self):
        assert sc.error_text(httpx.ReadError("")) == "ReadError"

    def test_an_error_with_text_keeps_it(self):
        assert sc.error_text(httpx.ConnectError("dropped")) == "dropped"

    def test_a_series_that_timed_out_is_listed_with_a_reason(self, scraper):
        async def timeout(*_args, **_kwargs):
            raise httpx.ReadTimeout("")

        scraper._get = timeout
        info = {"title": "Alpha", "link": LINK, "url": f"https://site.test{LINK}"}
        result = asyncio.run(scraper._scrape_one_series(None, info))
        assert result["_error_reason"] == "no answer in time (ReadTimeout)"


class TestLoginThatGetsNoAnswer:
    def test_the_error_says_what_happened(self, scraper):
        def no_answer(_request):
            raise httpx.ConnectTimeout("")

        async def login():
            async with httpx.AsyncClient(transport=httpx.MockTransport(no_answer)) as client:
                await scraper._login_client(client)

        with pytest.raises(SiteRequestError, match=r"Login page fetch failed: no answer in time \(ConnectTimeout\)"):
            asyncio.run(login())

    def test_a_check_of_the_login_that_gets_no_answer_says_so(self, scraper):
        async def timeout(*_args, **_kwargs):
            raise httpx.ReadTimeout("")

        async def login():
            transport = httpx.MockTransport(lambda _request: httpx.Response(200, text="<html></html>"))
            async with httpx.AsyncClient(transport=transport) as client:
                await scraper._login_client(client)

        scraper._get = timeout  # what the check after the login goes through
        with pytest.raises(SiteRequestError, match="no answer in time"):
            asyncio.run(login())

    @pytest.mark.parametrize("status", [501, 507, 522])
    def test_any_server_error_on_the_check_after_the_login_is_an_outage(self, scraper, status):
        """Only the common ones were; the rest read as a page that shows no login."""

        def answer(request):
            is_login = request.url.path.endswith("/login")
            return httpx.Response(200 if is_login else status, text="<html><body></body></html>")

        async def login():
            async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
                await scraper._login_client(client)

        with mock.patch.object(sc, "_BACKOFF_BASE", 0), pytest.raises(SiteRequestError, match=f"HTTP {status}"):
            asyncio.run(login())

    @pytest.mark.parametrize("method", ["GET", "POST"])
    @pytest.mark.parametrize("status", [429, 503])
    def test_an_overloaded_site_is_not_a_rejected_login(self, scraper, method, status):
        """The page fetched afterwards is a healthy one that shows no login."""

        def answer(request):
            return httpx.Response(status if request.method == method else 200, text="<html><body></body></html>")

        async def login():
            async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
                await scraper._login_client(client)

        step = {"GET": "page", "POST": "submission"}[method]
        with pytest.raises(SiteRequestError, match=f"Login {step} returned status {status}"):
            asyncio.run(login())


class TestOutageIsNotABug:
    def test_an_outage_logs_no_traceback(self, scraper, caplog):
        _fail_with(scraper, SiteRequestError("Login page fetch failed: no answer in time (ConnectTimeout)"))
        with caplog.at_level(logging.DEBUG), pytest.raises(SiteRequestError):
            scraper.run()
        assert not [record for record in caplog.records if record.exc_info]

    def test_a_dropped_request_outside_the_login_is_an_outage_too(self, scraper, caplog):
        _fail_with(scraper, httpx.ReadTimeout(""))
        with caplog.at_level(logging.DEBUG), pytest.raises(SiteRequestError, match="ReadTimeout"):
            scraper.run()
        assert not [record for record in caplog.records if record.exc_info]

    def test_a_real_bug_still_logs_its_traceback(self, scraper, caplog):
        _fail_with(scraper, KeyError("boom"))
        with caplog.at_level(logging.DEBUG), pytest.raises(KeyError):
            scraper.run()
        assert [record for record in caplog.records if record.exc_info]

    def test_a_bug_in_one_series_leaves_its_traceback_in_the_log_file(self, scraper, caplog):
        async def broken(_client, _info):
            raise KeyError("boom")

        scraper._scrape_one_series = broken
        scraper._acquire_client = lambda: asyncio.sleep(0, result=object())
        scraper._release_client = lambda: asyncio.sleep(0)
        asyncio.run(scraper._scrape_list([{"title": "Alpha", "link": LINK, "url": f"https://site.test{LINK}"}]))
        (record,) = [r for r in caplog.records if r.exc_info]
        assert not main._console_handler.filter(record), "the console gets one line"
        assert [r for r in caplog.records if "unexpected error" in r.getMessage() and main._console_handler.filter(r)]

    @pytest.mark.parametrize(("error", "traced"), [(KeyError("boom"), True), (SiteRequestError("down"), False)])
    def test_the_other_reads_leave_a_bugs_traceback_too(self, scraper, caplog, error, traced):
        """The second read, the re-check of empty series and the catalogue comparison catch errors of their own."""
        entry = {"title": "Alpha", "link": LINK, "url": f"https://site.test{LINK}"}

        async def login(verify=True):
            return httpx.AsyncClient()

        with (
            mock.patch.object(scraper, "_create_logged_in_client", login),
            mock.patch.object(scraper, "_scrape_one_series", side_effect=error),
            mock.patch.object(scraper, "_get_all_series", side_effect=error),
        ):
            asyncio.run(scraper.read_again([entry], []))
            asyncio.run(scraper._rescrape_empty_series([entry]))
            asyncio.run(scraper.get_catalogue_info_for_site("https://site.test"))
        assert len([r for r in caplog.records if sc.error_text(error) in r.getMessage()]) == 3
        assert len([r for r in caplog.records if r.exc_info]) == (3 if traced else 0)

    def test_an_outage_in_one_series_logs_no_traceback(self, scraper, caplog):
        async def unanswered(_client, _info):
            raise sc.SiteRequestError("no answer in time (ConnectTimeout)")

        scraper._scrape_one_series = unanswered
        scraper._acquire_client = lambda: asyncio.sleep(0, result=object())
        scraper._release_client = lambda: asyncio.sleep(0)
        asyncio.run(scraper._scrape_list([{"title": "Alpha", "link": LINK, "url": f"https://site.test{LINK}"}]))
        assert [r for r in caplog.records if "no answer in time" in r.getMessage()]
        assert not [r for r in caplog.records if r.exc_info]

    def test_the_menu_reports_a_network_error(self, scraper, capsys):
        _fail_with(scraper, httpx.ConnectTimeout(""))
        assert _run_from_menu(scraper) is None
        out = capsys.readouterr().out
        assert "Network error occurred: no answer in time (ConnectTimeout)" in out
        assert "Unexpected error" not in out
        assert out.count("no answer in time") == 1
        assert "checkpoint" not in out, "nothing was scraped, so there is nothing to resume"

    def test_a_failed_index_save_keeps_the_scrape_for_a_resume(self, scraper, capsys):
        """The checkpoint is then the only copy of what the run read."""
        entry = {"title": "Alpha", "link": LINK, "url": f"https://site.test{LINK}", "seasons": [], "total_episodes": 1}

        async def scraped(**_kwargs):
            scraper.completed_links = {LINK}
            scraper.series_data = [entry]

        scraper._async_run = scraped
        _run_from_menu(scraper, save=mock.Mock(side_effect=OSError(28, "No space left on device")))
        out = capsys.readouterr().out
        assert "A file could not be read or written" in out
        assert "kept in the checkpoint" in out

        async def nothing_left(**_kwargs):
            return None

        resumed = Scraper()
        for name in ("checkpoint_file", "failed_file", "ignore_file", "pause_file"):
            setattr(resumed, name, getattr(scraper, name))
        resumed._async_run = nothing_left
        save = mock.Mock(return_value=(False, None))
        _run_from_menu(resumed, save=save, resume_only=True)
        assert save.call_args.args[0] == [entry]
        assert not os.path.exists(scraper.checkpoint_file), "saving was declined, so it is done with"

    def test_a_disk_error_is_not_blamed_on_the_network(self, scraper, capsys, caplog):
        async def disk_full(**_kwargs):
            raise OSError(28, "No space left on device")

        scraper._async_run = disk_full
        _run_from_menu(scraper)
        out = capsys.readouterr().out
        assert "A file could not be read or written" in out and "No space left" in out
        assert "Network error" not in out
        assert [r for r in caplog.records if r.getMessage().startswith("File error") and r.exc_info]

    def test_a_bug_in_the_scrape_is_one_line_on_the_console(self, scraper, capsys, caplog):
        _fail_with(scraper, KeyError("boom"))
        _run_from_menu(scraper)
        assert capsys.readouterr().out.count("Unexpected error: 'boom'") == 1
        assert [r for r in caplog.records if r.exc_info]
        assert not [r for r in caplog.records if r.levelno >= logging.ERROR and main._console_handler.filter(r)]

    def test_a_bug_after_the_scrape_leaves_its_traceback_in_the_log_file(self, scraper, capsys, caplog):
        async def nothing(**_kwargs):
            return None

        scraper._async_run = nothing
        with mock.patch.object(scraper, "clear_checkpoint", side_effect=[None, KeyError("boom")]):
            _run_from_menu(scraper)
        assert "Unexpected error: 'boom'" in capsys.readouterr().out
        (record,) = [r for r in caplog.records if r.exc_info]
        assert not main._console_handler.filter(record)

    @pytest.mark.parametrize(("status", "ok"), [(200, True), (429, False), (503, False)])
    def test_the_startup_check_calls_an_overloaded_site_down(self, scraper, status, ok):
        page = '<form action="/login"><input type="password"></form>'
        real_client = httpx.AsyncClient

        def client(**kwargs):
            kwargs.pop("http2", None)
            kwargs.pop("limits", None)
            answer = httpx.MockTransport(lambda _request: httpx.Response(status, text=page))
            return real_client(**kwargs | {"transport": answer})

        with mock.patch.object(httpx, "AsyncClient", client):
            result = asyncio.run(scraper._probe_one_site("https://site.test"))
        assert result["ok"] is ok
        assert result["status_code"] == status

    def test_the_menu_says_when_there_is_something_to_resume(self, scraper, capsys):
        async def fail_midway(**_kwargs):
            scraper.completed_links = {LINK}
            scraper.series_data = [{"title": "Alpha", "link": LINK, "seasons": [], "total_episodes": 1}]
            raise httpx.ConnectTimeout("")

        scraper._async_run = fail_midway
        _run_from_menu(scraper)
        assert "kept in the checkpoint" in capsys.readouterr().out
        with open(scraper.checkpoint_file, encoding="utf-8") as fh:
            assert json.load(fh)["completed_links"] == [LINK]

    def test_the_menu_promises_no_resume_when_the_checkpoint_could_not_be_saved(self, scraper, capsys):
        scraper.completed_links = {LINK}
        scraper.series_data = [{"link": LINK, "seasons": []}]
        _fail_with(scraper, httpx.ConnectTimeout(""))
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")) as write:
            _run_from_menu(scraper)
        write.assert_called_once()
        out = capsys.readouterr().out
        assert "Network error occurred" in out
        assert "kept in the checkpoint" not in out
        assert "could not be saved" in out

    def test_the_log_file_gets_the_error_and_the_console_does_not_repeat_it(self, scraper, caplog):
        _fail_with(scraper, httpx.ConnectTimeout(""))
        with caplog.at_level(logging.INFO):
            _run_from_menu(scraper)
        (record,) = [r for r in caplog.records if r.getMessage().startswith("Network error in")]
        assert main._file_handler.filter(record)
        assert not main._console_handler.filter(record)

    def test_the_real_login_path_adds_no_second_error_line(self, scraper, capsys, caplog):
        """Nothing below the menu may show the outage as an error of its own."""

        def no_answer(_request):
            raise httpx.ConnectTimeout("")

        real_client = httpx.AsyncClient

        class Unanswered(real_client):
            def __init__(self, *args, **kwargs):
                kwargs.pop("http2", None)
                kwargs["transport"] = httpx.MockTransport(no_answer)
                super().__init__(*args, **kwargs)

        items = [{"title": f"S{n}", "link": f"{LINK}{n}", "url": f"https://site.test{LINK}{n}"} for n in range(2)]

        async def pool(**_kwargs):
            await scraper._scrape_list(items, num_workers=2)

        async def no_wait(_seconds):
            return None

        scraper._async_run = pool
        with (
            mock.patch.object(httpx, "AsyncClient", Unanswered),
            mock.patch.object(sc.asyncio, "sleep", no_wait),
            caplog.at_level(logging.INFO),
        ):
            _run_from_menu(scraper)
        assert capsys.readouterr().out.count("Network error occurred") == 1
        errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
        assert errors, "the log file still gets them"
        assert [r.getMessage() for r in errors if main._console_handler.filter(r)] == []

        async def next_worker():
            await scraper._acquire_client()

        with pytest.raises(SiteRequestError, match="no answer in time"):
            asyncio.run(next_worker())

    def test_an_ordinary_error_still_reaches_the_console(self):
        record = logging.LogRecord("x", logging.ERROR, __file__, 1, "boom", None, None)
        assert main._console_handler.filter(record)

    def test_a_failed_save_points_to_the_earlier_checkpoint(self, scraper, capsys):
        """The atomic writer leaves the older file alone, and the next start offers it."""

        async def fail_after_a_periodic_save(**_kwargs):
            scraper.completed_links = {LINK}
            scraper.series_data = [{"link": LINK, "seasons": []}]
            scraper._checkpoint_mode = "new_only"
            scraper._write_periodic_checkpoint(scraper.series_data)
            write.side_effect = OSError("disk full")
            raise httpx.ConnectTimeout("")

        scraper._async_run = fail_after_a_periodic_save
        with mock.patch.object(sc, "atomic_write_json", wraps=sc.atomic_write_json) as write:
            _run_from_menu(scraper)
        out = capsys.readouterr().out
        assert "earlier checkpoint is still there" in out
        assert "kept in the checkpoint" not in out
        assert Scraper.get_checkpoint_mode(os.path.dirname(scraper.checkpoint_file)) == "new_only"


class TestEmptyCheckpoint:
    def test_a_run_that_got_nowhere_leaves_none(self, scraper):
        _fail_with(scraper, SiteRequestError("down"))
        with pytest.raises(SiteRequestError):
            scraper.run(checkpoint_mode="new_only")
        assert not os.path.exists(scraper.checkpoint_file)

    def test_one_left_by_an_older_version_is_not_offered(self, tmp_path):
        payload = {"completed_links": [], "mode": "new_only", "series_data": []}
        (tmp_path / ".scrape_checkpoint.json").write_text(json.dumps(payload), encoding="utf-8")
        assert Scraper.get_checkpoint_mode(str(tmp_path)) is None

    def test_a_resume_of_an_unreadable_one_says_so(self, scraper, capsys):
        """It was reported as an unexpected error."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            fh.write("{not json")
        _run_from_menu(scraper, resume_only=True)
        out = capsys.readouterr().out
        assert "The checkpoint could not be read" in out
        assert "Unexpected error" not in out
        assert os.path.exists(scraper.checkpoint_file)


class TestPauseMessage:
    def test_a_pause_before_the_first_result_promises_no_resume(self, scraper, capsys):
        _fail_with(scraper, sc.ScrapingPausedError("paused"))
        _run_from_menu(scraper)
        out = capsys.readouterr().out
        assert "nothing to resume" in out
        assert "preserved" not in out

    def test_a_pause_with_results_can_be_resumed(self, scraper, capsys):
        scraper.completed_links = {LINK}
        scraper.series_data = [{"title": "Alpha", "link": LINK, "seasons": [], "total_episodes": 1}]
        scraper._checkpoint_mode = "new_only"
        _fail_with(scraper, sc.ScrapingPausedError("paused"))
        _run_from_menu(scraper)
        assert "checkpoint preserved for resume" in capsys.readouterr().out
        assert Scraper.get_checkpoint_mode(os.path.dirname(scraper.checkpoint_file)) == "new_only"
        resumed = Scraper()
        resumed.checkpoint_file = scraper.checkpoint_file
        assert resumed.load_checkpoint()
        assert resumed.series_data == scraper.series_data

    def test_a_pause_whose_checkpoint_could_not_be_saved_says_so(self, scraper, capsys):
        scraper.completed_links = {LINK}
        scraper.series_data = [{"link": LINK, "seasons": []}]
        _fail_with(scraper, sc.ScrapingPausedError("paused"))
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")) as write:
            _run_from_menu(scraper)
        write.assert_called_once()
        out = capsys.readouterr().out
        assert "could not be saved" in out
        assert "preserved" not in out

    @pytest.mark.parametrize("error", [sc.ScrapingPausedError("paused"), SiteRequestError("down")])
    def test_an_old_checkpoint_that_could_not_be_deleted_is_no_failed_save(self, scraper, capsys, error):
        """The run stopped before its first result, so it had nothing to save."""
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(
                {"completed_links": [LINK], "mode": "new_only", "series_data": [{"link": LINK, "seasons": []}]}, fh
            )
        _fail_with(scraper, error)
        with mock.patch.object(sc.os, "remove", side_effect=PermissionError("locked")):
            _run_from_menu(scraper)
        out = capsys.readouterr().out
        assert "earlier checkpoint is still there" in out
        assert "failed" not in out

    def test_a_resumed_run_whose_save_fails_points_to_the_checkpoint_it_came_from(self, scraper, capsys):
        with open(scraper.checkpoint_file, "w", encoding="utf-8") as fh:
            json.dump(
                {"completed_links": [LINK], "mode": "new_only", "series_data": [{"link": LINK, "seasons": []}]}, fh
            )
        _fail_with(scraper, sc.ScrapingPausedError("paused"))
        with mock.patch.object(sc, "atomic_write_json", side_effect=OSError("disk full")):
            _run_from_menu(scraper, resume_only=True)
        assert "a resume repeats what came after it" in capsys.readouterr().out

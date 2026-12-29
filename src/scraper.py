"""
BS.TO Series Scraper -- powered by httpx (no browser needed).

Uses multiple independent httpx sessions (each logged in separately)
to work around bs.to's server-side session locking that breaks
watched status under concurrency.  Each session processes its share
of series sequentially.
"""

import asyncio
import contextlib
import json
import logging
import os
import random
import re
import signal
import sys
import threading
import time
from collections import deque
from typing import Any, Protocol
from urllib.parse import urljoin, urlparse

import httpx
import lxml.etree
import lxml.html

from config.config import (
    CHECKPOINT_EVERY,
    DATA_DIR,
    HTTP_REQUEST_TIMEOUT,
    NUM_WORKERS,
    PASSWORD,
    SEASON_CONCURRENCY,
    SERIES_INDEX_FILE,
    SITE_URLS,
    USE_HTTP2,
    USERNAME,
)
from src import term
from src.atomic_io import atomic_write_json
from src.slug import slug_key, slug_keys
from src.term import cprint as print

logger = logging.getLogger(__name__)


# ── HTML parsing ────────────────────────────────────────────────────────────
# Every page this module reads is parsed by make_doc, below. BeautifulSoup
# used to sit alongside it for series, catalogue and account pages; it was
# removed once the last of those moved across, so there is now one parser and
# one tree type rather than two of each. lxml was already a hard requirement
# (see pyproject), so the old html.parser fallback could never fire and went
# with it.


def make_doc(html: str) -> lxml.html.HtmlElement | None:
    """Parse a page into an lxml tree, or None if the body is not markup.

    Every parser in this module goes through here: building a
    BeautifulSoup tree was most of their cost, and the whole worker pool
    shares one event loop, so that time overlapped with nothing.

    document_fromstring, not fromstring: fromstring returns a bare fragment
    root, so markup whose outermost element is the <table> itself would never
    match a .//table search and the page would read as a parse failure.
    BeautifulSoup always wraps in html/body, and this has to match it.

    Returning None rather than raising keeps the old behaviour for an empty
    or non-markup body: no episode table (a scrape failure) and no language
    dropdown (no streams), which is exactly what an empty soup produced.
    """
    try:
        return lxml.html.document_fromstring(html)
    except (lxml.etree.ParserError, ValueError):
        return None


def _stripped_text(el) -> str:
    """lxml equivalent of BeautifulSoup's get_text(strip=True).

    Not the same as text_content().strip(): BeautifulSoup strips *each* text
    node and joins them with nothing, so a title split across inline markup
    comes out glued rather than double-spaced. Joining the raw text instead
    would quietly rewrite every stored episode title.
    """
    return "".join(t.strip() for t in el.itertext())


def _hc(name: str) -> str:
    """XPath predicate matching one whitespace-delimited class token.

    `contains(@class, 'seen')` would also match `unseen`, and
    `contains(@class, 'option')` would match `optional`. Both are the kind of
    near-miss that turns into wrong data rather than an error, so every class
    test goes through this.
    """
    return f"contains(concat(' ', normalize-space(@class), ' '), ' {name} ')"


# The CSS these replace used descendant combinators, and BeautifulSoup's
# find_all/find are recursive too -- hence .// throughout, never a child axis.
_XP_ROWS_PRIMARY = f".//*[{_hc('episode-table')}]//tbody//tr[{_hc('episode-row')}]"
_XP_ROWS_ANY_TR = f".//tr[{_hc('episode-row')}]"
_XP_ROWS_ANY_EL = f".//*[{_hc('episode-row')}]"
_XP_TABLE_EPISODES = f".//table[{_hc('episodes')}]"
_XP_ANY_EPISODE_TABLE = f".//*[{_hc('episode-table')}] | .//table[{_hc('episodes')}]"
# A row of an episode table, in either supported form, that carries an
# episode's own cells -- its number or a title -- whether or not it has the
# episode-row class the row selectors key on; and every data row (one with a
# <td>) of a classic table.episodes. Every such row has to be read as an
# episode; see _parse_episodes.
_XP_EPISODE_LIKE_ROWS = (
    f"(.//*[{_hc('episode-table')}] | .//table[{_hc('episodes')}])//tr[.//th[{_hc('episode-number-cell')}]"
    f" or .//*[{_hc('episode-title-ger')}] or .//*[{_hc('episode-title-eng')}]]"
)
_XP_CLASSIC_DATA_ROWS = f".//table[{_hc('episodes')}]//tr[td]"
_XP_NUMBER_CELL = f".//th[{_hc('episode-number-cell')}]"
_XP_TITLE_GER = f".//*[{_hc('episode-title-ger')}]"
_XP_TITLE_ENG = f".//*[{_hc('episode-title-eng')}]"
_XP_LANGUAGE_DROPDOWN = f".//*[{_hc('series-language')}]"
_XP_LANGUAGE_OPTIONS = f".//li[{_hc('option')}]"
# Same marker _is_logged_in checks for, as XPath so a season page can be
# verified from the lxml tree _parse_season_doc already builds.
_XP_LOGGED_IN = ".//a[@href='logout']"
# Second, independent login signal: the site greets the account by name in
# the navigation of every page it serves to a logged-in session. Checked
# alongside the logout link because the two come from different parts of the
# template, and because matching the *name* proves the session belongs to
# this account rather than merely being some session.
_XP_ACCOUNT_NAME = f".//section[{_hc('navigation')}]//strong"


def _account_name_from_doc(doc) -> str | None:
    """Read the logged-in account name off an already-built tree.

    Serves both callers: the season-page login check and the series page that
    teaches the run which account it is. Those were two functions reading the
    same markup with the same selector, differing only in that one stopped at
    the first <strong> even when it was empty. One reader, so they cannot
    drift apart and disagree about whether a session is ours.
    """
    for el in doc.xpath(_XP_ACCOUNT_NAME):
        name = _stripped_text(el)
        if name:
            return name
    return None


# ── Transient-failure handling ──────────────────────────────────────────────
# How often a request is tried in all; see _get and _is_outage_status.
_MAX_ATTEMPTS = 3
# How many times one run may recover from a mid-run session expiry.
_MAX_RELOGINS = 3
# A page that comes back logged out is read once more after this long
# (seconds, jittered) before the session is blamed; see _reread_page.
_ANON_REREAD_DELAY = (1.0, 2.0)
# A catalogue this much smaller than the local index is treated as suspect
# and reported to the user before anything is called vanished.
_CATALOGUE_WARN_RATIO = 0.95
_CATALOGUE_MIN_INDEX = 20
_BACKOFF_BASE = 0.5
# This many 500/502/504s across the whole pool inside this many seconds is
# the site struggling, not one bad page; see RateGuard.note_server_error.
_SERVER_ERROR_BURST = 5
_SERVER_ERROR_WINDOW = 5.0


class RateGuard:
    """Shared brake every worker checks before it issues a request.

    Raising concurrency is only safe if the scraper notices when the site
    pushes back. When any worker sees a 429/503, it parks the whole pool for
    a moment rather than letting the other workers keep hammering; the pool
    then eases back to full speed on its own. One instance is shared by all
    workers, so the slowdown is global, not per-connection.

    A burst of 500/502/504 parks the pool the same way; see
    note_server_error.
    """

    def __init__(self, clock=time.monotonic) -> None:
        self._clock = clock
        self._resume_at = 0.0
        self._penalty = 0.0
        self._server_errors: deque[float] = deque()

    async def wait(self) -> None:
        """Block until the pool is allowed to send again.

        Re-checked in a loop rather than slept once. A worker parked here
        computed its delay from _resume_at at the moment it arrived, so a
        second 429 landing while it slept -- which pushes _resume_at further
        out and doubles the penalty -- never reached it: it woke at the old
        time and sent anyway. The escalation was therefore lost on exactly
        the workers it was meant to hold back, at exactly the moment the site
        was pushing hardest.
        """
        while (delay := self._resume_at - self._clock()) > 0:
            await asyncio.sleep(delay)

    def penalise(self, retry_after: float | None = None) -> float:
        """Record push-back from the site and park the pool.

        Doubles on repeated push-back so a site that is genuinely
        overloaded gets progressively more room, capped so a run can never
        stall indefinitely.
        """
        if retry_after and retry_after > 0:
            pause = min(retry_after, 60.0)
        else:
            self._penalty = min(max(self._penalty * 2, 1.0), 30.0)
            pause = self._penalty
        self._resume_at = max(self._resume_at, self._clock() + pause)
        logger.warning("Site pushed back — pausing all workers for %.1fs", pause)
        return pause

    def reward(self) -> None:
        """A clean response: decay the accumulated penalty."""
        if self._penalty:
            self._penalty = max(0.0, self._penalty * 0.5)

    def note_server_error(self) -> float | None:
        """Record a 500/502/504; park the pool if they are arriving in a burst.

        A lone server error is one bad page, and _get simply retries it. A
        wave of them is the site itself struggling, and without this the
        other workers kept firing straight into it at full speed -- each
        request backed off on its own, the pool never did. So a burst gets
        the same pool-wide pause as a 429, with the same doubling and decay.

        Errors that land while the pool is already parked were sent before
        the pause began and say nothing new, so they are not counted: one
        wave costs one pause, which grows only if the errors carry on once
        the pool resumes. Returns the pause, or None if there was none.
        """
        now = self._clock()
        if now < self._resume_at:
            return None
        window = self._server_errors
        window.append(now)
        while now - window[0] > _SERVER_ERROR_WINDOW:
            window.popleft()
        if len(window) < _SERVER_ERROR_BURST:
            return None
        window.clear()
        logger.warning("%d server errors within %.0fs", _SERVER_ERROR_BURST, _SERVER_ERROR_WINDOW)
        return self.penalise()


def parse_season_html(html: str):
    """Parse one season page and return plain data, never a soup object.

    Goes straight to lxml rather than through BeautifulSoup, and parses the
    page once for both extractors. The tree build was most of the cost here,
    and the whole worker pool shares one event loop, so that time overlapped
    with nothing -- it was simply the ceiling the pool kept hitting. Both
    parsers were verified against the recorded output of the BeautifulSoup
    versions over 557 real pages before this switched over.

    Also deliberately not offloaded to asyncio.to_thread. That was tried and
    measured 1.8-2.7x SLOWER, both on the old parser and again at today's
    worker counts: lxml releases the GIL for the raw parse, but the dispatch
    and contention cost more than the parallelism buys. Keep this on the
    event loop unless a profile says otherwise.

    Not narrowed to the <table> subtree either. _parse_episodes accepts
    `.episode-table` on *any* element and carries generic fallbacks precisely
    so a site redesign does not break it; restricting the parse to a tag name
    throws that resilience away.

    Returns episodes alone, as the sibling repos do. bs.to also publishes
    season-level languages, but they are read from the same tree by
    _extract_season_languages at the one call site that stores them, so this
    entry point stays the same shape in all three.
    """
    return _parse_episodes(make_doc(html))


def _parse_season_doc(doc, account_name: str | None = None) -> tuple[bool, list[dict] | None]:
    """The body of parse_season_page, over a tree the caller already built.

    Split out so _scrape_one_series can build the tree once and read the
    episodes, the login marker and the season languages from it. Parsing the
    page a second time just to reach the language dropdown would undo the
    switch to lxml that make_doc exists for.
    """
    if doc is None:
        return False, None
    logged_in = bool(doc.xpath(_XP_LOGGED_IN))
    if logged_in and account_name:
        # Both signals must agree. Getting this wrong in the safe direction
        # costs one series a retry; getting it wrong the other way writes a
        # page's worth of false "unwatched" into the index.
        found = _account_name_from_doc(doc)
        logged_in = found is not None and found.casefold() == account_name.casefold()
    return logged_in, _parse_episodes(doc)


def parse_season_page(html: str, account_name: str | None = None) -> tuple[bool, list[dict] | None]:
    """Read a season page once, returning (logged_in, episodes).

    Every episode's watched flag comes from a single CSS class that the site
    only emits for an authenticated request, so a season page served logged
    out parses perfectly and reports every episode as unwatched. That is
    indistinguishable from a real "nothing watched here" result once it
    reaches the index, which is why the page has to be checked for the login
    marker before its watch data is trusted -- the series page having been
    logged in a moment earlier does not vouch for this one.

    A body that is not markup at all reports (False, None); callers test the
    episodes for None first, so it surfaces as the parse failure it is
    rather than as a session expiry.

    Season languages are bs.to-only and are not returned here: keeping this
    signature identical to the aniworld.to and s.to versions is what lets a
    fix to any one of them port across unchanged. _extract_season_languages
    reads them from the same tree where they are actually stored.
    """
    return _parse_season_doc(make_doc(html), account_name)


class PhaseProfiler:
    """Records where a run's wall time actually goes, per phase.

    Built because guessing was wrong three times over: offloading parsing to
    threads, restricting the parsed subtree, and raising the worker count all
    looked like clear wins on paper and all measured flat or worse. Numbers
    settle those arguments in one run instead of an afternoon.

    Off unless BS_PROFILE=1 is set, and the accounting is deliberately
    crude -- wall time per phase summed across workers, so the total exceeds
    the run's real duration whenever work overlaps. The useful figure is the
    *ratio* between phases, which tells you which one is worth attacking.
    """

    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled
        self._totals: dict[str, float] = {}
        self._counts: dict[str, int] = {}

    @contextlib.contextmanager
    def phase(self, name: str):
        if not self.enabled:
            yield
            return
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed = time.perf_counter() - start
            self._totals[name] = self._totals.get(name, 0.0) + elapsed
            self._counts[name] = self._counts.get(name, 0) + 1

    def report(self, wall: float | None = None) -> None:
        if not self.enabled or not self._totals:
            return
        total = sum(self._totals.values())
        lines = ["", "Phase profile (summed across workers; overlaps, so > wall time)"]
        if wall:
            lines.append(f"  wall clock: {wall:.1f}s")
        for name, seconds in sorted(self._totals.items(), key=lambda kv: -kv[1]):
            count = self._counts[name]
            share = seconds / total * 100 if total else 0
            lines.append(
                f"  {name:<12} {seconds:8.1f}s  {share:5.1f}%  n={count:<6} avg={seconds / count * 1000:7.1f}ms"
            )
        print("\n".join(lines))


class ProgressWriter:
    """Batches progress lines into one write instead of one write per series.

    Every console write is a synchronous syscall made from the event-loop
    thread, so with a dozen workers finishing series quickly the progress
    output itself competes with the scraping for the loop. Buffering turns a
    burst of lines into a single write.

    Nothing is dropped -- thinning the output would cost the operator the
    record of which series were processed, which is the opposite of the
    point. Lines are held for at most `interval` seconds, and `flush()` is
    called on every exit path so an interrupt cannot swallow the tail.
    """

    def __init__(self, interval: float = 0.25) -> None:
        self.interval = interval
        self._buf: list[str] = []
        self._last_flush = time.monotonic()

    def write(self, line: str) -> None:
        self._buf.append(line + "\n")
        if time.monotonic() - self._last_flush >= self.interval:
            self.flush()

    def flush(self) -> None:
        if not self._buf:
            return
        payload = "".join(self._buf)
        self._buf.clear()
        self._last_flush = time.monotonic()
        try:
            sys.stdout.write(payload)
            sys.stdout.flush()
        except Exception:  # noqa: BLE001 - a dead stdout must never kill a scrape
            logger.debug("Could not write progress output")


def _retry_after_seconds(resp) -> float | None:
    """Parse a Retry-After header, if the site sent a usable one."""
    raw = resp.headers.get("Retry-After", "")
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


# -- Checkpoint journal ------------------------------------------
# The periodic checkpoint keeps a run's results in a journal beside the
# checkpoint file, one JSON line per scraped series; see
# BsToScraper._write_periodic_checkpoint for why.


def _is_outage_status(status_code: int) -> bool:
    """True for the site saying "not now": worth a second attempt, and no verdict on a login.

    A 404 is a real answer about a real series and must never be retried.
    """
    return status_code == 429 or status_code >= 500


def error_text(exc: BaseException) -> str:
    """What went wrong, for a message or a failed-list reason; never empty.

    httpx raises its timeouts without any text, so a site that could not be
    reached was reported as "Login page fetch failed: " and nothing more.
    """
    text = str(exc).strip()
    if text:
        return text
    name = type(exc).__name__
    return f"no answer in time ({name})" if isinstance(exc, httpx.TimeoutException) else name


def _log_traceback() -> None:
    """The traceback of the error being handled, for the log file only: the console had its line."""
    logger.error("Traceback of that error:", exc_info=True, extra=term.FILE_ONLY)


def _log_traceback_of_a_bug(exc: BaseException) -> None:
    """_log_traceback, unless `exc` is an outage: its one line says it all."""
    if not isinstance(exc, (SiteRequestError, httpx.HTTPError)):
        _log_traceback()


def _journal_path(checkpoint_file: str) -> str:
    """Where a checkpoint keeps the results its periodic saves have recorded."""
    return os.path.splitext(checkpoint_file)[0] + ".journal.jsonl"


def _append_journal(path: str, entries: list) -> None:
    """Append one JSON line per entry, flushed and fsynced before returning.

    A crash can cut the last line off half-written. If the file does not end
    in a newline, one goes first, so the torn fragment stays a line of its own
    and is skipped on read rather than swallowing this batch's first entry.
    """
    payload = "".join(json.dumps(entry, ensure_ascii=False) + "\n" for entry in entries).encode("utf-8")
    with open(path, "a+b") as handle:
        handle.seek(0, os.SEEK_END)
        if handle.tell():
            handle.seek(-1, os.SEEK_END)
            if handle.read(1) != b"\n":
                payload = b"\n" + payload
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())


def _read_journal(path: str) -> list[dict]:
    """Every intact entry in the journal, in the order written; [] if there is none.

    A line that does not parse is the tail a crash cut off mid-append, and is
    skipped: the checkpoint never named its link, so the series it belonged
    to is simply scraped again. A journal that is there but cannot be read
    raises OSError: read as empty, it would make every series look undone.
    """
    entries: list[dict] = []
    try:
        with open(path, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if isinstance(entry, dict):
                    entries.append(entry)
    except FileNotFoundError:
        return []
    return entries


# What get_checkpoint_mode says of a checkpoint that names no run type (older
# versions wrote such files), and of one it could not read. Either may hold a
# run's results, so the menu asks before a new run replaces it.
UNKNOWN_CHECKPOINT_MODE = "unknown"
UNREADABLE_CHECKPOINT = "unreadable"


def _merge_checkpoint_results(saved: list, journaled: list, completed: set) -> list:
    """The results a resume starts from: the checkpoint's own, then the journal's.

    Only journal entries whose link the checkpoint recorded as completed are
    taken. A line can be on disk for a series the checkpoint never named --
    the run died between the two writes -- and that series is scraped again,
    so keeping its line as well would put it in the results twice. A link
    journaled more than once keeps its latest line. One the checkpoint itself
    holds keeps that: a full save is written after the journal, which is still
    there only if the run died, or could not delete it, right after.
    """
    merged = list(saved or [])
    position = {entry.get("link"): i for i, entry in enumerate(merged) if isinstance(entry, dict) and entry.get("link")}
    in_checkpoint = set(position)
    for entry in journaled:
        link = entry.get("link")
        if not link or link not in completed or link in in_checkpoint:
            continue
        if link in position:
            merged[position[link]] = entry
        else:
            position[link] = len(merged)
            merged.append(entry)
    return merged


def _result_links(results: list) -> set:
    """The links that have a result among `results`; an error entry is none."""
    return {s.get("link") for s in results if isinstance(s, dict) and not s.get("_error")}


def _read_checkpoint(checkpoint_file: str) -> tuple[set, list, str | None, bool]:
    """What a resume starts from: (completed links, results, mode, whether the file held results).

    The menu's offer and load_checkpoint both read it here, so a checkpoint is
    offered only when it can be resumed.

    A series counts as done only if its result is on disk. Older versions
    listed failed ones as completed too, some wrote no results at all, and a
    power cut can leave a link whose result was still on its way to the
    journal. Skipping such a series would leave it out of the index without a
    word, so all of them are scraped again.
    """
    with open(checkpoint_file, encoding="utf-8") as f:
        data = json.load(f)
    is_dict = isinstance(data, dict)
    completed = set((data.get("completed_links") if is_dict else data) or [])
    saved = [
        s for s in (data.get("series_data") if is_dict else None) or [] if isinstance(s, dict) and not s.get("_error")
    ]
    journaled = []
    if not completed <= _result_links(saved):
        # Only then can the journal add something. A full save leaves none
        # behind, and one it could not delete must not get in the way.
        journaled = [entry for entry in _read_journal(_journal_path(checkpoint_file)) if not entry.get("_error")]
    results = _merge_checkpoint_results(saved, journaled, completed)
    return completed & _result_links(results), results, data.get("mode") if is_dict else None, bool(saved)


# -- Constants -------------------------------------------------------
# Dynamic URL helpers (use active site_url at runtime)


def _login_url(site_url: str | None = None) -> str:
    return f"{site_url or SITE_URLS[0]}/login"


def _series_list_url(site_url: str | None = None) -> str:
    return f"{site_url or SITE_URLS[0]}/andere-serien"


# Read from config like the sibling scrapers do. This was hardcoded here,
# which silently made config.HTTP_REQUEST_TIMEOUT inert -- editing it had
# no effect on any request this scraper made.
REQUEST_TIMEOUT = HTTP_REQUEST_TIMEOUT
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:128.0) Gecko/20100101 Firefox/128.0"


# A login page has a password field; a stale mirror serving a placeholder does
# not. Matched on the raw markup rather than through a parser: this runs on
# every host at startup and only has to answer "is this the login page", not
# read anything out of it.
_PASSWORD_INPUT_RE = re.compile(r"<input[^>]+type\s*=\s*['\"]?password", re.IGNORECASE)
# A form that posts to a login endpoint. Structural, like the password field,
# rather than a word that happens to appear on the page.
_LOGIN_FORM_RE = re.compile(r"<form[^>]*\baction\s*=\s*['\"]?[^'\"\s>]*/?login\b", re.IGNORECASE)


def _looks_like_login_page(html: str) -> bool:
    """True when a probe response really is this site's login page.

    The probe used to ask only whether the word "login" appeared. That is a
    single English string deciding which mirrors are usable, so a reworded or
    translated page would have taken every host down at once.

    The password field is the signal that carries the meaning and does not
    depend on wording. The text tests stay on as alternatives, which makes
    this strictly more accepting than the old check -- nothing that passes
    today can start failing because of this.
    """
    return bool(_PASSWORD_INPUT_RE.search(html) or _LOGIN_FORM_RE.search(html))


_SERIE_PATH_RE = re.compile(r"(/serie/[^/]+)")
_UTILITY_PAGES = {
    "alle serien",
    "andere serien",
    "beliebte serien",
    "neue serien",
    "empfehlung",
    "meistgesehen",
}

# Error page detection
_ERROR_TITLE_RE = re.compile(
    r"^(?:Error\s+)?(?P<code>\d{3})\b"
    r"(?P<phrase>\s+(?:Not Found|Forbidden|Internal Server Error|"
    r"Bad Gateway|Service Unavailable))?",
    re.IGNORECASE,
)

# Matches a plain "Error 404" style where the code follows the word Error.
_ERROR_TITLE_ALT_RE = re.compile(
    r"^Error\s+(?P<code2>\d{3})\b",
    re.IGNORECASE,
)
_SERVER_ERROR_CODES = {"429", "500", "502", "503", "504"}
# Error-page codes that are an answer about the series itself -- it is not
# there -- rather than about the site's state at that moment.
_GONE_CODES = frozenset({"404", "410"})


def _is_logged_in(doc) -> bool:
    """Check if the page indicates a logged-in session."""
    # Look for a logout anchor in the navigation section first.
    nav = _first(doc, _XP_NAV_SECTION)
    if nav is not None and _first(nav, _XP_LOGOUT_LINK) is not None:
        return True
    # Fallback: any anchor with an exact logout href.
    return _first(doc, _XP_LOGOUT_LINK) is not None


def _check_error_page(doc) -> str | None:
    """Detect HTTP error pages (404, 502, etc.) as HTML."""
    # Explicit site error box always wins over normal page content.
    error_box = _first(doc, _XP_ERROR_BOX)
    if error_box is not None:
        text = _stripped_text(error_box).lower()
        if "nicht gefunden" in text:
            return "404"
    title_tag = _first(doc, ".//title")
    if title_tag is not None:
        title_text = _stripped_text(title_tag)
        m = _ERROR_TITLE_RE.search(title_text)
        if m and m.group("phrase"):
            return m.group("code")
        m2 = _ERROR_TITLE_ALT_RE.search(title_text)
        if m2:
            return m2.group("code2")
    return None


# ── Series-page selectors, as XPath ─────────────────────────────────────────
#
# Literal translations of the CSS the series-page readers used to hand to
# BeautifulSoup. One series page cost ~16ms to soup and interrogate against
# ~3ms through lxml, paid once per series on the event loop where it blocks
# every concurrent fetch the pool has in flight. Verified output-for-output
# against the BeautifulSoup versions on every captured page before the switch.
_XP_NAV_SECTION = f".//section[{_hc('navigation')}]"
# href="logout" exactly, not a contains() -- the site also links /logout-all,
# and matching that would report a logged-out page as logged in.
_XP_LOGOUT_LINK = ".//a[@href='logout']"
_XP_ERROR_BOX = f".//div[{_hc('messageBox')}][{_hc('error')}]"
_XP_SEASONS_LINKS = ".//*[@id='seasons']//a"
_XP_SEASONS_LI_LINKS = ".//*[@id='seasons']//li//a"
_XP_STAFFEL_HREF = ".//a[contains(@href, 'staffel-')]"
_XP_ANY_LINK = ".//a[@href]"
_XP_ANY_HREF = ".//@href"


def _first(doc, xpath):
    """First node matching `xpath`, or None -- lxml's answer to select_one."""
    found = doc.xpath(xpath)
    return found[0] if found else None


def _spaced_text(el) -> str:
    """lxml equivalent of BeautifulSoup's get_text(" ", strip=True).

    The separator is the point: joining with nothing glues "Harry
    Potter<small>Specials</small>" into one word, which then survives every
    later cleanup and is stored as the series title.
    """
    return " ".join(t.strip() for t in el.itertext() if t.strip())


# -- HTML helpers ----------------------------------------------------


def _parse_episodes(doc) -> list[dict] | None:
    """Parse episode rows from a season page.

    Takes an lxml tree from make_doc rather than a soup: the tree build was
    most of the cost, and _scrape_one_series hands the same tree to
    _extract_season_languages, so the page is parsed once. Output is
    unchanged: verified against the recorded output of the BeautifulSoup
    version over 557 pages and 9,606 episodes, including the fallback
    branches that only synthetic markup reaches.

    Uses multiple fallback selectors to handle site redesigns:
      1. .episode-table tbody tr.episode-row (s.to / cine.to style)
      2. tr.episode-row
      3. .episode-row
      4. table.episodes tr (classic bs.to style -- what the site serves today)

    Note that selector 4 takes every <tr> in the table, header rows included,
    so a row without a single <td> -- a header -- is skipped rather than
    failing the page. A row that does carry cells but no usable episode
    number is a different thing: an episode the parser cannot key, so the
    page is a parse failure, as on the sibling scrapers. Skipping it used to
    store the season one episode short, and its watched flag with it.

    Returns:
        list[dict]: Parsed episodes. An empty list means the episode table
        was found but genuinely holds no rows -- a season listed in the nav
        before its episodes are uploaded. That is a real state (observed on
        the sibling s.to index) and must be stored as 0, not treated as an
        error.
        None: the episode table could not be located at all, or rows were
        found but not one of them parsed. Callers must treat None as a
        scrape failure -- storing 0 there corrupts the index and shows up
        later as a false "this series lost all its episodes" mismatch.
    """
    if doc is None:
        # An empty or non-markup body is a failed fetch, not an empty season.
        return None

    # Rows that look like episodes, matched by a row selector or not, and
    # every data row of a classic table -- of all of them, a second table's
    # too. A row the selectors miss is an episode this read would leave out,
    # and a season read short shows up as episodes "gone from the site"; so
    # a page holding more episode rows than were read is a parse failure.
    # Over every recorded fixture and live page the counts are equal.
    episode_like = max(len(doc.xpath(_XP_EPISODE_LIKE_ROWS)), len(doc.xpath(_XP_CLASSIC_DATA_ROWS)))

    # Try modern selectors first
    rows = doc.xpath(_XP_ROWS_PRIMARY) or doc.xpath(_XP_ROWS_ANY_TR) or doc.xpath(_XP_ROWS_ANY_EL)
    if not rows:
        # Final fallback: classic bs.to table.episodes
        tables = doc.xpath(_XP_TABLE_EPISODES)
        if tables:
            rows = tables[0].xpath(".//tr")

    if not rows:
        # Tell "the table is there, it's just empty" (a real, if rare,
        # season state) apart from "this page has no episode table at all"
        # (a redesign, a truncated response, or a soft error page), and both
        # from a table whose rows no selector recognises.
        if episode_like:
            logger.warning("Episode rows found but none matched the row selectors - treating as a parse failure")
            return None
        if not doc.xpath(_XP_ANY_EPISODE_TABLE):
            return None
        return []

    episodes = []
    for idx, row in enumerate(rows, start=1):
        # Extract episode number
        num_cell = row.xpath(_XP_NUMBER_CELL)
        ep_num = _stripped_text(num_cell[0]) if num_cell else ""
        if not ep_num:
            ep_num = row.get("data-episode-season-id", "")
        cols = row.xpath(".//td")
        if not ep_num and cols:
            ep_num = _stripped_text(cols[0])
        if not ep_num and not cols:
            # A header row (selector 4 takes every <tr>): no number and not
            # a single data cell. Not an episode, so not a failure either.
            continue
        if not ep_num:
            logger.warning(
                "Could not determine episode number for row %d - treating as a parse failure",
                idx,
            )
            return None

        try:
            ep_num_int = int(str(ep_num))
        except ValueError:
            logger.warning(
                "Non-numeric episode number '%s' in row %d - treating as a parse failure",
                ep_num,
                idx,
            )
            return None

        # Extract titles (German and English where available)
        ger_cell = row.xpath(_XP_TITLE_GER)
        eng_cell = row.xpath(_XP_TITLE_ENG)
        title_ger = _stripped_text(ger_cell[0]) if ger_cell else ""
        title_eng = _stripped_text(eng_cell[0]) if eng_cell else ""

        # Fallback: generic title from <strong> in second column (bs.to style)
        title = ""
        if not title_ger and not title_eng:
            cols = row.xpath(".//td")
            if len(cols) >= 2:
                title_tag = cols[1].xpath(".//strong")
                title = _stripped_text(title_tag[0]) if title_tag else _stripped_text(cols[1])

        # Check if watched — s.to uses 'seen', bs.to uses 'watched'
        row_classes = (row.get("class") or "").split()
        watched = "seen" in row_classes or "watched" in row_classes

        ep = {"number": ep_num_int, "watched": watched}
        if title_ger:
            ep["title_ger"] = title_ger
        if title_eng:
            ep["title_eng"] = title_eng
        if title and not title_ger and not title_eng:
            ep["title"] = title
        episodes.append(ep)

    if not episodes:
        # Rows were present but not one of them yielded an episode.
        return None

    # A season never lists the same episode number twice. If one appears, the
    # row selector matched something it should not have (a nested element, a
    # second table, a redesigned page), which means this list is not a
    # faithful read of the season -- and its watched flags are not either.
    # Verified against every recorded season fixture: none contains a
    # duplicate, so this can only fire on a genuine mis-parse.
    numbers = [ep["number"] for ep in episodes]
    if len(numbers) != len(set(numbers)):
        dupes = sorted({n for n in numbers if numbers.count(n) > 1})
        logger.warning("Duplicate episode numbers %s in season page - treating as a parse failure", dupes)
        return None

    if len(episodes) < episode_like:
        logger.warning(
            "The episode table has %d episode rows but only %d were read - treating as a parse failure",
            episode_like,
            len(episodes),
        )
        return None

    return episodes


def _extract_season_languages(doc) -> list[str]:
    """Return normalized language codes from the .series-language dropdown.

    bs.to shows available audio/subtitle languages at season/page level, not
    per-episode. Known data-value codes:
        de  -> german_dub
        des -> german_sub
        en  -> english_dub
        ens -> english_sub
        jp  -> japanese_sub
        ja  -> japanese_sub
    """
    bs_language_map = {
        "de": "german_dub",
        "des": "german_sub",
        "en": "english_dub",
        "ens": "english_sub",
        "jp": "japanese_sub",
        "ja": "japanese_sub",
        "jap": "japanese_sub",
    }
    languages: list[str] = []
    seen: set[str] = set()

    if doc is None:
        return ["no_streams"]

    found = doc.xpath(_XP_LANGUAGE_DROPDOWN)
    if not found:
        # No language dropdown means the season has no streams on bs.to.
        return ["no_streams"]
    dropdown = found[0]

    for option in dropdown.xpath(_XP_LANGUAGE_OPTIONS):
        value = str(option.get("data-value", "")).strip().lower()
        code = bs_language_map.get(value)
        if code and code not in seen:
            seen.add(code)
            languages.append(code)

    if not languages:
        # Dropdown exists but contains no known language option.
        return ["no_streams"]

    return languages


def _extract_season_links(
    doc,
    base_url: str,
) -> list[tuple[str, str]]:
    """Extract season navigation links from a series page.

    Relative 'serie/...' hrefs are resolved against the site root,
    not the current series page, to avoid double paths like
    /serie/X/serie/X/1.
    """
    parsed_base = urlparse(base_url)
    root_url = f"{parsed_base.scheme}://{parsed_base.netloc}"

    links, seen = [], set()
    for a in doc.xpath(_XP_SEASONS_LINKS):
        label = _stripped_text(a)
        href = str(a.get("href", "") or "")
        if not label or not href:
            continue
        href = href.split("?")[0].split("#")[0]
        if href.startswith("http"):
            url = href
        elif href.startswith("serie/"):
            url = f"{root_url}/{href}"
        elif href.startswith("/"):
            url = f"{root_url}{href}"
        else:
            url = urljoin(base_url.rstrip("/") + "/", href)
        key = (label, url)
        if key not in seen:
            seen.add(key)
            links.append((label, url))
    return links


# An episode link names its season: serie/<slug>/2/12345-Episode-Title.
_EPISODE_HREF_RE = re.compile(r"/?serie/[^/]+/(\d+)/\d+-")

# The season a season address names: /serie/<slug>/<n>, with or without a
# language after it (/serie/<slug>/<n>/de).
_SEASON_IN_URL_RE = re.compile(r"/serie/[^/?#]+/(\d+)(?:[/?#]|$)")


_SERIES_IN_URL_RE = re.compile(r"/serie/([^/?#]+)")


def _series_in_url(url: str) -> str | None:
    """The series an address names, by its slug case-blind, or None if it names none."""
    m = _SERIES_IN_URL_RE.search(url or "")
    return m.group(1).casefold() if m else None


def _season_in_url(url: str) -> str | None:
    """The season number a season page's address names, or None if it names none."""
    m = _SEASON_IN_URL_RE.search(url or "")
    return m.group(1) if m else None


def _shown_season(doc, season_links: list[tuple[str, str]]) -> int | None:
    """Which of `season_links` the series page's own episode table is, by index; None if unsure.

    The series page embeds one season's full episode table. Which one is read
    off the page's episode links, never assumed to be the first: 47 of 300
    random series list season 0 first while the page shows season 1 (#4).
    Every episode link on the page has to name the same season -- they did on
    all 300 -- and exactly one season link has to point at it. Anything else
    is None, and the caller fetches every season as it always did.
    """
    shown = {m.group(1) for href in doc.xpath(_XP_ANY_HREF) if (m := _EPISODE_HREF_RE.match(str(href)))}
    if len(shown) != 1:
        return None
    season = re.compile(rf"/serie/[^/]+/{shown.pop()}(?:/|$)")
    hits = [i for i, (_label, url) in enumerate(season_links) if season.search(url)]
    return hits[0] if len(hits) == 1 else None


def _heading_text(el) -> str:
    """Return the flattened, normalized text of a heading element.

    Uses a separator-joined flatten so inline sub-elements (e.g. "Harry
    Potter<small>Specials</small>") don't glue themselves to the main text.
    Does not mutate the parse tree -- safe to call on a tree shared with
    other extractors.

    Tests `el is None` rather than `not el`: an lxml element with no child
    elements is falsy, so a plain <h2>Title</h2> -- the overwhelmingly common
    case -- would take the empty branch and drop every title on the site.
    """
    if el is None:
        return ""
    text = " ".join(_spaced_text(el).split())
    text = re.sub(r"\s*(?:Staffel|Season|St\.?)\s*\d+.*$", "", text, flags=re.IGNORECASE)
    text = re.sub(r"\s*Specials\s*$", "", text, flags=re.IGNORECASE)
    return text.strip()


def _extract_title(doc) -> str | None:
    """Extract series title from the page.

    Tries site-specific heading(s) first, then falls back to generic headings.
    Strips trailing 'Staffel N' / 'Specials' suffixes and ensures inline tags
    like <small> do not glue themselves to the main title.
    """
    # bs.to preferred heading: "Title <small>Staffel N</small>"
    for tag in ("h2",):
        text = _heading_text(_first(doc, f".//{tag}"))
        if text:
            return text

    # Fallback headings
    for tag in ("h1",):
        text = _heading_text(_first(doc, f".//{tag}"))
        if text:
            return text
    return None


def _count_seasons_from_html(doc) -> int:
    """Return number of distinct seasons found on a bs.to series page."""
    season_links = doc.xpath(_XP_SEASONS_LI_LINKS)
    if not season_links:
        # Fallback: look for staffel-N links anywhere in the page.
        season_links = doc.xpath(_XP_STAFFEL_HREF)
    labels = set()
    for a in season_links:
        href = str(a.get("href", "") or "")
        # Match both absolute (/staffel-N) and relative (staffel-N) paths.
        m = re.search(r"(?:^|/)staffel-(\d+)", href, re.IGNORECASE)
        if m:
            labels.add(int(m.group(1)))
            continue
        # Only use link text when it explicitly looks like a season label.
        text = _stripped_text(a)
        m = re.search(r"(?:staffel|season|st\.?)\s*(\d+)", text, re.IGNORECASE)
        if m:
            labels.add(int(m.group(1)))
    return len(labels)


# -- Exception -------------------------------------------------------


class ScrapingPausedError(Exception):
    """Raised when a pause file is detected during scraping."""


class CheckpointUnreadableError(Exception):
    """The run was to resume a checkpoint that is there but cannot be read."""


class SiteRequestError(RuntimeError):
    """The site could not be reached, or answered with a server error.

    An outage, not a bug: run() lets it through without logging a traceback,
    and main.py reports it as a network error.
    """


class _AsyncGetClient(Protocol):
    """Subset of httpx.AsyncClient that only needs GET."""

    async def get(self, *args: Any, **kwargs: Any) -> httpx.Response: ...


class _AsyncClient(_AsyncGetClient, Protocol):
    """Subset of httpx.AsyncClient used by login and account helpers."""

    async def post(self, *args: Any, **kwargs: Any) -> httpx.Response: ...
    async def aclose(self) -> None: ...


# -- BsToScraper (httpx) ---------------------------------------------


class BsToScraper:  # pylint: disable=too-many-instance-attributes
    """BS.TO series scraper powered by httpx."""

    def __init__(self):
        self.series_data: list[dict] = []
        self.all_discovered_series: list[dict] | None = None
        self.completed_links: set[str] = set()
        # The completed links whose series ended in an error; see finished_links.
        self._errored_links: set[str] = set()
        self.failed_links: list[dict] = []
        self.attempted_urls: set[str] = set()

        self.checkpoint_file = os.path.join(
            DATA_DIR,
            ".scrape_checkpoint.json",
        )
        self.failed_file = os.path.join(
            DATA_DIR,
            ".failed_series.json",
        )
        self.ignore_file = os.path.join(
            DATA_DIR,
            ".ignored_series.json",
        )
        self.pause_file = os.path.join(
            DATA_DIR,
            ".pause_scraping",
        )

        self._checkpoint_mode: str | None = None
        # False for a run that must leave the checkpoint files alone -- a
        # single-series add, a rescrape started from the post-save prompts. Such
        # runs have nothing worth resuming, and the checkpoint on disk belongs
        # to whichever paused run the user may still want to resume; see run().
        self.checkpointing = True
        # Whether this run's last full save reached the disk, and whether any
        # usable checkpoint is there; see resumable and earlier_checkpoint.
        self._checkpoint_saved = False
        self._checkpoint_on_disk = False
        # load_checkpoint found a file and could not read it.
        self._checkpoint_unreadable = False
        # How many leading entries of the run's results are on disk, in the
        # checkpoint or its journal, or handed to a save; see _checkpoint_snapshot.
        self._journaled = 0
        # How many of those have really arrived there: a snapshot counts its
        # batch as journaled before a thread has written it.
        self._journal_committed = 0
        self._use_parallel: bool = True
        self._lock = threading.Lock()
        # Set when the worker pool's login has failed even after its one
        # retry, so the remaining workers fail fast instead of each logging
        # in again; see _acquire_client.
        self._pool_login_error: Exception | None = None
        self._relogin_count = 0
        # Bumped whenever a worker refreshes or confirms the shared session, so
        # workers that queued behind it reuse that result instead of repeating
        # it. Separate from _relogin_count, which counts only real logins.
        self._session_generation = 0
        # Set once the login cap is spent and the session still reads logged
        # out, so the rest of the run stops re-checking a session known dead.
        self._session_dead = False
        self._last_pause_check = 0.0
        self._pause_cached = False
        self.paused = False
        self.site_url = SITE_URLS[0]
        self._interrupt_requested = False
        self._rate_guard = RateGuard()
        self._progress = ProgressWriter()
        self._shared_client = None
        self._client_users = 0
        # Learned from the first page that proves it is logged in, then
        # required on every season page. Left None until then, so a run that
        # never sees it falls back to the logout-link signal alone rather
        # than failing every series.
        self._account_name = None
        self._client_lock = asyncio.Lock()
        # Connection pool is sized from this, not from NUM_WORKERS directly,
        # so a run that overrides the worker count (a benchmark, a scoped
        # run) gets a pool that matches it. A pool smaller than the actual
        # fan-out silently serialises the requests it cannot carry.
        self.pool_workers = NUM_WORKERS
        # Filled on first lookup; see _index_items.
        self._index_items_cache: list | None = None
        self._profiler = PhaseProfiler(os.getenv("BS_PROFILE", "") == "1")

    # -- Static / class methods --------------------------------------

    @staticmethod
    def get_checkpoint_mode(data_dir):
        """Read the checkpoint mode from disk, or None."""
        cp_file = os.path.join(
            data_dir,
            ".scrape_checkpoint.json",
        )
        try:
            completed, _results, mode, _results_in_file = _read_checkpoint(cp_file)
        except FileNotFoundError:
            return None
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error("Could not read the checkpoint %s: %s", cp_file, error_text(exc), extra=term.FILE_ONLY)
            return UNREADABLE_CHECKPOINT
        # Without a completed link there is nothing to resume, so the
        # menu must not offer it; load_checkpoint says no to it too.
        return (mode or UNKNOWN_CHECKPOINT_MODE) if completed else None

    @staticmethod
    def discard_checkpoint(data_dir):
        """Delete a checkpoint and its journal -- the menu's "start fresh" answer.

        The two belong together: a journal left behind would hand a later
        resume the results of a run the user chose to throw away.
        """
        cp_file = os.path.join(data_dir, ".scrape_checkpoint.json")
        for path in (cp_file, _journal_path(cp_file)):
            with contextlib.suppress(OSError):
                if os.path.exists(path):
                    os.remove(path)

    # -- Checkpoint management ---------------------------------------

    @property
    def checkpoint_journal(self) -> str:
        """The journal that sits beside checkpoint_file; see _write_periodic_checkpoint.

        Derived rather than stored so that pointing checkpoint_file somewhere
        else -- which is how the tests keep away from the real data/ -- moves
        the journal with it.
        """
        return _journal_path(self.checkpoint_file)

    def _discard_journal_locked(self) -> None:
        """Remove the journal. Caller holds self._lock."""
        with contextlib.suppress(OSError):
            if os.path.exists(self.checkpoint_journal):
                os.remove(self.checkpoint_journal)

    @property
    def finished_links(self) -> set[str]:
        """The links a resume may skip: attempted, and not ended in an error.

        completed_links holds the failed ones too, so that no series is
        scraped twice within one run. In a checkpoint they made a resume skip
        every series an outage had cost and call it done.
        """
        return self.completed_links - self._errored_links

    @property
    def resumable(self) -> bool:
        """True when a resume can pick this run up: its checkpoint is on disk.

        Having finished some series is not enough. A save that failed, on a
        full disk say, is only logged, so the messages that promise a resume
        ask this instead of guessing from what is in memory.
        """
        return self.checkpointing and self._checkpoint_saved

    @property
    def earlier_checkpoint(self) -> bool:
        """True when the last save failed but an older checkpoint survived it.

        A periodic save, or the checkpoint this run was resumed from: the
        failed write leaves that file as it was, so a resume works and
        repeats what came after it.
        """
        return self.checkpointing and self._checkpoint_on_disk and not self._checkpoint_saved

    def _sync_save_checkpoint(self):
        """Synchronous checkpoint writer; thread-safe.

        The whole run's results go into the checkpoint itself, which makes the
        journal redundant, so it is removed once that write has landed. The
        final, pause and error paths save this way; the frequent save during a
        run is _write_periodic_checkpoint.

        A run that keeps no checkpoint (see run()) writes nothing at all, and
        neither does one that has not finished a single series: a login that
        failed used to leave an empty checkpoint, which the menu offered
        to resume and load_checkpoint then reported as not found.
        """
        with self._lock:
            finished = self.finished_links & _result_links(self.series_data)
            if not self.checkpointing or not finished:
                return
            payload = {
                "completed_links": list(finished),
                "mode": self._checkpoint_mode,
                "timestamp": time.time(),
                # A failed series is scraped again on a resume, so its error
                # entry must not be loaded beside the new result.
                "series_data": [s for s in self.series_data if not (isinstance(s, dict) and s.get("_error"))],
            }
            try:
                # No backup here (unlike failed/ignore lists): this is the
                # highest-frequency writer -- it can include the full
                # series_data -- and it's precisely the recovery file for
                # an unclean shutdown, so durability (fsync) matters far
                # more than keeping a history of it.
                atomic_write_json(self.checkpoint_file, payload, indent=None, backup=False)
            except Exception as e:
                logger.error("Failed to save checkpoint: %s", error_text(e))
                _log_traceback()
                self._checkpoint_saved = False
                return
            self._checkpoint_saved = True
            self._checkpoint_on_disk = True
            self._discard_journal_locked()
            self._journaled = self._journal_committed = len(self.series_data)

    def save_checkpoint(self):
        """Synchronous entry point for final/pause/error paths."""
        self._sync_save_checkpoint()

    def _checkpoint_snapshot(self, results: list) -> tuple[list, list, int]:
        """What one periodic checkpoint records, taken in one step. Caller holds self._lock.

        The periodic checkpoint used to write completed_links and none of the
        results behind them. Only the final, pause and error paths wrote the
        data, so a run that ended any other way -- the console window closed,
        a crash, a power cut -- left a checkpoint naming hundreds of series as
        done with nothing to show for them. Resuming skipped every one, and
        their results never reached the index. A resumed run's periodic save
        did the same to the data its paused predecessor had saved.

        Now the results since the last save travel with the links and are
        journaled first (_write_periodic_checkpoint), and a link is recorded
        only once its outcome is on disk. A series that failed is left out: its
        failure lives only in memory until the run ends, so after a crash it is
        simply tried again instead of being skipped with no trace on the failed
        list. The same goes for a series without episodes, which is on that list
        too. A full save may keep that one: the failed list is written with it.

        Returns (links, new_results, start), where start is how many results
        earlier saves had taken, so a failed write can hand the batch back.
        """
        start = self._journaled
        new_results = list(results[start:])
        self._journaled = len(results)
        failed = {entry.get("link") for entry in self.failed_links if isinstance(entry, dict)}
        links = [link for link in self.completed_links if link not in failed]
        return links, new_results, start

    def _write_periodic_checkpoint(self, links: list, new_results: list, start: int) -> None:
        """Journal this batch's results, then record its links. Runs in a thread.

        Appending is what keeps this cheap enough to do every CHECKPOINT_EVERY
        series. Writing the whole run's results each time would serialise a
        list that grows to the size of the index, under the GIL, on the core
        the run is already bound by; the journal writes only this batch.

        The order is the guarantee: the results are fsynced before the
        checkpoint names their links, so a crash between the two leaves results
        nobody points at (dropped on load) rather than links with nothing
        behind them.
        """
        with self._lock:
            # A second Ctrl+C can leave this thread behind the run's last save,
            # which holds everything already and must not be replaced by less.
            if not self.checkpointing or self._checkpoint_saved:
                return
            if start > self._journal_committed:
                # The threads run in any order, and an append can fail: a batch
                # before this one is not on disk. Its links must not be named
                # yet; the next snapshot takes both batches again.
                self._journaled = min(self._journaled, self._journal_committed)
                return
            if new_results and start + len(new_results) <= self._journal_committed:
                # A later snapshot took these results again and is on disk
                # already; its checkpoint names more links than this one would.
                return
            if new_results:
                try:
                    _append_journal(self.checkpoint_journal, new_results)
                except OSError as e:
                    logger.error("Failed to save checkpoint journal: %s", error_text(e))
                    _log_traceback()
                    # Not on disk, so not done: the next snapshot takes them again.
                    self._journaled = min(self._journaled, start)
                    return
                self._journal_committed = max(self._journal_committed, start + len(new_results))
            if not links:
                # Every series so far failed; they are tried again after a
                # crash, so there is nothing a checkpoint could record.
                return
            payload = {
                "completed_links": links,
                "mode": self._checkpoint_mode,
                "timestamp": time.time(),
            }
            try:
                atomic_write_json(self.checkpoint_file, payload, indent=None, backup=False)
            except Exception as e:
                logger.error("Failed to save checkpoint: %s", error_text(e))
                _log_traceback()
                return
            self._checkpoint_on_disk = True

    async def asave_periodic_checkpoint(self, links: list, new_results: list, start: int) -> None:
        """Offload the periodic checkpoint to a thread so the event loop stays free."""
        with self._profiler.phase("checkpoint"):
            await asyncio.to_thread(self._write_periodic_checkpoint, links, new_results, start)

    def load_checkpoint(self) -> bool:
        with self._lock:
            try:
                self.completed_links, self.series_data, mode, results_in_file = _read_checkpoint(self.checkpoint_file)
                # A file without a run type takes the one of the run that resumes it.
                self._checkpoint_mode = mode or self._checkpoint_mode
                # Results that came out of the checkpoint file itself exist
                # nowhere else, and the next periodic save rewrites that file
                # without them -- so they are journaled again first. Results
                # read from the journal are already there.
                self._journaled = 0 if results_in_file else len(self.series_data)
                self._journal_committed = self._journaled
                self._checkpoint_saved = False
                self._checkpoint_on_disk = bool(self.completed_links)
                return self._checkpoint_on_disk
            except FileNotFoundError:
                return False
            except Exception as e:
                logger.error("Failed to load checkpoint: %s", error_text(e), extra=term.FILE_ONLY)
                self._checkpoint_unreadable = True
                return False

    def clear_checkpoint(self):
        """Remove the checkpoint and its journal. A no-op for a run that keeps none.

        main.py clears the checkpoint after every run that was not paused, and
        that includes the runs that never wrote one: a single-series add, the
        rescrapes offered after a save. Clearing there deleted the checkpoint
        of a paused run the user still meant to resume.
        """
        with self._lock:
            if not self.checkpointing:
                return
            self._checkpoint_on_disk = False
            self._checkpoint_saved = False
            try:
                os.remove(self.checkpoint_file)
            except FileNotFoundError:
                pass
            except OSError:
                # Locked, say: it is still there, and so is the journal that may
                # hold its results. The menu offers it again if they are enough.
                with contextlib.suppress(Exception):
                    self._checkpoint_on_disk = bool(_read_checkpoint(self.checkpoint_file)[0])
                return
            self._discard_journal_locked()

    # -- Failed series management ------------------------------------

    def _write_failed_entries(self, entries: list):
        """Write entries to the failed-series file, or remove it if empty.

        Caller must hold self._lock.
        """
        if not entries:
            try:
                if os.path.exists(self.failed_file):
                    os.remove(self.failed_file)
            except OSError:
                pass
            return
        try:
            atomic_write_json(self.failed_file, entries, backup=False)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.error(
                "The failed list could not be saved, so a retry will miss failures of this run: %s", error_text(exc)
            )
            _log_traceback()

    def save_failed_series(self):
        """Merge this run's failures into the persisted failed-series file.

        Only ever adds entries -- never removes ones for series outside this
        run's scope. Used for partial/interrupted runs (pause, Ctrl+C) where
        we don't know the full set of series this run touched.
        """
        with self._lock:
            ignored_urls = {s.get("url") for s in self.load_ignored_series()}
            existing = []
            try:
                if os.path.exists(self.failed_file):
                    with open(
                        self.failed_file,
                        encoding="utf-8",
                    ) as f:
                        existing = json.load(f)
            except Exception:  # pylint: disable=broad-exception-caught
                pass
            # Drop any entries already on the ignore list
            existing = [e for e in existing if isinstance(e, dict) and e.get("url") not in ignored_urls]
            seen = {e.get("url") for e in existing if isinstance(e, dict)}
            for entry in self.failed_links:
                if isinstance(entry, dict) and entry.get("url") not in seen and entry.get("url") not in ignored_urls:
                    existing.append(entry)
                    seen.add(entry.get("url"))
            self._write_failed_entries(existing)

    def reconcile_failed_series(self):
        """Reconcile the persisted failed-series file with this run's outcome.

        Drops entries for URLs this run actually attempted (they either
        succeeded, in which case they no longer belong on the list, or
        failed again, in which case they get re-added from failed_links
        below) and leaves every other entry untouched. This matters for
        scoped runs (single URL, a specific url_list, retry-only) that
        cover a small subset of series -- e.g. the "vanished/critical
        series" integrity rescrape used to call the old replace-on-empty
        logic, which wiped out an unrelated full scrape's entire failed
        list just because its own handful of URLs all succeeded.
        """
        with self._lock:
            ignored_urls = {s.get("url") for s in self.load_ignored_series()}
            existing = []
            try:
                if os.path.exists(self.failed_file):
                    with open(
                        self.failed_file,
                        encoding="utf-8",
                    ) as f:
                        existing = json.load(f)
            except Exception:  # pylint: disable=broad-exception-caught
                pass
            kept = [
                e
                for e in existing
                if isinstance(e, dict) and e.get("url") not in self.attempted_urls and e.get("url") not in ignored_urls
            ]
            seen = {e.get("url") for e in kept}
            for entry in self.failed_links:
                if isinstance(entry, dict) and entry.get("url") not in seen and entry.get("url") not in ignored_urls:
                    kept.append(entry)
                    seen.add(entry.get("url"))
            self._write_failed_entries(kept)

    def load_failed_series(self) -> list:
        """Load previously failed series from disk."""
        with self._lock:
            try:
                if os.path.exists(self.failed_file):
                    with open(
                        self.failed_file,
                        encoding="utf-8",
                    ) as f:
                        data = json.load(f)
                    if isinstance(data, list):
                        return data
            except Exception:  # pylint: disable=broad-exception-caught
                pass
            return []

    # -- Ignore list management --------------------------------------

    def load_ignored_series(self) -> list[dict]:
        """Load the ignore list from disk."""
        try:
            if os.path.exists(self.ignore_file):
                with open(
                    self.ignore_file,
                    encoding="utf-8",
                ) as f:
                    data = json.load(f)
                if isinstance(data, list):
                    return data
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        return []

    def get_ignored_slugs(self) -> set[str]:
        """Return set of slugs from the ignore list."""
        return slug_keys(self.get_series_slug_from_url(s.get("url", "")) for s in self.load_ignored_series())

    async def _revalidate_ignored_series(
        self,
        client: _AsyncClient,
    ):
        """Re-check ignored series to see if still empty/404.

        Notification-only — does not auto-remove entries.
        Prints a warning for any series that now appears to
        have content so the user can manually remove it from
        .ignored_series.json.
        """
        ignored = self.load_ignored_series()
        if not ignored:
            return

        print(f"\u2192 Re-checking {len(ignored)} ignored series...")
        now_available = 0
        still_empty = 0

        for entry in ignored:
            url = entry.get("url", "")
            title = entry.get("title", url.split("/")[-1])
            try:
                resp = await client.get(
                    url,
                    follow_redirects=True,
                )
                doc = make_doc(resp.text)
                error_code = _check_error_page(doc) if doc is not None else "unparseable"
                if error_code:
                    still_empty += 1
                    print(f"  \u2713 {title}: still empty ({error_code} \u2014 ignored)")
                else:
                    has_seasons = _first(doc, _XP_SEASONS_LINKS)
                    if has_seasons:
                        now_available += 1
                        print(f"  \u26a0 {title}: now available! Consider removing from .ignored_series.json")
                    else:
                        still_empty += 1
                        print(f"  \u2713 {title}: still empty (no seasons \u2014 ignored)")
            except httpx.HTTPError as exc:
                still_empty += 1
                print(f"  \u2713 {title}: still unreachable ({error_text(exc)} \u2014 ignored)")

        print(f"\u2192 Re-checked {len(ignored)} ignored: {now_available} now available, {still_empty} still empty")

    def _check_ignored_vs_catalog(self, all_series: list[dict]):
        """Compare ignored series against the fetched catalog.

        Notification-only — prints which ignored series have
        disappeared from the catalog so the user can clean up
        .ignored_series.json manually.
        """
        ignored = self.load_ignored_series()
        if not ignored:
            return

        catalog_slugs = slug_keys(self.get_series_slug_from_url(s.get("link", "")) for s in all_series)

        in_catalog = []
        disappeared = []
        for entry in ignored:
            slug = slug_key(
                self.get_series_slug_from_url(
                    entry.get("url", ""),
                )
            )
            title = entry.get("title", slug)
            if slug in catalog_slugs:
                in_catalog.append(title)
            else:
                disappeared.append(title)

        if disappeared:
            print(
                f"\n\u26a0 {len(disappeared)} ignored "
                "series no longer in catalog "
                "\u2014 consider removing from "
                ".ignored_series.json:"
            )
            for t in disappeared:
                print(f"  \u2715 {t}")
        if in_catalog:
            print(f"\u2139 {len(in_catalog)} ignored series still listed in catalog (skipped)")
        print()

    # -- URL helpers -------------------------------------------------

    @staticmethod
    def get_series_slug_from_url(url):
        """Extract the series slug from a URL path."""
        try:
            path = urlparse(url).path if url.startswith("http") else url
            parts = path.split("/")
            if "serie" in parts:
                idx = parts.index("serie")
                if idx + 1 < len(parts) and parts[idx + 1]:
                    return parts[idx + 1]
            return "unknown"
        except Exception:  # pylint: disable=broad-exception-caught
            return "unknown"

    def normalize_to_series_url(self, url):
        """Normalize a URL to the canonical series URL on the active site.

        If an absolute URL is given, its domain is swapped to the currently
        active host (self.site_url) so that dead primary domains still work
        when a fallback host has been selected.
        """
        if not url:
            return url
        url = url.split("?")[0].split("#")[0]
        m = _SERIE_PATH_RE.search(url)
        if m:
            path = m.group(1)
            return f"{self.site_url}{path}"
        return url

    # -- Pause detection ---------------------------------------------

    def _check_pause(self):
        """Check whether a pause file exists (cached 5s)."""
        now = time.time()
        if now - self._last_pause_check < 5:
            return self._pause_cached
        self._last_pause_check = now
        self._pause_cached = os.path.exists(self.pause_file)
        return self._pause_cached

    def _check_interrupt_flag(self):
        """Return True if an interrupt has been requested (Ctrl+C)."""
        return getattr(self, "_interrupt_requested", False)

    def _clear_pause_file(self):
        """Remove the pause file if present."""
        try:
            if os.path.exists(self.pause_file):
                os.remove(self.pause_file)
        except OSError:
            pass

    def _create_pause_file(self):
        """Create the pause file so workers raise ScrapingPaused."""
        try:
            with open(self.pause_file, "w", encoding="utf-8") as f:
                f.write("PAUSE")
        except OSError:
            pass

    # -- Index helpers (for new_only mode) ---------------------------

    def _confirm_catalogue_size(self, all_series) -> bool:
        """Warn when a fetched catalogue looks too short to be genuine, and ask.

        A truncated or degraded catalogue response still parses cleanly, so a
        short list is indistinguishable from a site that really did lose
        series -- except by size. Every indexed entry missing from it is later
        read at its own page and, unless that page opens, listed as gone on the
        save's site-changes screen, where one y removes them all -- so a bad
        fetch can put thousands of good entries in front of that y.

        This only reports and asks; the user decides whether to go on. It is
        deliberately not an automatic abort: a site genuinely shrinking is a
        real thing, and only the user can tell the two apart.
        """
        try:
            indexed = len(self.load_existing_slugs())
        except Exception:
            return True
        fetched = len(all_series)
        if indexed < _CATALOGUE_MIN_INDEX or fetched >= indexed * _CATALOGUE_WARN_RATIO:
            return True

        missing = indexed - fetched
        pct = (fetched / indexed * 100) if indexed else 0.0
        print("\n" + "!" * 70)
        print("  [WARN] The fetched catalogue looks unusually small.")
        print(f"    indexed series : {indexed:,}")
        print(f"    fetched now    : {fetched:,}  ({pct:.1f}% of the index)")
        print(f"    would be flagged as vanished: up to {missing:,}")
        print("  A truncated or partial response looks exactly like this.")
        print("  Continuing is fine if the site really did shrink.")
        print("!" * 70)
        logger.warning(
            "Catalogue smaller than index: fetched %d vs indexed %d (%.1f%%)",
            fetched,
            indexed,
            pct,
        )
        if not term.confirm("\nContinue with this scrape anyway? (y/n): "):
            print("  -> Scrape cancelled. The index was not touched.")
            logger.info("User cancelled scrape after short-catalogue warning.")
            return False
        return True

    def _index_items(self) -> list:
        """Every entry in the index, parsed at most once per run.

        Five lookups each opened and parsed the index file for themselves, so
        a new-only run parsed the whole index four times before fetching
        anything -- and the same three lines of open/parse/normalise were
        copied into all five.

        Caching is safe because nothing in this module writes the index: the
        save goes through IndexManager after run() returns, and main.py builds
        a fresh scraper for every action, so the cache never outlives the run
        that filled it.

        Never raises. A missing or unreadable index yields an empty list,
        which is what each caller's own guard produced before.

        The list is shared between callers, so treat it as read-only. Every
        lookup here only reads; mutating it would now be visible to the rest.
        """
        if self._index_items_cache is None:
            items: list = []
            try:
                if os.path.exists(SERIES_INDEX_FILE):
                    with open(SERIES_INDEX_FILE, encoding="utf-8") as f:
                        data = json.load(f)
                    items = data if isinstance(data, list) else list(data.values())
            except Exception:  # pylint: disable=broad-exception-caught
                logger.warning("Could not read the index for lookups", exc_info=True)
                items = []
            self._index_items_cache = items
        return self._index_items_cache

    def load_existing_slugs(self) -> set[str]:
        """Load slugs of all series already in the index."""
        existing = set()
        try:
            if os.path.exists(SERIES_INDEX_FILE):
                items = self._index_items()
                for item in items:
                    url = item.get("url", "") or item.get("link", "")
                    if url:
                        existing.add(slug_key(self.get_series_slug_from_url(url)))
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        existing.discard("unknown")
        existing.discard(None)
        return existing

    # -- Async internals ---------------------------------------------

    async def _login_client(
        self,
        client: _AsyncClient,
        verify: bool = True,
    ) -> None:
        """Log in an existing httpx client to bs.to.

        verify: fetch a known-good page afterwards and confirm the session
            really is logged in. Callers that immediately fetch the catalogue
            pass False: _get_all_series applies the same _is_logged_in check
            to the same response, so verifying here only downloads the page a
            second time to reach the same verdict.

        Every failure is a RuntimeError, and `client` is never closed here.
        The client may be the session every worker shares -- a re-login after
        a mid-run expiry passes it in -- and closing it on a failed check made
        every remaining series in the run fail with "client has been closed".
        Whoever created the client closes it.
        """
        site_url = self.site_url
        login_url = _login_url(site_url)
        try:
            resp = await client.get(login_url)
        except httpx.HTTPError as exc:
            raise SiteRequestError(f"Login page fetch failed: {error_text(exc)}") from exc
        if _is_outage_status(resp.status_code):
            raise SiteRequestError(f"Login page returned status {resp.status_code}")
        doc = make_doc(resp.text)
        token_input = _first(doc, ".//input[@name='security_token']") if doc is not None else None
        token = token_input.get("value", "") if token_input is not None else ""
        if not token:
            logger.warning("CSRF security_token not found on login page")

        try:
            login_resp = await client.post(
                login_url,
                data={
                    "login[user]": USERNAME,
                    "login[pass]": PASSWORD,
                    "security_token": token,
                },
                follow_redirects=True,
            )
        except httpx.HTTPError as exc:
            raise SiteRequestError(f"Login submission failed: {error_text(exc)}") from exc
        if _is_outage_status(login_resp.status_code):
            raise SiteRequestError(f"Login submission returned status {login_resp.status_code}")

        # Verify on a non-login page instead of trusting the login response.
        if not verify:
            return
        series_list_url = _series_list_url(site_url)
        try:
            # Through _get: a single 5xx on this page used to fail the login
            # outright, and mid-run that is exactly when the site is having a
            # bad moment.
            verify_resp = await self._get(client, series_list_url)
        except httpx.HTTPError as exc:
            raise SiteRequestError(f"Login could not be checked: {error_text(exc)}") from exc
        verify_doc = make_doc(verify_resp.text)
        if verify_doc is None or not _is_logged_in(verify_doc):
            raise RuntimeError("Login failed \u2014 check credentials")

    async def _create_logged_in_client(
        self,
        verify: bool = True,
    ) -> httpx.AsyncClient:
        """Create an httpx client and log in to bs.to."""
        client = httpx.AsyncClient(
            http2=USE_HTTP2,
            headers={"User-Agent": UA},
            timeout=httpx.Timeout(
                REQUEST_TIMEOUT,
                connect=10.0,
            ),
            follow_redirects=True,
            limits=httpx.Limits(
                # One worker now has up to SEASON_CONCURRENCY season fetches
                # in flight at once, so a 2-connection pool would serialise
                # the fan-out straight back into the queue it was meant to
                # remove. Keepalive matches it so those connections survive
                # between series instead of re-handshaking each time.
                max_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
                max_keepalive_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
            ),
        )
        try:
            await self._login_client(client, verify=verify)
        except BaseException:
            # This client is ours alone until it is returned, so a failed
            # login is ours to close; _login_client never closes one.
            await client.aclose()
            raise
        return client

    async def _get_all_series(
        self,
        client: _AsyncGetClient,
    ) -> list[dict]:
        """Fetch the full series catalogue from bs.to."""
        series_list_url = _series_list_url(self.site_url)
        resp = await self._get(client, series_list_url)
        doc = make_doc(resp.text)
        if doc is None or not _is_logged_in(doc):
            raise RuntimeError("Not logged in \u2014 cannot fetch series catalogue")
        series, seen_slugs = [], set()
        for a in doc.xpath(_XP_ANY_LINK):
            href = str(a.get("href", "") or "")
            if not href.startswith("serie/"):
                continue
            raw = _stripped_text(a)
            if not raw or raw.lower().strip() in _UTILITY_PAGES:
                continue
            slug = href.split("/")[1] if "/" in href else href
            # Two spellings of one slug (case, percent-encoding) are one
            # series; counting both would inflate the catalogue total that the
            # index is cross-checked against.
            if not slug or slug_key(slug) in seen_slugs:
                continue
            seen_slugs.add(slug_key(slug))
            entry = {
                "title": raw,
                "link": f"/{href}",
                "url": f"{self.site_url}/{href}",
            }
            series.append(entry)
        return series

    async def _get(self, client, url, **kwargs):
        """GET a page, retrying only what is worth retrying.

        Before this existed a single dropped connection or one 502 failed the
        entire series: it went straight onto the failed list and its data was
        whatever the index already held until someone ran the retry menu by
        hand. Recovering in place is both faster than a second pass and more
        accurate than leaving the series stale, and it is what makes running
        more workers safe -- the pool now reacts to push-back instead of
        ignoring it.

        Raises the last httpx error if every attempt fails, so callers keep
        their existing error handling.
        """
        kwargs.setdefault("follow_redirects", True)
        delay = _BACKOFF_BASE
        last_exc: Exception | None = None
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self._rate_guard.wait()
            try:
                with self._profiler.phase("network"):
                    resp = await client.get(url, **kwargs)
            except httpx.HTTPError as exc:
                last_exc = exc
            else:
                if not _is_outage_status(resp.status_code):
                    self._rate_guard.reward()
                    return resp
                if resp.status_code in (429, 503):
                    self._rate_guard.penalise(_retry_after_seconds(resp))
                else:
                    self._rate_guard.note_server_error()
                last_exc = httpx.HTTPStatusError(
                    f"HTTP {resp.status_code}",
                    request=resp.request,
                    response=resp,
                )
            if attempt < _MAX_ATTEMPTS:
                logger.debug("Retrying %s (attempt %d/%d): %s", url, attempt, _MAX_ATTEMPTS, error_text(last_exc))
                await asyncio.sleep(delay)
                delay *= 2
        assert last_exc is not None
        raise last_exc

    async def _fetch_season_pages(self, client, season_links):
        """Fetch every season page of one series at once, in order.

        Season pages are independent GETs, but they used to be fetched one
        after another, so a series cost one round trip per season and its
        recorded scrape time scaled straight off the season count (on s.to:
        1 season 1.2s, 3 seasons 2.3s, 5 seasons 3.4s, 10 seasons 6.3s).
        Nothing in the parsing depends on the order they arrive in, only on
        the order they are *processed* in, which the caller still controls.

        The semaphore stops a 57-season series from opening 57 sockets at
        once. Results come back positionally aligned with `season_links`, a
        failed fetch as the exception object, so the caller keeps its
        original first-failure-wins behaviour exactly.
        """
        sem = asyncio.Semaphore(SEASON_CONCURRENCY)

        async def fetch(url):
            async with sem:
                resp = await self._get(client, url)
                return resp.text

        return await asyncio.gather(
            *(fetch(url) for _, url in season_links),
            return_exceptions=True,
        )

    async def _scrape_one_series(
        self,
        client: _AsyncGetClient,
        info: dict,
        *,
        reuse_series_page: bool = True,
    ) -> dict:  # pylint: disable=too-many-locals,too-many-return-statements
        """Scrape a single series and return its data.

        reuse_series_page=False fetches every season from its own page, the
        one the series page embeds included (see _read_season_pages). The
        save's second read (read_again) uses it, so that read takes another
        path to the same data than the first one did.
        """
        t_start = time.perf_counter()
        url = info.get("scrape_url", info["url"])
        try:
            resp = await self._get(client, url)
        except httpx.HTTPError as exc:
            return self._error_result(info, error_text(exc))

        # One tree per series page, read several ways below. This parse used
        # to be a BeautifulSoup build and was the largest unmeasured cost in a
        # run: the profiler wrapped the network and the season parse but not
        # this, so it never showed up. It is ~3ms here against ~16ms as a
        # soup, once per series, on the event loop that every concurrent
        # fetch shares.
        with self._profiler.phase("parse_series"):
            doc = make_doc(resp.text)
        if doc is None:
            return self._error_result(info, "series page was not markup")

        error_code = _check_error_page(doc)
        if error_code:
            reason = f"{error_code} server error" if error_code in _SERVER_ERROR_CODES else f"{error_code} error page"
            logger.warning(
                "Error page detected for %s: %s",
                url,
                error_code,
            )
            return self._error_result(info, reason)

        if not _is_logged_in(doc):
            # Read it once more, after a short pause and without logging in,
            # before blaming the session: see _reread_page.
            reread = await self._reread_page(client, url)
            if reread is not None and _is_logged_in(reread):
                doc = reread
        if not _is_logged_in(doc):
            # One shared session serves the whole run, so an expiry here would
            # otherwise fail every remaining series. Re-login once and retry
            # this page; only give up if the second look is still logged out.
            try:
                logged_back_in = await self._relogin_shared_client(client)
            except SiteRequestError as exc:
                return self._error_result(info, error_text(exc))
            if logged_back_in:
                try:
                    resp = await self._get(client, url)
                except httpx.HTTPError as exc:
                    return self._error_result(info, error_text(exc))
                with self._profiler.phase("parse_series"):
                    retry_doc = make_doc(resp.text)
                if retry_doc is not None:
                    doc = retry_doc
            if not _is_logged_in(doc):
                logger.error(
                    "Session expired while scraping %s",
                    url,
                )
                return self._error_result(
                    info,
                    "session expired \u2014 not logged in",
                )

        # The series page is proven logged in by here; use it to learn the
        # account name that the season pages below are checked against.
        self._remember_account_name(doc)

        title = _extract_title(doc) or info["title"]
        if title.lower().strip() in _UTILITY_PAGES:
            return self._error_result(info, "utility page")

        season_links = _extract_season_links(doc, url)
        if not season_links:
            return self._error_result(
                info,
                "no seasons found",
            )

        seasons_data = []
        total_watched, total_eps = 0, 0

        season_pages = await self._read_season_pages(client, doc, season_links, reuse_series_page=reuse_series_page)

        # A season page that came back logged out yields a full, well-formed
        # episode table with every row unwatched, so it has to be caught here
        # rather than by any later sanity check on the numbers. Re-login and
        # refetch once, exactly as the series page above does; only give up if
        # the second read is still anonymous.
        if self._any_season_logged_out(season_pages):
            season_pages = await self._reread_anonymous_seasons(client, season_links, season_pages)
        if self._any_season_logged_out(season_pages):
            try:
                logged_back_in = await self._relogin_shared_client(client)
            except SiteRequestError as exc:
                return self._error_result(info, error_text(exc))
            if logged_back_in:
                season_pages = self._parse_season_pages(await self._fetch_season_pages(client, season_links))
            if self._any_season_logged_out(season_pages):
                logger.error("Season pages served logged out for %s", url)
                return self._error_result(info, "season page not logged in")

        for (label, season_url), page in zip(season_links, season_pages, strict=True):
            if isinstance(page, BaseException):
                return self._error_result(
                    info,
                    f"season {label} fetch failed: {error_text(page)}",
                )
            logged_in, episodes, season_languages = page
            if episodes is not None and not logged_in:
                # Belt and braces: _any_season_logged_out screened these same
                # results, so this only fires if that screen is ever changed.
                return self._error_result(info, f"season {label}: not logged in")
            if episodes is None:
                # None means the page had no episode table at all, or had
                # rows that none parsed -- a scrape failure. An empty list
                # is different: the table is there and genuinely empty, and
                # that gets stored as 0 like before.
                return self._error_result(
                    info,
                    f"season {label}: episode table missing or unparseable",
                )
            watched_count = sum(1 for ep in episodes if ep["watched"])
            total_count = len(episodes)
            season_entry = {
                "season": label,
                "url": season_url,
                "episodes": episodes,
                "watched_episodes": watched_count,
                "total_episodes": total_count,
            }
            if season_languages:
                season_entry["languages"] = season_languages
            seasons_data.append(season_entry)
            total_watched += watched_count
            total_eps += total_count

        scrape_url = info.get("scrape_url", info["url"])
        result = {
            "title": title,
            "link": info["link"],
            "url": scrape_url,
            "total_seasons": len(seasons_data),
            "total_episodes": total_eps,
            "watched_episodes": total_watched,
            "unwatched_episodes": max(
                0,
                total_eps - total_watched,
            ),
            "seasons": seasons_data,
            "scrape_duration_seconds": time.perf_counter() - t_start,
        }
        return result

    @staticmethod
    def _error_result(info: dict, reason: str) -> dict:
        """Build a standardised error result dict."""
        return {
            "title": info.get("title", ""),
            "link": info.get("link", ""),
            "url": info.get("url", ""),
            "total_seasons": 0,
            "total_episodes": 0,
            "watched_episodes": 0,
            "unwatched_episodes": 0,
            "seasons": [],
            "_error": True,
            "_error_reason": reason,
        }

    # -- Worker ------------------------------------------------------

    def _remember_account_name(self, doc) -> None:
        """Learn the account name from a page already proven to be logged in.

        The series page is checked for the logout marker before this runs, so
        whatever name it carries is this session's. Learning it at runtime
        keeps the account out of the config and the source, and means the
        check follows a rename on its own.
        """
        if self._account_name is None:
            name = _account_name_from_doc(doc)
            if name:
                self._account_name = name
                logger.debug("Account name for season-page checks: %s", name)

    def _parse_season_pages(self, season_pages) -> list:
        """Parse each fetched season page exactly once.

        Returns, position for position, (logged_in, episodes, languages) for
        a page that was fetched, or the fetch's exception unchanged. One tree
        per page, read three ways: the login marker, the episode rows, and
        bs.to's season-level language dropdown. The logged-out screen and the
        per-season loop both read these results; each used to parse every
        page itself, which doubled the parse cost for no information. A
        refetch after a re-login is parsed afresh by calling this again on the
        new pages.
        """
        parsed = []
        for page in season_pages:
            if isinstance(page, BaseException):
                parsed.append(page)
                continue
            with self._profiler.phase("parse"):
                doc = make_doc(page)
                logged_in, episodes = _parse_season_doc(doc, self._account_name)
                parsed.append((logged_in, episodes, _extract_season_languages(doc)))
        return parsed

    async def _read_season_pages(self, client, doc, season_links, *, reuse_series_page: bool = True) -> list:
        """Every season, parsed as _parse_season_pages does, reading one of them off the series page.

        The series page already carries one season's full episode table and
        its language dropdown. Live, on 300 random series (#4), both were
        identical to that season's own page, episode for episode including the
        watched flags, 300 times out of 300, and fetching that season again
        cost one of the 3.00 requests a series took. Only the other seasons
        are fetched now.

        The reused table passes the same login check as any season page, and
        goes back in its own position, so the logged-out screen and the
        first-failure-wins loop see the list they always did. Anything short
        of that -- no clear season (_shown_season), no table, an empty one, or
        a table that fails the check -- fetches every season as before. A
        re-login refetches all of them, this one included.
        reuse_series_page=False fetches every season, always.
        """
        shown = _shown_season(doc, season_links) if reuse_series_page else None
        if shown is not None:
            with self._profiler.phase("parse"):
                logged_in, episodes = _parse_season_doc(doc, self._account_name)
            if logged_in and episodes:
                reused = (logged_in, episodes, _extract_season_languages(doc))
                others = season_links[:shown] + season_links[shown + 1 :]
                fetched = self._parse_season_pages(await self._fetch_season_pages(client, others))
                return [*fetched[:shown], reused, *fetched[shown:]]
        return self._parse_season_pages(await self._fetch_season_pages(client, season_links))

    async def _reread_page(self, client, url):
        """Fetch `url` once more after a short jittered pause; its tree, or None.

        Under load a site can render a page anonymous for an instant while the
        session itself stays valid. Captured on bs.to (#4): 25 of 24,975 pages,
        in bursts at single instants, each a normal 200 of the right page with
        the login form instead of the logout link -- and 21,470 logged-in pages
        after the first, with no re-login at all. Treating every such page as
        an expired session cost a real login POST per page and, once
        _MAX_RELOGINS was spent, failed the series outright. A second read is
        the cheap way to tell a flicker from an expiry.

        Never a way around the login check: the caller still uses the result
        only if it carries the logged-in marker, and falls back to the re-login
        path otherwise. None on a transport error, for the same fallback.
        """
        await asyncio.sleep(random.uniform(*_ANON_REREAD_DELAY))
        try:
            resp = await self._get(client, url)
        except httpx.HTTPError:
            return None
        with self._profiler.phase("parse_series"):
            return make_doc(resp.text)

    async def _reread_anonymous_seasons(self, client, season_links, parsed_pages) -> list:
        """Re-read, once and without logging in, only the season pages that came back anonymous.

        The season-page counterpart of _reread_page: a series with one flickered
        page out of fifty refetches that one page, not all fifty. The results
        replace the anonymous ones in place and go through the same logged-out
        screen afterwards, so a page that is still anonymous still leads to the
        re-login path and, failing that, to a failed series -- never to stored
        "unwatched" rows.
        """
        stale = [
            i
            for i, page in enumerate(parsed_pages)
            if not isinstance(page, BaseException) and page[1] is not None and not page[0]
        ]
        if not stale:
            return parsed_pages
        await asyncio.sleep(random.uniform(*_ANON_REREAD_DELAY))
        fresh = self._parse_season_pages(await self._fetch_season_pages(client, [season_links[i] for i in stale]))
        merged = list(parsed_pages)
        for i, page in zip(stale, fresh, strict=True):
            merged[i] = page
        return merged

    @staticmethod
    def _any_season_logged_out(parsed_pages) -> bool:
        """True if any successfully fetched season page came back anonymous.

        Takes _parse_season_pages' results. Exceptions are left alone: a
        failed fetch is already handled per season further down, and reporting
        it as a login problem here would mask the real reason.
        """
        for page in parsed_pages:
            if isinstance(page, BaseException):
                continue
            logged_in, episodes, _languages = page
            if episodes is not None and not logged_in:
                return True
        return False

    async def _session_still_valid(self, client) -> bool:
        """True if the shared session still reads as logged in; False on any doubt.

        Reads the page a login is verified against. A page that cannot be read
        counts as "not valid", so the caller falls back to logging in. One the
        site did not serve says nothing about the session: SiteRequestError.
        """
        try:
            resp = await self._get(client, _series_list_url(self.site_url))
        except httpx.HTTPError as exc:
            raise SiteRequestError(error_text(exc)) from exc
        except Exception:  # pylint: disable=broad-exception-caught
            return False
        doc = make_doc(resp.text)
        return doc is not None and _is_logged_in(doc)

    async def _relogin_shared_client(self, client) -> bool:
        """Log the shared session back in after an expiry, at most once at a time.

        Every worker shares one client, so an expiry mid-run would otherwise
        fail every remaining series. Workers that hit it together must not
        each fire their own login -- that is what made a sibling site start
        refusing logins outright -- so the lock plus the counter means the
        first one re-logs in and the rest simply reuse the result.

        Raises SiteRequestError if the site does not answer: an outage, not an
        expired session.
        """
        async with self._client_lock:
            generation = self._session_generation
        if self._session_dead:
            return False
        async with self._client_lock:
            if self._session_generation != generation:
                return True  # someone else just refreshed or confirmed it
            self._session_generation += 1
            # A page rendered anonymous does not mean the session expired: on
            # bs.to it was a transient flicker every time (#4), and each login
            # POST sent into a live session is exactly the traffic that made a
            # sibling site refuse logins. Check the session on the same page a
            # login is verified against; only a session that really reads as
            # logged out gets a login, and only those count against the cap.
            if await self._session_still_valid(client):
                logger.info("A page came back logged out but the session is still valid; not logging in again")
                return True
            if self._relogin_count >= _MAX_RELOGINS:
                self._session_dead = True
                return False
            self._relogin_count += 1
            try:
                await self._login_client(client)
                logger.warning("Session had expired; logged back in (attempt %d)", self._relogin_count)
                return True
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.error("Re-login after session expiry failed: %s", error_text(exc))
                if isinstance(exc, SiteRequestError):
                    raise
                if not isinstance(exc, RuntimeError):  # a RuntimeError is a rejected login
                    _log_traceback()
                return False

    async def _acquire_client(self):
        """Hand out the single logged-in session that every worker shares.

        Each worker used to build its own session, so an N-worker run meant N
        logins of three requests each, every run. That is pure waste -- and it
        is not harmless: cycling worker counts during a benchmark made
        serienstream.to start refusing logins outright, because the logins,
        not the scraping, were what looked abusive.

        httpx.AsyncClient is built to be driven from many tasks at once and
        owns its connection pool, so one client sized for the whole run serves
        everybody: one login, and keep-alive connections that are reused
        across workers and across series instead of per worker.

        Reference-counted rather than opened and closed by the orchestrators,
        because several entry points spawn workers and each would otherwise
        need the same bookkeeping.

        A failed login raises, for every worker. Each worker used to retry on
        its own and then quietly return, so a pool whose login failed sent two
        logins per worker -- 32 at the default 16, the very storm the shared
        session exists to prevent -- and then finished "successfully" with the
        queue untouched and nothing on the failed list. A resumed run went on
        to merge its old checkpoint, report the scrape complete and delete the
        checkpoint. Now the pool gets one retry, the first failure after it is
        remembered so the other workers raise without logging in again, and
        the error ends the run, which keeps its checkpoint for a later resume.
        """
        async with self._client_lock:
            if self._shared_client is None:
                if self._pool_login_error is not None:
                    kind = SiteRequestError if isinstance(self._pool_login_error, SiteRequestError) else RuntimeError
                    raise kind(f"Login for the worker pool failed: {self._pool_login_error}")
                try:
                    self._shared_client = await self._login_for_pool()
                except RuntimeError as exc:
                    self._pool_login_error = exc
                    raise
            self._client_users += 1
            return self._shared_client

    async def _login_for_pool(self):
        """The pool's session: one login, and one retry a second later if it fails."""
        try:
            return await self._create_logged_in_client()
        except RuntimeError as exc:
            logger.warning("Login for the worker pool failed (%s); retrying once...", exc)
            await asyncio.sleep(1)
            return await self._create_logged_in_client()

    async def _release_client(self) -> None:
        """Drop this worker's claim; close the session once the last one exits."""
        async with self._client_lock:
            self._client_users -= 1
            if self._client_users <= 0 and self._shared_client is not None:
                await self._shared_client.aclose()
                self._shared_client = None
                self._client_users = 0

    async def _worker(  # pylint: disable=too-many-arguments
        self,
        worker_id: int,
        queue: asyncio.Queue,
        results: list,
        progress: dict,
        total: int,
        predicted_rate: float | None = None,
    ):  # pylint: disable=too-many-positional-arguments
        """Process series from the queue using the shared session."""
        # A failed login raises out of here and ends the run; see _acquire_client.
        client = await self._acquire_client()

        try:
            await self._worker_loop(
                worker_id,
                client,
                queue,
                results,
                progress,
                total,
                predicted_rate=predicted_rate,
            )
        finally:
            self._progress.flush()
            await self._release_client()

    async def _worker_loop(  # pylint: disable=too-many-arguments
        self,
        worker_id,
        client,
        queue,
        results,
        progress,
        total,
        predicted_rate: float | None = None,
    ):  # pylint: disable=too-many-positional-arguments
        """Inner loop for a worker — processes queue items."""
        while True:
            if self._check_pause():
                raise ScrapingPausedError("Pause file detected")

            try:
                info = queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            try:
                result = await self._scrape_one_series(
                    client,
                    info,
                )
            except ScrapingPausedError:
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.error(
                    "Worker %d unexpected error on %s: %s",
                    worker_id,
                    info.get("url", "?"),
                    error_text(exc),
                )
                _log_traceback_of_a_bug(exc)
                result = self._error_result(
                    info,
                    f"unexpected error: {error_text(exc)}",
                )

            self._record_worker_result(
                info,
                result,
                results,
            )

            # Keep completed_links, progress, and the checkpoint snapshot
            # consistent under the lock. This prevents a crash window where
            # completed_links is ahead of the saved series_data.
            snapshot = None
            with self._lock:
                link = info.get("link", "")
                if link:
                    self.completed_links.add(link)
                    if result.get("_error"):
                        self._errored_links.add(link)
                if info.get("url"):
                    self.attempted_urls.add(info["url"])

                progress["done"] += 1
                done = progress["done"]
                if done % CHECKPOINT_EVERY == 0 and self.checkpointing:
                    snapshot = self._checkpoint_snapshot(results)

            self._print_progress(
                done,
                total,
                progress,
                result,
                info,
                predicted_rate=predicted_rate,
            )

            if snapshot is not None:
                await self.asave_periodic_checkpoint(*snapshot)
            if self._check_interrupt_flag():
                # Stop consuming more work; remaining tasks finish current item.
                break

    def _record_worker_result(self, info, result, results):
        """Classify result as success or failure."""
        with self._lock:
            if result.get("_error"):
                reason = result.get("_error_reason") or "scrape_error"
                self.failed_links.append(
                    {
                        "url": info["url"],
                        "title": info.get("title", ""),
                        "link": info.get("link", ""),
                        "reason": reason,
                    }
                )
                # Kept among the results; a checkpoint leaves it out.
                results.append(result)
            else:
                if result["total_episodes"] == 0:
                    self.failed_links.append(
                        {
                            "url": info["url"],
                            "title": result.get(
                                "title",
                                info.get("title", ""),
                            ),
                            "link": info.get("link", ""),
                            "reason": "empty_placeholder",
                        }
                    )
                results.append(result)

    def _print_progress(  # pylint: disable=too-many-locals
        self,
        done,
        total,
        progress,
        result,
        info,
        predicted_rate=None,
    ):
        """Print a progress bar line for one series."""
        with self._lock:
            elapsed = time.perf_counter() - progress["start"]
        rate = done / elapsed if elapsed > 0 else 0

        # Use predicted rate from per-series index timings if available
        if predicted_rate is not None and predicted_rate > 0:
            # Historical predicted rate dominates (95%+ initially),
            # current session rate gains weight very slowly.
            # Series are always the same, so last run's avg_scrape_seconds
            # is the best predictor for next scrape time.
            current_weight = min(0.05, 0.01 + (done / total) * 0.04)
            rate = rate * current_weight + predicted_rate * (1 - current_weight)

        eta = (total - done) / rate if rate > 0 else 0
        eta_mins = f"{eta / 60:.1f}"
        pct = int((done / total) * 100)
        bar_len = 30
        filled = int(bar_len * done / total)
        progress_bar = "\u2588" * filled + "\u2591" * (bar_len - filled)

        season_labels = [s.get("season", "?") for s in result.get("seasons", [])]
        season_info = f" [{','.join(season_labels)}]" if season_labels else ""

        prefix = f"[{done}/{total}] [{progress_bar}] {pct}% | ETA: {eta_mins}m"
        if result.get("_error"):
            title = info.get("title", "?")
            reason = result.get("_error_reason", "Failed")
            self._progress.write(f"{prefix} | \u26a0 {title}: {reason}")
        elif result["total_episodes"] == 0:
            self._progress.write(f"{prefix} | \u26a0 {result['title']}{season_info}: No episodes")
        else:
            w = result["watched_episodes"]
            t = result["total_episodes"]
            self._progress.write(f"{prefix} | \u2713 {result['title']}{season_info}: {w}/{t} watched")

    # -- Async scrape orchestrators ----------------------------------

    def _filter_completed(
        self,
        series_list: list[dict],
    ) -> list[dict] | None:
        """Remove already-completed series from the list."""
        if not self.completed_links:
            return series_list
        before = len(series_list)
        filtered = [s for s in series_list if s.get("link") not in self.completed_links]
        if before != len(filtered):
            print(f"  Skipping {before - len(filtered)} already-completed series")
        if not filtered:
            print("\u2713 All series already scraped (from checkpoint)")
            return None
        return filtered

    def _compute_predicted_eta(self, series_list: list[dict]) -> float | None:
        """Sum per-series avg_scrape_seconds from the index for ETA prediction."""
        try:
            if not os.path.exists(SERIES_INDEX_FILE):
                return None
            items = self._index_items()
            slug_map: dict[str, float] = {}
            for item in items:
                url = item.get("url", "") or item.get("link", "")
                slug = slug_key(self.get_series_slug_from_url(url))
                avg = item.get("avg_scrape_seconds")
                if slug and slug != "unknown" and isinstance(avg, (int, float)) and avg > 0:
                    slug_map[slug] = float(avg)

            total = 0.0
            matched = 0
            for s in series_list:
                slug = slug_key(self.get_series_slug_from_url(s.get("link", "")))
                if slug in slug_map:
                    total += slug_map[slug]
                    matched += 1

            if matched >= max(3, len(series_list) * 0.1):
                return total
            return None
        except Exception:
            return None

    def _get_average_scrape_seconds(self) -> float | None:
        """Compute the average avg_scrape_seconds across all indexed series.

        Used as a fallback estimate when per-series slug matching fails
        (e.g. first scrape with no historical data for specific series).
        """
        try:
            if not os.path.exists(SERIES_INDEX_FILE):
                return None
            items = self._index_items()
            values = [
                float(item["avg_scrape_seconds"])
                for item in items
                if isinstance(item.get("avg_scrape_seconds"), (int, float)) and item["avg_scrape_seconds"] > 0
            ]
            if len(values) >= 3:
                return sum(values) / len(values)
            return None
        except Exception:
            return None

    async def _scrape_list(
        self,
        series_list: list[dict],
        num_workers: int | None = None,
    ):
        """Scrape a list of series with multi-session workers."""
        filtered = self._filter_completed(series_list)
        if filtered is None:
            return
        # A new pool gets its own login attempt; see _acquire_client.
        self._pool_login_error = None

        queue: asyncio.Queue = asyncio.Queue()
        for s in filtered:
            queue.put_nowait(s)

        results: list[dict] = list(self.series_data)
        n = min(num_workers or NUM_WORKERS, len(filtered))
        n = max(1, n)
        progress = {
            "done": 0,
            "start": time.perf_counter(),
        }

        # Pre-compute predicted ETA from per-series historical timings
        predicted_seconds = self._compute_predicted_eta(filtered)
        if predicted_seconds:
            # Divide by workers: _compute_predicted_eta returns sequential total,
            # but we scrape in parallel so wall-clock time is roughly total / workers.
            predicted_seconds = predicted_seconds / n
            predicted_rate = len(filtered) / predicted_seconds
            print(
                f"\u2192 Scraping {len(filtered)} series "
                f"with {n} session(s)"
                f" (predicted ~{predicted_seconds / 60:.1f}m)..."
            )
        else:
            # Fallback: use average of existing per-series timings from the index
            avg_seconds = self._get_average_scrape_seconds()
            estimated_seconds_per_series = avg_seconds or 1.0
            predicted_seconds = len(filtered) * estimated_seconds_per_series / n
            predicted_rate = len(filtered) / predicted_seconds
            print(
                f"\u2192 Scraping {len(filtered)} series "
                f"with {n} session(s)"
                f" (estimated ~{predicted_seconds / 60:.1f}m)..."
            )

        tasks = [
            asyncio.create_task(
                self._worker(
                    i,
                    queue,
                    results,
                    progress,
                    len(filtered),
                    predicted_rate=predicted_rate,
                )
            )
            for i in range(n)
        ]
        try:
            await asyncio.gather(*tasks)
        except ScrapingPausedError:
            for t in tasks:
                t.cancel()
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )
            with self._lock:
                self.series_data = results
            raise
        except BaseException:
            # Any other failure (a parser bug, Ctrl+C, a cancelled task) used
            # to skip the assignment below, so every series scraped since the
            # last checkpoint was thrown away and the siblings were left
            # running detached. Keep the work and stop the pool, exactly as
            # the pause path does, then let the error travel on.
            for t in tasks:
                t.cancel()
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )
            with self._lock:
                self.series_data = results
            raise

        with self._lock:
            self.series_data = results

    async def _rescrape_empty_series(self, empty: list[dict]) -> list[dict]:
        """Re-scrape series that came back with 0 episodes, once.

        A 0-episode result is often transient -- a session that expired
        mid-run, a page served logged out, or a momentary server hiccup --
        so a single re-fetch frequently recovers the real episode count.
        Only series that are *still* 0 after this second look are returned,
        so the caller can raise a genuine alarm instead of a false one.
        """
        if not empty:
            return []
        print(
            term.step(
                f"\n→ Re-scraping {len(empty)} series that reported 0 episodes to confirm they are really empty..."
            )
        )
        try:
            client = await self._create_logged_in_client()
        except RuntimeError as exc:
            # The scrape itself is finished and its results are good; failing
            # to sign in for this second look must not take them down with it.
            # Raising here used to abort the whole run before the save, over
            # a check that only ever confirms what the first pass found.
            logger.warning("Could not log in to re-check empty series: %s", error_text(exc))
            print(
                term.warn(
                    f"  ⚠ Could not log in to re-check them ({error_text(exc)}); they keep the first pass's result."
                )
            )
            return list(empty)
        try:
            retried: list[dict] = []
            for s in empty:
                info = {
                    "title": s.get("title", ""),
                    "link": s.get("link", ""),
                    "url": s.get("url", ""),
                    "scrape_url": s.get("url", ""),
                }
                try:
                    result = await self._scrape_one_series(client, info)
                except Exception as exc:  # pylint: disable=broad-exception-caught
                    logger.warning(
                        "Re-scrape of %s failed: %s",
                        info.get("url", "?"),
                        error_text(exc),
                    )
                    _log_traceback_of_a_bug(exc)
                    retried.append(s)
                    continue
                if result.get("_error") or result.get("total_episodes", 0) == 0:
                    retried.append(s)
                else:
                    # Recovered: swap the fresh result into series_data.
                    with self._lock:
                        for i, existing in enumerate(self.series_data):
                            if existing.get("url") == s.get("url"):
                                self.series_data[i] = result
                                break
                        # The first pass filed this series under
                        # "empty_placeholder"; a recovery makes that entry
                        # stale, and reconcile_failed_series() would persist
                        # it forever -- a healthy series on the retry-failed
                        # list. Drop it here while holding the lock.
                        self.failed_links = [
                            f
                            for f in self.failed_links
                            if not (f.get("url") == s.get("url") and f.get("reason") == "empty_placeholder")
                        ]
                    print(term.ok(f"  ✓ {s.get('title', '?')} recovered: {result.get('total_episodes', 0)} episodes"))
            return retried
        finally:
            if not client.is_closed:
                await client.aclose()

    async def _async_run(
        self,
        single_url=None,
        url_list=None,
        new_only=False,
        retry_failed=False,
    ):
        """Async core of run()."""
        tmp = await self._create_logged_in_client()
        try:
            print("\u2713 Logged in to bs.to")
            await self._async_run_inner(
                tmp,
                single_url=single_url,
                url_list=url_list,
                new_only=new_only,
                retry_failed=retry_failed,
            )
        finally:
            if not tmp.is_closed:
                await tmp.aclose()

    async def _async_run_inner(
        self,
        tmp,
        single_url=None,
        url_list=None,
        new_only=False,
        retry_failed=False,
    ):  # pylint: disable=too-many-arguments,too-many-positional-arguments
        """Dispatch to the correct scraping strategy."""
        if single_url:
            await self._run_single(tmp, single_url)
            return

        if url_list:
            self._checkpoint_mode = self._checkpoint_mode or "batch"
            await self._run_url_list(tmp, url_list)
            return

        if retry_failed:
            await self._run_retry(tmp)
            return

        if new_only:
            await self._run_new_only(tmp)
            return

        await self._run_all(tmp)

    async def _run_single(self, tmp, single_url):
        """Scrape a single series by URL."""
        self._checkpoint_mode = "single"
        # Single-series runs have no partial resume state to preserve, so
        # they keep no checkpoint -- and must not touch the one on disk.
        # This used to clear it after the scrape, which deleted a paused
        # full run's checkpoint whenever a single series was added in
        # between; run() then wrote a "single" one in its place.
        self.checkpointing = False
        main_url = self.normalize_to_series_url(single_url)
        m = _SERIE_PATH_RE.search(main_url)
        link = m.group(1) if m else main_url
        info = {
            "title": main_url.split("/")[-1],
            "link": link,
            "url": main_url,
            "scrape_url": main_url,
        }
        print(f"\u2192 Scraping single series: {main_url}")
        self.attempted_urls.add(info["url"])
        # tmp is closed by _async_run's finally block.
        # Go through the worker pool with a single worker instead of calling
        # _scrape_one_series directly. Done directly, a one-series run
        # finished silently: no progress line, no episode count, and none of
        # the empty-page or episode-0 warnings the pool raises. One worker
        # costs one extra login and makes this mode report exactly like every
        # other one.
        await self._scrape_list([info], num_workers=1)

    def _series_list_from_urls(self, url_list):
        """Turn a batch of URLs into one entry per series, in file order.

        A batch file names series, not pages: "/serie/one-piece" and
        "/serie/one-piece/staffel-23" are two lines for one series, and
        normalize_to_series_url turns both into the same URL. Scraping it
        twice fetches it twice, prints it twice in the progress output, and
        merges it twice, so duplicates are collapsed here -- the first point
        at which the two spellings look alike. The first line wins, so the
        file's order is preserved.
        """
        series_list = []
        seen_keys: set[str] = set()
        for u in url_list:
            key, entry = self._batch_entry(u)
            if key in seen_keys:
                continue
            seen_keys.add(key)
            series_list.append(entry)
        return series_list

    def batch_series_key(self, url):
        """The key _series_list_from_urls collapses a batch line by.

        Two lines with the same key name one series. main.py deletes duplicate
        lines from the batch file by this key, so the file and the scrape
        cannot disagree about what a duplicate is.
        """
        return self._batch_entry(url)[0]

    def _batch_entry(self, url):
        """(key, series entry) for one batch line; see batch_series_key."""
        main_url = self.normalize_to_series_url(url)
        m = _SERIE_PATH_RE.search(main_url)
        link = m.group(1) if m else main_url
        slug = slug_key(self.get_series_slug_from_url(link))
        key = slug if slug and slug != "unknown" else (slug_key(main_url) or main_url)
        return key, {
            "title": main_url.split("/")[-1],
            "link": link,
            "url": main_url,
            "scrape_url": main_url,
        }

    async def _run_url_list(self, tmp, url_list):
        """Scrape a batch of series from a URL list."""
        if self._checkpoint_mode is None:
            self._checkpoint_mode = "batch"
        series_list = self._series_list_from_urls(url_list)
        duplicates = len(url_list) - len(series_list)
        if duplicates:
            print(f"  → {duplicates} duplicate URL(s) collapsed; scraping {len(series_list)} series.")
        # tmp is closed by _async_run's finally block.
        n = NUM_WORKERS if self._use_parallel and len(series_list) > 1 else 1
        await self._scrape_list(
            series_list,
            num_workers=n,
        )
        print(f"  Successfully scraped: {len(self.series_data)}/{len(series_list)} series")

    async def _run_retry(self, tmp):
        """Retry previously failed series."""
        self._checkpoint_mode = "retry"
        failed_list = self.load_failed_series()
        if not failed_list:
            print("\u2713 No failed series found")
            return
        print(f"\u2713 Found {len(failed_list)} failed series \u2014 retrying in sequential mode")
        await self._scrape_list(failed_list, num_workers=1)

    async def _run_new_only(self, tmp):
        """Scrape only new (not-yet-indexed) series."""
        self._checkpoint_mode = "new_only"
        await self._revalidate_ignored_series(tmp)
        print("\u2192 Fetching series list...")
        all_series = await self._get_all_series(tmp)
        if not self._confirm_catalogue_size(all_series):
            return
        self.all_discovered_series = all_series
        self._check_ignored_vs_catalog(all_series)
        existing_slugs = self.load_existing_slugs()
        ignored_slugs = self.get_ignored_slugs()
        new_list = [
            s
            for s in all_series
            if (
                slug_key(
                    self.get_series_slug_from_url(
                        s.get("link", ""),
                    )
                )
                not in existing_slugs
                and slug_key(
                    self.get_series_slug_from_url(
                        s.get("link", ""),
                    )
                )
                not in ignored_slugs
            )
        ]

        print(f"\u2192 New series to scrape: {len(new_list)} (out of {len(all_series)})")
        if not new_list:
            # Not a failure: the save that follows still compares the index
            # with this list and says whether they are in sync.
            self.series_data = []
            return
        if len(new_list) <= 50:
            for s in new_list:
                print(f"  + {s['title']}")
        await self._scrape_list(new_list, num_workers=1)

    async def _run_all(self, tmp):
        """Scrape all series (default mode)."""
        self._checkpoint_mode = "all_series"
        await self._revalidate_ignored_series(tmp)
        print("\u2192 Fetching series list...")
        all_series = await self._get_all_series(tmp)
        if not self._confirm_catalogue_size(all_series):
            return
        self.all_discovered_series = all_series
        ignored_slugs = self.get_ignored_slugs()
        print(f"\u2713 Found {len(all_series)} series")
        self._check_ignored_vs_catalog(all_series)

        existing_slugs = self.load_existing_slugs()
        new_entries = [
            s
            for s in all_series
            if (
                slug_key(
                    self.get_series_slug_from_url(
                        s.get("link", ""),
                    )
                )
                not in existing_slugs
                and slug_key(
                    self.get_series_slug_from_url(
                        s.get("link", ""),
                    )
                )
                not in ignored_slugs
            )
        ]

        new_titles = [s["title"] for s in new_entries]
        if new_titles:
            print(f"\n\u2139 {len(new_titles)} new series detected:")
            for t in new_titles[:10]:
                print(f"  + {t}")
            if len(new_titles) > 10:
                print(f"  ... and {len(new_titles) - 10} more")
            print()

        if ignored_slugs:
            all_series = [
                s
                for s in all_series
                if slug_key(
                    self.get_series_slug_from_url(
                        s.get("link", ""),
                    )
                )
                not in ignored_slugs
            ]
            skipped = len(self.all_discovered_series) - len(all_series)
            if skipped:
                print(f"  Skipping {skipped} ignored series")
        n = NUM_WORKERS if self._use_parallel else 1
        await self._scrape_list(all_series, num_workers=n)
        print(f"\n\u2713 Successfully scraped {len(self.series_data)} series")

    # -- Domain checking / probing -----------------------------------

    async def _probe_one_site(
        self,
        site_url: str,
    ) -> dict:
        """Return probe result for a single site URL."""
        client = None
        try:
            client = httpx.AsyncClient(
                http2=USE_HTTP2,
                headers={"User-Agent": UA},
                timeout=httpx.Timeout(REQUEST_TIMEOUT, connect=10.0),
                follow_redirects=True,
                limits=httpx.Limits(
                    # One worker now has up to SEASON_CONCURRENCY season fetches
                    # in flight at once, so a 2-connection pool would serialise
                    # the fan-out straight back into the queue it was meant to
                    # remove. Keepalive matches it so those connections survive
                    # between series instead of re-handshaking each time.
                    max_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
                    max_keepalive_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
                ),
            )
            resp = await client.get(_login_url(site_url))
            ok = not _is_outage_status(resp.status_code) and _looks_like_login_page(resp.text)
            return {
                "site_url": site_url,
                "ok": ok,
                "status_code": resp.status_code,
                "reason": "reachable" if ok else "unexpected response",
            }
        except Exception as exc:
            return {
                "site_url": site_url,
                "ok": False,
                "status_code": None,
                "reason": error_text(exc),
            }
        finally:
            if client and not client.is_closed:
                await client.aclose()

    async def probe_sites(
        self,
        site_urls: list[str] | None = None,
    ) -> list[dict]:
        """Probe multiple site URLs in parallel and report availability."""
        urls = site_urls or SITE_URLS
        return list(await asyncio.gather(*[self._probe_one_site(u) for u in urls]))

    async def get_catalogue_info_for_site(
        self,
        site_url: str,
    ) -> tuple[int | None, set[str]]:
        """Login once, fetch the catalogue once, and return (count, slugs).

        This avoids the duplicate login + full-page download that happened
        when count and slugs were fetched in separate calls.
        """
        previous_site_url = self.site_url
        try:
            self.site_url = site_url
            # _get_all_series fetches the catalogue and applies the same
            # logged-in check the login's verify step would, so verifying
            # here only downloaded the same large page a second time.
            client = await self._create_logged_in_client(verify=False)
            try:
                series = await self._get_all_series(client)
            finally:
                await client.aclose()
            # slug_keys normalises what the site printed, and the index side
            # of this comparison normalises the same way. Comparing raw
            # strings makes every mixed-case slug in the index look vanished
            # and its own site entry look new, on every host, forever.
            slugs = slug_keys(self.get_series_slug_from_url(item.get("link", "")) for item in series)
            return len(series), slugs
        except Exception as exc:
            logger.error(
                "Error fetching catalogue info from %s: %s",
                site_url,
                error_text(exc),
            )
            _log_traceback_of_a_bug(exc)
            return None, set()
        finally:
            self.site_url = previous_site_url

    # -- Public API --------------------------------------------------

    def run(
        self,
        single_url=None,
        url_list=None,
        new_only=False,
        resume_only=False,
        retry_failed=False,
        parallel=None,
        checkpoint_mode=None,
        checkpoint=True,
    ):  # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-branches  # noqa: E501
        """Main entry point: login, scrape, save checkpoint.

        checkpoint: False for a run that must not read, write or clear the
            checkpoint files -- the rescrapes main.py offers after a save. A
            single-series run never keeps one either. Both used to share the
            checkpoint with the run the user might still resume, and replaced
            or deleted it.
        """
        if parallel is not None:
            self._use_parallel = parallel
            mode_name = "multi-session" if parallel else "single-session"
            print(f"\u2192 Using {mode_name} mode")
        else:
            self._use_parallel = True

        if checkpoint_mode is not None:
            self._checkpoint_mode = checkpoint_mode

        self.checkpointing = bool(checkpoint) and not single_url
        if self.checkpointing and not resume_only:
            # A fresh run starts without a checkpoint or journal. main.py asks
            # about every earlier one that holds a finished series or cannot be
            # read, so what is left here holds nothing to resume, and must not
            # mix with this run's.
            self.clear_checkpoint()

        # Clear any stale pause file from a previous run
        self._clear_pause_file()

        # Register graceful Ctrl+C pause: signal handler creates the
        # pause file so workers finish their current series and then raise
        # ScrapingPausedError at the next checkpoint.
        def _signal_handler(signum, _frame):
            logger.info("Received signal %d — graceful pause requested", signum)
            print("\n⚠ Pause requested (Ctrl+C). Finishing current series...")
            self._create_pause_file()

        # The handlers are put back when the run ends. They used to stay, so
        # after the first scrape Ctrl+C never quit the program again: at the
        # menu it printed "Pause requested" and left a pause file behind, and
        # the genre scrape, which never looks at that file, could not be
        # interrupted at all.
        previous_handlers = {}
        for sig in (signal.SIGINT, getattr(signal, "SIGTERM", None)):
            if sig is None:
                continue
            # Not the main thread or signal not supported; ignore.
            with contextlib.suppress(ValueError, OSError):
                previous_handlers[sig] = signal.signal(sig, _signal_handler)

        try:
            self._run_and_save(single_url, url_list, new_only, resume_only, retry_failed)
        finally:
            for sig, handler in previous_handlers.items():
                if handler is not None:
                    with contextlib.suppress(ValueError, OSError, TypeError):
                        signal.signal(sig, handler)
            # A pause requested once the workers had stopped looking -- during
            # the empty-series re-check, say -- has nothing left to pause.
            self._clear_pause_file()

    def _run_and_save(self, single_url, url_list, new_only, resume_only, retry_failed):
        """The body of run(), with its pause and failure paths; see run()."""
        if resume_only:
            if self.load_checkpoint():
                count = len(self.completed_links)
                print(f"\u2192 Resuming from checkpoint ({count} series already done)")
            elif self._checkpoint_unreadable:
                # Going on would replace the results the user asked to resume.
                raise CheckpointUnreadableError(self.checkpoint_file)
            else:
                print("\u26a0 No checkpoint found. Starting fresh...")

        try:
            asyncio.run(
                self._async_run(
                    single_url=single_url,
                    url_list=url_list,
                    new_only=new_only,
                    retry_failed=retry_failed,
                )
            )

            # Alert for empty series (0 episodes) — exclude error results, which
            # are already on the failed list and belong in the error report,
            # not in a second pointless scrape and re-alarm.
            empty = [s for s in self.series_data if s.get("total_episodes", 0) == 0 and not s.get("_error")]
            if empty:
                still_empty = asyncio.run(self._rescrape_empty_series(empty))
                if still_empty:
                    print(term.danger(f"\n✗ {len(still_empty)} series still count as having 0 episodes:"))
                    for s in still_empty:
                        print(term.err(f"  • {s['title']} → {s['url']}"))

            self.save_checkpoint()
            self.reconcile_failed_series()

        except ScrapingPausedError:
            self.paused = True
            self._clear_pause_file()
            self.save_checkpoint()
            if self.failed_links:
                self.save_failed_series()
        except (KeyboardInterrupt, SystemExit):
            self.save_checkpoint()
            if self.failed_links:
                self.save_failed_series()
            raise
        except (SiteRequestError, httpx.HTTPError) as exc:
            # The site is down or the line is: one line says it all, and
            # main.py prints that line. The traceback is for real bugs, below.
            self.save_checkpoint()
            if self.failed_links:
                self.save_failed_series()
            if isinstance(exc, SiteRequestError):
                raise
            raise SiteRequestError(error_text(exc)) from exc
        except Exception:  # pylint: disable=broad-exception-caught
            # An unexpected failure is exactly when the partial work matters
            # most: without this the run's scraped series and failed list were
            # both discarded and the next run started over from the last
            # checkpoint interval. Persist, then re-raise unchanged.
            logger.exception("Unexpected error during scrape — saving partial progress")
            self.save_checkpoint()
            if self.failed_links:
                self.save_failed_series()
            raise

    async def verify_series_url(
        self,
        client: _AsyncGetClient,
        url: str,
    ) -> dict:
        """Fetch a series URL and return current title/availability info.

        Used to read the page of a series missing from the site's list, without
        a full scrape. Returns a dict with keys: url, final_url, reachable,
        gone, title, season_count, error. `reachable` means the page was
        served, and final_url is where it was served after redirects; `gone`
        means the site answered that the series does not exist (HTTP 404/410 or
        its own not-found page). Neither means the check could not tell -- a
        timeout, a 5xx, a 429 -- and the caller must not read that as either
        answer.

        The page goes through _get, so it is retried and paced like every
        other request. It used to be one bare GET, and one 502 was then
        reported to the user as "the series really is gone" right before they
        decided whether to delete it.
        """
        result = {
            "url": url,
            "final_url": url,
            "reachable": False,
            "gone": False,
            "title": None,
            "season_count": 0,
            "error": None,
        }
        try:
            # Read on the active host, the one this run signed in on and whose
            # list it read: the stored URL may name a mirror that is down, and
            # the page would then stay "could not tell" on every scrape.
            resp = await self._get(client, self.normalize_to_series_url(url))
            result["final_url"] = str(resp.url)
            if resp.status_code in (404, 410):
                result["gone"] = True
                result["error"] = f"http_{resp.status_code}"
                return result
            doc = make_doc(resp.text)
            if doc is None:
                result["error"] = "error_page_unparseable"
                return result
            error_code = _check_error_page(doc)
            if error_code:
                # Only the site's own "not found" says anything about the
                # series; a 5xx or 429 page says nothing either way.
                result["gone"] = error_code in _GONE_CODES
                result["error"] = f"error_page_{error_code}"
                return result
            title = _extract_title(doc)
            season_count = _count_seasons_from_html(doc)
            result["reachable"] = True
            result["title"] = title
            result["season_count"] = season_count
        except httpx.HTTPError as exc:
            result["error"] = f"http_error_{error_text(exc)}"
        except Exception as exc:  # pylint: disable=broad-exception-caught
            result["error"] = f"exception_{error_text(exc)}"
        return result

    async def check_series_pages(self, urls: list[str]) -> dict[str, dict]:
        """Read each series page once, signed in; return verify_series_url's answer per URL.

        The save uses this for series missing from the site's list: one page
        each tells whether the series is still there, moved, or gone. A URL
        whose check raised is left out, which the caller reads as "could not
        tell". A failed sign-in raises, and so does a client that cannot be
        built; the caller treats both the same way.
        """
        client = httpx.AsyncClient(
            http2=USE_HTTP2,
            headers={"User-Agent": UA},
            timeout=httpx.Timeout(REQUEST_TIMEOUT, connect=10.0),
            follow_redirects=True,
            limits=httpx.Limits(
                max_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
                max_keepalive_connections=self.pool_workers * SEASON_CONCURRENCY + 4,
            ),
        )
        try:
            await self._login_client(client)
            results = await asyncio.gather(
                *[self.verify_series_url(client, url) for url in dict.fromkeys(urls)],
                return_exceptions=True,
            )
            return {res["url"]: res for res in results if isinstance(res, dict)}
        finally:
            await client.aclose()

    async def season_page_episodes(self, client: _AsyncGetClient, url: str) -> int | None:
        """How many episodes a season's own page lists; 0 if the site does not serve that season; None if unsure.

        The last look at a season that both reads of its series no longer list
        (see read_again): the season list on the series page can be short, and
        the season's own page is a separate answer. bs.to sends a season
        number it does not have to the series' first season (/serie/x/77/en
        lands on /serie/x/1), so a page of the same series that lands on
        another season means no episodes there, and so does an empty table, and
        so do a 404/410 and the site's own not-found page. A 5xx, a timeout, a
        page with no episode table, one that lands on no season, and one that
        lands on another series or off the site say nothing either way: None,
        and so does an address that names no season.
        """
        wanted = _season_in_url(url)
        series = _series_in_url(url)
        if wanted is None or series is None:
            return None
        try:
            # On the active host: the stored address may name a mirror.
            resp = await self._get(client, f"{self.site_url.rstrip('/')}{urlparse(url).path}")
        except httpx.HTTPError:
            return None
        landed_url = str(getattr(resp, "url", "") or "")
        if landed_url and _series_in_url(landed_url) != series:
            return None
        if resp.status_code in (404, 410):
            return 0
        if resp.status_code >= 400:
            return None
        doc = make_doc(resp.text)
        if doc is None:
            return None
        # An error page says nothing about the season, wherever it was served.
        error_code = _check_error_page(doc)
        if error_code:
            return 0 if error_code in _GONE_CODES else None
        if landed_url:
            landed = _season_in_url(landed_url)
            if landed is None:
                return None
            if landed != wanted:
                return 0
        episodes = _parse_episodes(doc)
        return None if episodes is None else len(episodes)

    async def read_again(
        self, series: list[dict], season_urls: list[str]
    ) -> tuple[dict[str, dict], dict[str, int | None]]:
        """Read changed series a second time, signed in, so the save can confirm their changes.

        Returns ({series url: result}, {season url: episode count}). Each
        series is scraped the way the run scraped it, except that every season
        comes from its own page and none is read off the series page, so the
        two reads reach the same data by different paths. A series whose read
        raised gets an error result. Each of *season_urls* -- seasons the
        first read no longer found -- is read once at its own address
        (season_page_episodes).

        The pause file is honoured as in a scrape: once it appears, nothing
        more is read (what was not gets a "paused" error result), the file is
        removed and the run counts as paused, so its checkpoint is kept and a
        resume comes back to this save.

        One sign-in for all of it, with one retry; if that fails this raises,
        and the save then confirms nothing.
        """
        # A fresh session: the run's re-login budget was the run's, and its
        # lock may belong to the scrape's event loop, which this one is not.
        self._session_dead = False
        self._relogin_count = 0
        self._pool_login_error = None
        self._client_lock = asyncio.Lock()
        client = await self._login_for_pool()
        paused = False
        try:
            sem = asyncio.Semaphore(max(1, self.pool_workers))
            total = len(series) + len(season_urls)
            progress = {"done": 0, "shown": 0}

            def tick():
                progress["done"] += 1
                step = max(1, total // 10)
                if progress["done"] == total or progress["done"] - progress["shown"] >= step:
                    progress["shown"] = progress["done"]
                    self._progress.write(f"  second read: {progress['done']}/{total}")

            def pause_requested():
                nonlocal paused
                paused = paused or self._check_pause()
                return paused

            async def one_series(entry):
                url = entry.get("url") or entry.get("link", "")
                # On the active host, where this read signed in; the result stays
                # filed under the address the first read used.
                info = {
                    "title": entry.get("title", ""),
                    "link": entry.get("link", ""),
                    "url": url,
                    "scrape_url": self.normalize_to_series_url(url),
                }
                async with sem:
                    if pause_requested():
                        return url, self._error_result(info, "paused")
                    try:
                        result = await self._scrape_one_series(client, info, reuse_series_page=False)
                    except Exception as exc:  # pylint: disable=broad-exception-caught
                        logger.error("Second read of %s failed: %s", url, error_text(exc), extra=term.FILE_ONLY)
                        _log_traceback_of_a_bug(exc)
                        result = self._error_result(info, f"unexpected error: {error_text(exc)}")
                tick()
                return url, result

            async def one_season(url):
                async with sem:
                    if pause_requested():
                        return url, None
                    try:
                        count = await self.season_page_episodes(client, url)
                    except Exception:  # pylint: disable=broad-exception-caught
                        count = None
                tick()
                return url, count

            series_results = await asyncio.gather(*(one_series(entry) for entry in series))
            season_results = await asyncio.gather(*(one_season(url) for url in dict.fromkeys(season_urls)))
            return dict(series_results), dict(season_results)
        finally:
            self._progress.flush()
            await client.aclose()
            if paused:
                self.paused = True
                self._clear_pause_file()
                print("  ⏸ Pause file found: the second read stopped; what it did not read waits.")

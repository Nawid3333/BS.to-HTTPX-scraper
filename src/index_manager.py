"""Index manager for the BS.TO series scraper.

Handles series index storage, change detection, merging,
and reporting for the local JSON-based series database.
"""

import asyncio
import copy
import difflib
import json
import logging
import os
import re
from collections import defaultdict
from datetime import datetime
from typing import Any, TypeVar
from urllib.parse import urlparse

from config.config import (
    SERIES_INDEX_FILE,
    SITE_URL,
    VALID_SERIES_HOSTS,
)
from src import term
from src.atomic_io import atomic_write_json, create_file_backup
from src.scraper import BsToScraper
from src.slug import slug_key
from src.term import cinput as input
from src.term import cprint as print

logger = logging.getLogger(__name__)


# Re-exported under their old private names: this module's call sites (and
# anything importing them from here) keep working unchanged. The real
# implementation lives in atomic_io so scraper.py can share it too without
# a circular import (this module already imports BsToScraper from scraper).
_create_file_backup = create_file_backup
_atomic_write_json = atomic_write_json


_SEASON_NUMBER_RE = re.compile(
    r"(staffel|season|s)\s*(\d+)",
    re.IGNORECASE,
)


# Pre-compiled regex for valid bs.to series URL/path
_VALID_SERIES_PATH_RE = re.compile(r"/serie/[^/]+")


def _is_valid_series_url(url):
    """Check if a URL is a valid bs.to series URL or relative path.

    Rejects dangerous schemes (javascript:, data:, file://) and
    allows any configured host (bs.to, bs.cine.to, burningseries.*)
    or relative /serie/... paths.
    """
    if not url or not isinstance(url, str):
        return False

    if _VALID_SERIES_PATH_RE.match(url):
        return True

    try:
        parsed = urlparse(url)
    except Exception:
        return False

    if parsed.scheme not in ("http", "https"):
        return False

    if VALID_SERIES_HOSTS and parsed.netloc not in VALID_SERIES_HOSTS:
        return False

    return bool(_VALID_SERIES_PATH_RE.match(parsed.path))


def _series_path_of(url):
    """Return the series path of *url*, or None if it is not one at all.

    Splits the two questions the old single check ran together: "is this a
    series URL we are willing to store" and "is it on a host we currently
    talk to". Dangerous schemes (javascript:, data:, file://) are still
    rejected here -- only the host is left for _rehost_series_url to decide,
    because a stale host is a fixable detail, not grounds to throw the entry
    away.
    """
    if not url or not isinstance(url, str):
        return None
    if _VALID_SERIES_PATH_RE.match(url):
        return url
    try:
        parsed = urlparse(url)
    except Exception:
        return None
    if parsed.scheme not in ("http", "https"):
        return None
    return parsed.path if _VALID_SERIES_PATH_RE.match(parsed.path) else None


def _rehost_series_url(url):
    """Point a series URL at the configured host, keeping its path.

    Index entries store whatever mirror was live when they were scraped.
    Retiring that mirror from _SITE_URLS used to make every entry on it fail
    validation; load_index dropped those entries, and the very next save
    wrote the shortened index back to disk -- silently deleting the series
    and every watched episode recorded against it. Since the whole index is
    normally on one host, one config edit could take all of it.

    The path is what identifies the series, so only the host is replaced.
    Rewriting to the configured primary is enough: if the run is actually
    using a different mirror, the merge stores the URL it really scraped.

    Returns (url, changed).
    """
    path = _series_path_of(url)
    if path is None or _is_valid_series_url(url):
        return url, False
    return f"{SITE_URL}{path}", True


def _series_entry_problem(series):
    """Return why *series* cannot be used as an index entry, or None if it can.

    Everything checked here is something the rest of this module relies on
    without looking: a title to key on, a series URL, and seasons and
    episodes that are objects in lists. An entry with "seasons": null used to
    pass and then fail every save with a TypeError. Either field may hold the
    URL: an entry whose "url" was blanked but whose "link" is intact still
    knows which series it is.
    """
    if not isinstance(series, dict):
        return f"not an entry ({type(series).__name__})"
    if not series.get("title"):
        return "no title"
    url = series.get("url", "") or series.get("link", "")
    if not url:
        return "no 'url' or 'link'"
    if _series_path_of(url) is None:
        return f"not a series URL: {str(url)[:80]}"
    seasons = series.get("seasons", [])
    if not isinstance(seasons, list):
        return f"'seasons' is {type(seasons).__name__}, not a list"
    for season in seasons:
        if not isinstance(season, dict):
            return f"a season is {type(season).__name__}, not an object"
        episodes = season.get("episodes", [])
        if not isinstance(episodes, list):
            return f"season '{season.get('season', '?')}': 'episodes' is {type(episodes).__name__}, not a list"
        if not all(isinstance(ep, dict) for ep in episodes):
            return f"season '{season.get('season', '?')}': an episode is not an object"
    return None


def _validate_series_entry(series, title=""):
    """Validate series entry structure. Returns True if valid."""
    problem = _series_entry_problem(series)
    if problem:
        logger.warning("Index entry '%s' cannot be used: %s", title, problem)
        return False
    return True


def _file_stamp(path):
    """Return (mtime_ns, size) for *path*, or None when there is no file to stat.

    Together the two tell whether a file was rewritten since it was read:
    every save goes through a fresh temp file, so even a same-size rewrite
    gets a new modification time.
    """
    try:
        stat = os.stat(path)
    except OSError:
        return None
    return stat.st_mtime_ns, stat.st_size


def _read_index_json(path):
    """Return the parsed index file; raise if it cannot be read as one.

    Raises on every way a read can fail -- the file locked by another
    program, bytes that are not UTF-8, text that is not JSON, JSON that is
    not a list or dict -- so the caller handles them all the same way. This
    used to return None for JSON and I/O errors only: an encoding error
    escaped as a crash, and confirm_and_save_changes, which read the file
    through it directly, took None for an empty index.
    """
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, (list, dict)):
        raise ValueError(f"the file holds a {type(data).__name__}, not a list of series")
    return data


def _describe_read_error(exc):
    """One line on why the index file could not be read, for the user."""
    if isinstance(exc, PermissionError):
        return f"another program has it locked or access was denied ({exc})"
    if isinstance(exc, UnicodeDecodeError):
        return f"it is not UTF-8 text -- was it saved in another encoding by an editor? ({exc})"
    if isinstance(exc, json.JSONDecodeError):
        return f"it is not valid JSON ({exc})"
    return str(exc) or type(exc).__name__


def _index_file_entries(data):
    """Return the entries of a parsed index file as a list, in file order.

    A file in the old {title: entry} layout gives its key as the title of an
    entry that has none of its own, so writing it back as a list keeps the
    name it was stored under.
    """
    if isinstance(data, dict):
        return [
            dict(entry, title=entry.get("title") or key) if isinstance(entry, dict) else entry
            for key, entry in data.items()
        ]
    return list(data)


def _split_index_entries(data):
    """Split a parsed index file into usable entries and (entry, reason) pairs for the rest.

    Nothing is dropped here: what cannot be used is handed back with the
    reason, so the caller can keep it in the file.
    """
    usable, unusable = [], []
    for entry in _index_file_entries(data):
        problem = _series_entry_problem(entry)
        if problem:
            unusable.append((entry, problem))
        else:
            usable.append(entry)
    return usable, unusable


def _is_scrape_result(entry):
    """True for an entry a scrape produced -- not a catalogue stub, not a failure.

    A scrape result always carries a "seasons" list, even an empty one. The
    series lists a run reads from the catalogue carry only title, link and
    url. bs.to once appended such stubs to a run's results for series it had
    already scraped, and wherever the results were keyed by title the stub
    came last and won: a six-episode series was offered as a replacement with
    no episodes, and the save would have added it to the index with none.
    "_error" placeholders are not results either; they stand in for a series
    that failed so a checkpoint stays complete.
    """
    return isinstance(entry, dict) and not entry.get("_error") and isinstance(entry.get("seasons"), list)


def _series_identity(entry):
    """Return what makes two index entries the same series: title and slug together.

    Title alone is not unique -- the sibling s.to scraper met two separate
    "Wäldern" pages, /serie/waldern and /serie/wldern -- and keying on it let
    each scrape of one overwrite the other, so a new-only scrape offered the
    missing one forever. Slug alone would quietly fold a renamed series into
    its old entry; the save asks about each rename instead (see
    _find_title_renames).
    """
    return entry.get("title"), _extract_slug(entry)


def _series_keyer(*collections):
    """Return a function giving each entry its dict key across *collections*.

    The key is the title, because every prompt prints it. A title that more
    than one series uses gets the slug appended, e.g. "Title [slug]", so the
    two stay apart. Collections compared against each other must share one
    keyer, or the same series could be keyed plainly on one side and with its
    slug on the other.
    """
    slugs_by_title = defaultdict(set)
    for entries in collections:
        for entry in entries:
            if isinstance(entry, dict) and entry.get("title"):
                slugs_by_title[entry["title"]].add(_extract_slug(entry))

    def key_of(entry):
        title = entry["title"]
        if len(slugs_by_title.get(title, ())) > 1:
            return f"{title} [{_extract_slug(entry) or '?'}]"
        return title

    return key_of


def _key_series(entries, key_of=None):
    """Return {key: entry} for the titled entries in *entries*; see _series_keyer."""
    entries = [e for e in entries if isinstance(e, dict) and e.get("title")]
    key_of = key_of or _series_keyer(entries)
    return {key_of(e): e for e in entries}


def _find_series(new_data, title):
    """Look up a series by its key in either a dict or list."""
    if isinstance(new_data, dict):
        return new_data.get(title)
    if isinstance(new_data, list):
        return _key_series(new_data).get(title)
    return None


def _get_season_stats(series, season_label):
    """Get (total_episodes, watched_episodes) for a season."""
    if not series:
        return 0, 0
    for s in series.get("seasons", []):
        if s.get("season") == season_label:
            eps = s.get("episodes", [])
            return len(eps), sum(1 for ep in eps if ep.get("watched", False))
    return 0, 0


def get_episode_counts(series):
    """Get (total_episodes, watched_episodes) across all seasons."""
    total = 0
    watched = 0
    for season in series.get("seasons", []):
        eps = season.get("episodes", [])
        if season.get("ignored_episode_0"):
            eps = [ep for ep in eps if ep.get("number") != 0]
        total += len(eps)
        watched += sum(1 for ep in eps if ep.get("watched", False))
    return total, watched


def _episode_order(episode):
    """Sort key for a season's episode list: by number, None last.

    A number stored as text ("2") sorts as the number it names, and anything
    that is no number at all sorts after the numbers. A hand-edited index can
    hold "2" next to 3, and sorting on the raw values raised TypeError there.
    """
    number = episode.get("number")
    if number is None:
        return (2, 0, "")
    try:
        return (0, int(number), "")
    except (TypeError, ValueError):
        return (1, 0, str(number))


def sync_season_counts(season):
    """Recompute one season's stored watched/total counters from its episodes.

    The ``episodes`` list is the authoritative record -- it is rebuilt from
    the site on every scrape. ``watched_episodes``/``total_episodes`` are
    derived from it, so they go stale the moment a merge adds or drops an
    episode without refreshing them; the season then reports the counts it
    had on some earlier run while its episode list shows the current truth.
    Every writer that touches a season's episodes must call this.

    Returns (total, watched).
    """
    eps = season.get("episodes", [])
    if season.get("ignored_episode_0"):
        eps = [ep for ep in eps if ep.get("number") != 0]
    total = len(eps)
    watched = sum(1 for ep in eps if ep.get("watched", False))
    season["total_episodes"] = total
    season["watched_episodes"] = watched
    return total, watched


def _order_series_entry(series):
    """Return a stable series dict with metadata before seasons."""
    ordered = {
        "title": series.get("title", ""),
        "link": series.get("link", ""),
        "url": series.get("url", ""),
        "total_seasons": series.get(
            "total_seasons",
            len(series.get("seasons", [])),
        ),
        "total_episodes": series.get("total_episodes", 0),
        "watched_episodes": series.get("watched_episodes", 0),
        "unwatched_episodes": series.get(
            "unwatched_episodes",
            (series.get("total_episodes", 0) - series.get("watched_episodes", 0)),
        ),
        "seasons": series.get("seasons", []),
    }
    if "added_date" in series:
        ordered["added_date"] = series["added_date"]
    if "last_updated" in series:
        ordered["last_updated"] = series["last_updated"]
    if "avg_scrape_seconds" in series:
        ordered["avg_scrape_seconds"] = series["avg_scrape_seconds"]
    if "scrape_duration_seconds" in series:
        ordered["scrape_duration_seconds"] = series["scrape_duration_seconds"]
    return ordered


def paginate_list(items, formatter, page_size=50):
    """Print items with pagination; Enter=next page, q=skip."""
    if not items:
        return
    total = len(items)
    idx = 0
    while idx < total:
        end = min(idx + page_size, total)
        for item in items[idx:end]:
            print(formatter(item))
        idx = end
        if idx < total:
            choice = input(f"  ({idx}/{total}) Enter = more, q = skip: ").strip().lower()
            if choice == "q":
                print(f"  ... skipped {total - idx} remaining")
                break


def format_season_ep(season_label, ep_num):
    """Format season/episode for display (e.g. S1E5)."""
    match = _SEASON_NUMBER_RE.search(str(season_label))
    if match:
        return f"S{match.group(2)}E{ep_num}"
    if str(season_label).strip().isdigit():
        return f"S{season_label}E{ep_num}"
    return f"[{season_label}] Ep {ep_num}"


def group_episodes_by_season(
    episode_list,
    new_data,
    prefix="[+]",
):
    """Group (title, season, ep_num) tuples by season for display."""
    grouped = defaultdict(list)

    for item in episode_list:
        title, season, ep_num = item[0], item[1], item[2]
        grouped[(title, season)].append(ep_num)

    # Convert to dict for new_data lookup
    if isinstance(new_data, list):
        new_data_dict = _key_series(new_data)
    elif isinstance(new_data, dict):
        new_data_dict = new_data
    else:
        new_data_dict = {}

    result = []
    for (title, season), ep_nums in sorted(grouped.items()):
        series = new_data_dict.get(title, {})
        total_in_season, watched_in_season = _get_season_stats(series, season)
        if total_in_season > 0:
            result.append(f"  {prefix} {title} [{season}]: {watched_in_season}/{total_in_season} episodes")
        else:
            for ep_num in sorted(ep_nums):
                result.append(f"  {prefix} {title} {format_season_ep(season, ep_num)}")

    return result


def _extract_slug(entry):
    """Return the comparison key for an index entry's slug, or None.

    Extraction is BsToScraper.get_series_slug_from_url; the result is then
    normalised by :func:`slug_key`, because every caller of this function is
    asking "is this the same series?" -- against the catalogue, the mismatch
    report, or another index entry. The site does not spell a slug the same
    way in every list it prints, so a raw string comparison here reports a
    series as both vanished and new at once. Use the stored ``url``/``link``
    field, not this key, when building a request.
    """
    if not isinstance(entry, dict):
        return None
    for field in ("link", "url"):
        value = entry.get(field, "")
        if not value or not isinstance(value, str):
            continue
        slug = slug_key(BsToScraper.get_series_slug_from_url(value))
        if slug and slug != "unknown":
            return slug
    return None


def _new_index_entry(entry, now):
    """Return the index entry for a series the site added, exactly as scraped.

    Laid out the way the merge lays out every index entry, with its counters
    derived from the episode lists and the scrape's own working fields
    dropped. The site is the record, so the watched episodes it shows are
    taken over as they are.
    """
    new_entry = {key: value for key, value in fast_copy(entry).items() if not key.startswith("_")}
    for season in new_entry.get("seasons", []):
        if isinstance(season, dict):
            sync_season_counts(season)
    total_eps, watched_eps = get_episode_counts(new_entry)
    new_entry["total_seasons"] = len(new_entry.get("seasons", []))
    new_entry["total_episodes"] = total_eps
    new_entry["watched_episodes"] = watched_eps
    new_entry["unwatched_episodes"] = total_eps - watched_eps
    new_entry["added_date"] = now
    new_entry["last_updated"] = now
    duration = new_entry.get("scrape_duration_seconds")
    if isinstance(duration, (int, float)) and duration > 0:
        new_entry["avg_scrape_seconds"] = round(duration, 3)
    return _order_series_entry(new_entry)


# English filler words plus German articles/prepositions/conjunctions -- this
# is a German-language site, so "der"/"die"/"und" etc. would otherwise count
# as a shared token between two completely unrelated titles.
_TITLE_STOPWORDS = {
    "the",
    "a",
    "an",
    "and",
    "or",
    "of",
    "to",
    "in",
    "on",
    "at",
    "from",
    "with",
    "by",
    "no",
    "san",
    "chan",
    "kun",
    "sama",
    "der",
    "die",
    "das",
    "den",
    "dem",
    "des",
    "ein",
    "eine",
    "einer",
    "eines",
    "einem",
    "einen",
    "und",
    "oder",
    "von",
    "zu",
    "im",
    "am",
    "mit",
    "auf",
    "aus",
    "nach",
    "bei",
    "um",
    "durch",
    "ist",
    "sind",
    "war",
    "waren",
    "nicht",
    "sich",
    "fur",
    "fuer",
}


def _normalize_match_key(title: str) -> str:
    """Return a lowercase, stripped title with year and common words removed."""
    if not title:
        return ""
    lowered = title.lower()
    lowered = re.sub(r"\(\d{4}\)", " ", lowered)
    lowered = re.sub(r"[^a-z0-9\s]", " ", lowered)
    tokens = [t for t in lowered.split() if t and t not in _TITLE_STOPWORDS]
    return " ".join(sorted(set(tokens)))


def _match_keys(title: str, url_or_slug: str = "") -> set[str]:
    """Return a set of normalized match keys for a title.

    Includes the full normalized title, each side of a '|' separator, and
    tokens from the series slug so slug-based renames are still matched.
    bs.to renames a series by appending an English title after a '|' --
    "Robin Hood no Daibouken" became "Robin Hood no Daibouken | The Great
    Adventures of Robin Hood" -- and scored against the whole title that
    rename fell under the pairing floor. The sibling scrapers already split
    on the separator; this one had not caught up.
    """
    keys: set[str] = set()
    full = _normalize_match_key(title)
    if full:
        keys.add(full)

    if "|" in title:
        for part in title.split("|"):
            part_key = _normalize_match_key(part)
            if part_key:
                keys.add(part_key)

    slug_tokens = ""
    if url_or_slug:
        # Extract a rough slug-ish token run from URL or raw slug.
        slug = url_or_slug.lower()
        slug = re.sub(r"https?://[^/]+", "", slug)
        slug = re.sub(r"/serie/", "", slug)
        slug = re.sub(r"[^a-z0-9\-]", " ", slug)
        slug_tokens = " ".join(sorted({t for t in slug.split("-") if len(t) > 2 and t not in _TITLE_STOPWORDS}))
    if slug_tokens:
        keys.add(slug_tokens)

    return keys - {""}


def _score_match(v_title: str, v_url: str, n_title: str, n_url: str) -> float:
    """Return a match score between a vanished and a new series entry."""
    v_keys = _match_keys(v_title, v_url)
    n_keys = _match_keys(n_title, n_url)
    if not v_keys or not n_keys:
        return 0.0

    best = 0.0
    for v_key in v_keys:
        for n_key in n_keys:
            if v_key == n_key:
                return 1.0

            v_tokens = set(v_key.split())
            n_tokens = set(n_key.split())
            if v_tokens and n_tokens:
                overlap = len(v_tokens & n_tokens) / max(len(v_tokens), len(n_tokens))
                best = max(best, overlap)

            seq = difflib.SequenceMatcher(None, v_key, n_key).ratio()
            best = max(best, seq)
    return best


# Episode titles that name a position rather than a story ("Folge 3",
# "Episode 12", a bare number). Unrelated series share these all the time, so
# they are no evidence that one series replaced another.
_GENERIC_EPISODE_TITLE_RE = re.compile(r"^(?:episode|folge|ep\.?|teil|part|kapitel|chapter)?\s*\d*$")

# How many distinctive episode titles a vanished entry needs, and what share
# of them a new series must carry, before the episode lists alone may suggest
# a pairing. The minimum keeps a one-episode special from pairing by accident.
_EPISODE_EVIDENCE_MIN_TITLES = 3
_EPISODE_EVIDENCE_FLOOR = 0.9


def _episode_titles(episode) -> set[str]:
    """Return every title an episode carries, folded for comparison.

    bs.to stores one ``title``; the sibling sites store ``title_ger`` and
    ``title_eng``. Reading all three keeps this helper the same in each.
    """
    if not isinstance(episode, dict):
        return set()
    titles = set()
    for field in ("title", "title_ger", "title_eng"):
        value = episode.get(field)
        if isinstance(value, str) and value.strip():
            titles.add(" ".join(value.casefold().split()))
    return titles


def _counted_episodes(season) -> list:
    """Return a season's episodes, minus an episode 0 the index ignores."""
    if not isinstance(season, dict):
        return []
    episodes = [ep for ep in season.get("episodes", []) if isinstance(ep, dict)]
    if season.get("ignored_episode_0"):
        episodes = [ep for ep in episodes if ep.get("number") != 0]
    return episodes


def _distinctive_episode_titles(entry) -> set[str]:
    """Return the episode titles of *entry* that could identify the series."""
    titles = set()
    for season in (entry or {}).get("seasons", []):
        for ep in _counted_episodes(season):
            titles |= {t for t in _episode_titles(ep) if not _GENERIC_EPISODE_TITLE_RE.match(t)}
    return titles


def _episode_overlap(old_entry, new_entry) -> float:
    """Return the share of the old entry's episode titles the new entry also has.

    0.0 when the old entry has too few distinctive titles to say anything.
    Titles are compared as a set rather than by season and number, because a
    replacement page often renumbers -- a "Specials" season appears, or two
    seasons are folded into one -- while the episode titles stay the same.
    """
    old_titles = _distinctive_episode_titles(old_entry)
    if len(old_titles) < _EPISODE_EVIDENCE_MIN_TITLES:
        return 0.0
    return len(old_titles & _distinctive_episode_titles(new_entry)) / len(old_titles)


def _save_vanished_series_report(removed, index_file):
    """List the series just removed as gone from the site, for the user's own notes.

    *removed* holds (title, url, progress) per series. Written to
    data/vanished_series_report.json beside the index, replacing the last list.
    """
    if not index_file or not removed:
        return
    try:
        report_path = os.path.join(os.path.dirname(index_file), "vanished_series_report.json")
        report = {
            "generated": datetime.now().isoformat(),
            "count": len(removed),
            "entries": [{"title": title, "url": url, "progress": progress} for title, url, progress in removed],
        }
        atomic_write_json(report_path, report)
        print(f"  📄 The removed series are listed in {report_path}")
        logger.info("Removed-series list saved with %d entries to %s", len(removed), report_path)
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("Failed to save the removed-series list: %s", exc)


def _series_progress_line(entry: dict) -> str:
    """Return the same progress summary the scraper uses per series.

    Template when sub/wl are available:
      [seasons]: watched/total watched (Sub:{✓|✗} WL:{✓|✗})
    Template when they are not (e.g. BS.to):
      [seasons]: watched/total watched
    """
    total_seasons = entry.get("total_seasons", 0) or len(entry.get("seasons", []))
    total_eps = entry.get("total_episodes", 0)
    watched_eps = entry.get("watched_episodes", 0)
    if not total_eps and entry.get("seasons"):
        total_eps, watched_eps = get_episode_counts(entry)
    base = f"[{total_seasons}]: {watched_eps}/{total_eps} watched"
    has_sub = "subscribed" in entry
    has_wl = "watchlist" in entry
    if has_sub or has_wl:
        sub = "✓" if entry.get("subscribed") else "✗"
        wl = "✓" if entry.get("watchlist") else "✗"
        base += f" (Sub:{sub} WL:{wl})"
    return base


def _report_order(title):
    """Sort key for anything the change report lists, case-insensitively.

    Falls back to str() so a non-string key in a hand-edited index sorts
    rather than raising TypeError halfway through a scrape.
    """
    text = str(title)
    return (text.lower(), text)


def detect_changes(  # pylint: disable=too-many-branches
    old_data,
    new_data,
):
    """Detect changes between old and new data.

    Returns dict of change lists.
    Does not track 'removed series' because partial scrapes would
    incorrectly show all non-scraped series as removed.
    Handles missing/None fields safely.
    """
    changes = {
        "new_series": [],
        "new_episodes": [],
        "newly_watched": [],
        "newly_unwatched": [],
        "removed_episodes": [],
        "removed_seasons": [],
    }

    # Handle empty or invalid data
    if not old_data:
        old_data = []
    if not new_data:
        new_data = []

    if isinstance(old_data, list) or isinstance(new_data, list):
        old_entries = old_data if isinstance(old_data, list) else list(old_data.values())
        new_entries = new_data if isinstance(new_data, list) else list(new_data.values())
        key_of = _series_keyer(old_entries, new_entries)
        old_data = _key_series(old_entries, key_of)
        new_data = _key_series(new_entries, key_of)

    old_titles = set(old_data.keys())
    new_titles = set(new_data.keys())

    # New series (in scraped data but not in existing index)
    # Sorted, not raw set order. Python randomises string hashing per
    # process, so the same scrape listed its changes in a different order
    # every run -- and with the report paginated, the first page the user
    # actually reads before pressing q was a random sample of the set
    # rather than a stable, comparable list.
    for title in sorted(new_titles - old_titles, key=_report_order):
        if title:
            changes["new_series"].append(title)
            _flag_new_series_watched_episodes(title, new_data.get(title, {}), changes)

    # Episode changes for existing series
    for title in sorted(old_titles & new_titles, key=_report_order):
        _detect_episode_changes(
            title,
            old_data,
            new_data,
            changes,
        )

    return changes


def _flag_new_series_watched_episodes(title, new_series, changes):
    """Report the watched episodes a brand-new series arrives with.

    A series the index has never seen is expected to be unwatched. When the
    site already reports otherwise, those episodes are surfaced in the same
    category an existing series would use, so they reach the watched prompt
    instead of being adopted silently under [NEW SERIES].
    """
    if not new_series or not isinstance(new_series, dict):
        return
    for season in new_series.get("seasons", []):
        if not season or not isinstance(season, dict):
            continue
        s_label = season.get("season", "")
        for ep in season.get("episodes", []):
            if not ep or not isinstance(ep, dict):
                continue
            ep_num = ep.get("number")
            if ep_num is not None and ep.get("watched", False):
                changes["newly_watched"].append((title, s_label, ep_num))


def _detect_episode_changes(  # pylint: disable=too-many-branches
    title,
    old_data,
    new_data,
    changes,
):
    """Detect episode-level changes for a single series."""
    try:
        old_series = old_data.get(title, {})
        new_series = new_data.get(title, {})

        if not old_series or not isinstance(old_series, dict):
            return
        if not new_series or not isinstance(new_series, dict):
            return

        # Build old episode map
        old_eps = {}
        for season in old_series.get("seasons", []):
            if not season or not isinstance(season, dict):
                continue
            s_label = season.get("season", "")
            for ep in season.get("episodes", []):
                if not ep or not isinstance(ep, dict):
                    continue
                ep_num = ep.get("number")
                if ep_num is not None:
                    old_eps[(s_label, str(ep_num))] = bool(ep.get("watched", False))

        # Check new episodes and watch status changes
        new_eps: set[tuple[str, str]] = set()
        for season in new_series.get("seasons", []):
            if not season or not isinstance(season, dict):
                continue
            s_label = season.get("season", "")
            for ep in season.get("episodes", []):
                if not ep or not isinstance(ep, dict):
                    continue
                ep_num = ep.get("number")
                if ep_num is None:
                    continue
                ep_key = (s_label, str(ep_num))
                new_eps.add(ep_key)
                new_watched = bool(ep.get("watched", False))

                if ep_key not in old_eps:
                    changes["new_episodes"].append(
                        (title, s_label, ep_num),
                    )
                    if new_watched:
                        # No prior state existed to diff against, but the site
                        # already reports this brand-new episode as watched.
                        # Surface it as a watch change too, so it reaches the
                        # watched prompt instead of being adopted silently.
                        changes["newly_watched"].append(
                            (title, s_label, ep_num),
                        )
                elif old_eps[ep_key] != new_watched:
                    if not old_eps[ep_key] and new_watched:
                        changes["newly_watched"].append(
                            (title, s_label, ep_num),
                        )
                    elif old_eps[ep_key] and not new_watched:
                        changes["newly_unwatched"].append(
                            (title, s_label, ep_num),
                        )

        # Things the index has that this scrape did not return. This site's
        # merge used to union old and new episodes, so a removal could never
        # take effect at all -- the index kept episodes bs.to no longer lists,
        # unlike the sibling scrapers. Removals are now detected here and
        # applied only with the user's approval, which makes all three
        # projects behave the same way.
        old_labels = {
            season.get("season", "") for season in old_series.get("seasons", []) if season and isinstance(season, dict)
        }
        new_labels = {
            season.get("season", "") for season in new_series.get("seasons", []) if season and isinstance(season, dict)
        }
        for s_label in sorted(old_labels - new_labels):
            changes["removed_seasons"].append((title, s_label))
        for s_label, ep_num in sorted(set(old_eps) - new_eps):
            # A season that vanished entirely is reported as one season
            # removal, not as N separate episode removals.
            if s_label in new_labels:
                changes["removed_episodes"].append((title, s_label, ep_num))
    except Exception:  # pylint: disable=broad-exception-caught
        logger.debug(
            "Error detecting changes for '%s'",
            title,
            exc_info=True,
        )


def show_changes(
    changes,
    include_unwatched=True,
    include_watched=True,
    new_data=None,
):
    """Print formatted change summary with pagination."""
    if isinstance(new_data, list):
        new_data = _key_series(new_data)

    total = 0
    for k, v in changes.items():
        if k == "newly_unwatched" and not include_unwatched:
            continue
        if k == "newly_watched" and not include_watched:
            continue
        total += len(v)
    if total == 0:
        return 0

    print("\n" + "=" * 70)
    print("  CHANGES DETECTED")
    print("=" * 70)

    if changes["new_series"]:
        count = len(changes["new_series"])
        print(f"\n[NEW SERIES] ({count})")

        def format_new_series(title):
            """Format a new series entry for display."""
            if not new_data:
                return f"  + {title}"
            series = _find_series(new_data, title)
            if not series:
                return f"  + {title}"
            watched = series.get("watched_episodes", 0)
            total_ep = series.get("total_episodes", 0)
            return f"  + {title}: {watched}/{total_ep} watched"

        paginate_list(
            changes["new_series"],
            format_new_series,
        )

    if changes["new_episodes"]:
        ep_count = len(changes["new_episodes"])
        if new_data:
            grouped_lines = group_episodes_by_season(
                [(x[0], x[1], x[2]) for x in changes["new_episodes"]],
                new_data,
            )
            print(f"\n[NEW EPISODES] ({ep_count})")
            paginate_list(grouped_lines, lambda line: line)
        else:
            print(f"\n[NEW EPISODES] ({ep_count}) [ungrouped fallback]")
            paginate_list(
                changes["new_episodes"],
                lambda x: f"  + {x[0]} [{x[1]}] Ep {x[2]}",
            )

    if changes["newly_watched"] and include_watched:
        count = len(changes["newly_watched"])
        print(f"\n[NEWLY WATCHED] ({count} episodes)")
        watched_lines = group_episodes_by_season(
            changes["newly_watched"],
            new_data,
        )
        paginate_list(watched_lines, lambda line: line)

    if changes.get("newly_unwatched") and include_unwatched:
        count = len(changes["newly_unwatched"])
        print(f"\n[SITE REPORTS UNWATCHED] ({count} episodes)")
        unwatched_lines = group_episodes_by_season(
            changes["newly_unwatched"],
            new_data,
            prefix="[!]",
        )
        paginate_list(unwatched_lines, lambda line: line)

    print("\n" + "=" * 70)
    return total


def _cascade_declined_new_content(changes, allowed):
    """Drop state changes that belong to new content the user just declined.

    The existence gates run first. Once a new series or a new episode is
    refused, there is nothing left to decide about its watch or
    subscription state, so it must not appear in the prompts that follow.
    """
    if not allowed.get("new_series", True):
        refused = set(changes.get("new_series") or [])
        if refused:
            changes["newly_watched"] = [x for x in changes["newly_watched"] if x[0] not in refused]
            for key in ("newly_subscribed", "watchlist_added"):
                if key in changes:
                    changes[key] = [t for t in changes[key] if t not in refused]
    if not allowed.get("new_episodes", True):
        refused_eps = {tuple(x) for x in (changes.get("new_episodes") or [])}
        if refused_eps:
            changes["newly_watched"] = [x for x in changes["newly_watched"] if tuple(x) not in refused_eps]


def _prompt_watch_status_changes(  # pylint: disable=too-many-branches
    changes,
    new_dict,
    *,
    confirmed=False,
):
    """Prompt the user to confirm each category of change before it applies.

    confirmed: a second read of the site agreed with every change listed
    (_confirm_by_second_read); the prompts say so, and name what is gone as
    gone from the site rather than only missing from this scrape.

    Returns an `allowed` dict, the same shape the sibling scrapers use, so
    the three projects gate changes identically. Deletions default to False:
    if the user never answers, the index keeps what it has. Losing watch
    history to a bad scrape is far worse than carrying a stale episode for
    one more run.
    """
    allowed = {
        # Existence gates: they decide what enters the index at all, and are
        # asked before the state gates below. Declining one cascades -- there
        # is nothing left to ask about content that is not being added.
        # Readers default an ABSENT flag to True: only an explicit refusal
        # keeps content out, so a caller that predates these gates still
        # stores everything, exactly as it did before.
        # New series are settled on the site-changes screen before the diff
        # (_review_site_changes), so none reach this point; were one to, the
        # merge leaves it out and the next scrape shows it there.
        "new_series": False,
        "new_episodes": False,
        "watched": False,
        "unwatched": False,
        "episode_remove": False,
        "season_remove": False,
    }

    def noted(text):
        return f"(confirmed by a second read of the site · {text})" if confirmed else f"({text})"

    required = noted("manual confirmation required")

    def _show_and_confirm(header, items, formatter, prompt_text, note=required):
        print(f"\n{header}")
        print(f"   {note}")
        print("\n" + "-" * 70)
        for item in items:
            print(formatter(item))
        print("-" * 70)
        return term.confirm(f"\n{prompt_text} (y/n): ")

    if changes["new_episodes"]:
        count = len(changes["new_episodes"])
        logger.info("Prompting user to confirm adding %d new episodes.", count)
        grouped_new = defaultdict(list)
        for title, season, ep_num in changes["new_episodes"]:
            grouped_new[(title, season)].append(str(ep_num))
        new_ep_lines = [
            f"  [+] {title} [{season}]: episode(s) {', '.join(nums)}"
            for (title, season), nums in sorted(grouped_new.items())
        ]
        if _show_and_confirm(
            f"[NEW EPISODES] {count} episode(s) not yet in the index",
            new_ep_lines,
            lambda x: x,
            "Add these new episodes to the index?",
        ):
            allowed["new_episodes"] = True
            logger.info("User allowed new episodes.")
        else:
            print("  -> New episodes will NOT be added (offered again next scrape)")
            logger.info("User denied new episodes.")

    # Anything refused above drops out of the state prompts below.
    _cascade_declined_new_content(changes, allowed)

    if changes["newly_watched"]:
        count = len(changes["newly_watched"])
        logger.info(
            "Prompting user to confirm marking %d episodes as watched.",
            count,
        )
        grouped = defaultdict(list)
        for x in changes["newly_watched"]:
            grouped[(x[0], x[1])].append(x[2])

        def _fmt_watched(pair):
            (title, season), ep_nums = pair
            series = new_dict.get(title)
            total_in_season, watched_in_season = _get_season_stats(series, season)
            if total_in_season > 0:
                return f"  [+] {title} [{season}]: {watched_in_season}/{total_in_season} episodes"
            return f"  [+] {title} [{season}]: {len(ep_nums)} episode(s)"

        if _show_and_confirm(
            f"[OK] {count} episode(s) would change from UNWATCHED to WATCHED",
            list(grouped.items()),
            _fmt_watched,
            "Allow these episodes to be marked as WATCHED?",
            note=noted("manual confirmation required for all watched changes"),
        ):
            allowed["watched"] = True
            logger.info("User allowed watched changes.")
        else:
            print("  \u2192 Watched changes will be ignored (episodes stay unwatched)")
            logger.info("User denied watched changes.")

    if changes["newly_unwatched"]:
        count = len(changes["newly_unwatched"])
        logger.info(
            "Prompting user to confirm marking %d episodes as unwatched.",
            count,
        )
        grouped = defaultdict(list)
        for x in changes["newly_unwatched"]:
            grouped[(x[0], x[1])].append(x[2])

        def _fmt_unwatched(pair):
            (title, season), ep_nums = pair
            series = new_dict.get(title)
            total_in_season, watched_in_season = _get_season_stats(series, season)
            if total_in_season > 0:
                return f"  [!] {title} [{season}]: {watched_in_season}/{total_in_season} episodes"
            return f"  [!] {title} [{season}]: {len(ep_nums)} episode(s)"

        if _show_and_confirm(
            f"[WARN] {count} episode(s) would change from WATCHED to UNWATCHED",
            list(grouped.items()),
            _fmt_unwatched,
            "Allow these episodes to be marked as UNWATCHED?",
            note=noted("manual confirmation required for all unwatched changes"),
        ):
            allowed["unwatched"] = True
            logger.info("User allowed unwatched changes.")
        else:
            print("  \u2192 Unwatched changes will be ignored (episodes stay watched)")
            logger.info("User denied unwatched changes.")

    if changes.get("removed_episodes"):
        grouped_removed = defaultdict(list)
        for title, season, ep_num in changes["removed_episodes"]:
            grouped_removed[(title, season)].append(str(ep_num))
        removed_ep_lines = [
            f"  [-] {title} [{season}]: episode(s) {', '.join(nums)}"
            for (title, season), nums in sorted(grouped_removed.items())
        ]
        where = "are gone from the site" if confirmed else "are in the index but NOT in this scrape"
        if _show_and_confirm(
            f"[WARN] {len(changes['removed_episodes'])} episode(s) {where}",
            removed_ep_lines,
            lambda x: x,
            "DELETE these episodes from the index?",
        ):
            allowed["episode_remove"] = True
            logger.info("User allowed episode removals.")
        else:
            print("  -> Episodes will be KEPT in the index (nothing deleted)")
            logger.info("User denied episode removals.")

    if changes.get("removed_seasons"):
        removed_season_lines = [
            f"  [-] {title}: season {season}" for title, season in sorted(changes["removed_seasons"])
        ]
        where = "are gone from the site" if confirmed else "are in the index but NOT in this scrape"
        if _show_and_confirm(
            f"[WARN] {len(changes['removed_seasons'])} season(s) {where}",
            removed_season_lines,
            lambda x: x,
            "DELETE these whole seasons from the index?",
            note=(
                "(confirmed by a second read and by each season's own page · manual confirmation required)"
                if confirmed
                else "(manual confirmation required)"
            ),
        ):
            allowed["season_remove"] = True
            logger.info("User allowed season removals.")
        else:
            print("  -> Seasons will be KEPT in the index (nothing deleted)")
            logger.info("User denied season removals.")

    return allowed


_SCALARS = {str, int, float, bool, type(None)}

# Mirrors copy.deepcopy's own signature: the copy has the type of the original.
# Without this the return widens to dict | list | Any, and every later
# subscript of the merged index is flagged as a possible list index.
_Copyable = TypeVar("_Copyable")


def fast_copy(x: _Copyable) -> _Copyable:
    """Deep copy JSON-like data faster, fall back to copy.deepcopy otherwise.

    Dicts and lists are rebuilt recursively so the result is never aliased.
    JSON scalars are immutable and returned as-is. Anything else (tuples,
    sets, dates, custom objects) is handed to copy.deepcopy so behaviour is
    identical to the original implementation for every possible input.

    The body works through a deliberately untyped alias: the signature's
    promise -- the copy has the type of the original -- is one a checker
    cannot verify from a freshly built dict or list, and stating it this way
    keeps that promise without scattering casts through the recursion.
    """
    value: Any = x
    copied: Any
    if type(value) is dict:
        copied = {k: fast_copy(v) for k, v in value.items()}
    elif type(value) is list:
        copied = [fast_copy(v) for v in value]
    elif type(value) in _SCALARS:
        copied = value
    else:
        copied = copy.deepcopy(value)
    return copied


def _merge_series_data(
    old_data,
    new_dict,
    allowed,
):
    """Merge new scraped data into the existing index.

    Preserves all existing series and only applies watched/unwatched
    flips when the corresponding flag is True.
    Returns merged dict {title: series}.
    """
    # Both inputs are copied first. The merge resolves each episode's watch
    # flag by writing it back into the new entry, so without this the caller's
    # own data came back rewritten -- merging the same scrape twice gave a
    # different answer the second time, and series_data was quietly altered.
    old_data = fast_copy(old_data)
    new_dict = fast_copy(new_dict)
    if isinstance(old_data, list):
        merged = _key_series(old_data, _series_keyer(old_data, new_dict.values()))
    else:
        merged = dict(old_data)

    for title, new_entry in new_dict.items():
        if title not in merged:
            if not allowed.get("new_series", True):
                # The user declined to add this series, so the index stays
                # unaware of it and the next scrape offers it again.
                continue
            if not allowed.get("watched"):
                # The series is being added, but the watch state it arrived
                # with was not approved, so it starts from the expected
                # default. The next scrape offers that state again.
                for season in new_entry.get("seasons", []):
                    if not season or not isinstance(season, dict):
                        continue
                    for ep in season.get("episodes", []):
                        if ep and isinstance(ep, dict):
                            ep["watched"] = False
                    sync_season_counts(season)
            # Derive the counters from the episode lists rather than trusting
            # the fields the scrape carried in -- the lists are the
            # authoritative record and may have just been rewritten.
            total_eps, watched_eps = get_episode_counts(new_entry)
            new_entry["total_episodes"] = total_eps
            new_entry["watched_episodes"] = watched_eps
            new_entry["unwatched_episodes"] = total_eps - watched_eps
            now = datetime.now().isoformat()
            new_entry["added_date"] = now
            new_entry["last_updated"] = now
            new_dur = new_entry.get("scrape_duration_seconds")
            if isinstance(new_dur, (int, float)) and new_dur > 0:
                new_entry["avg_scrape_seconds"] = round(new_dur, 3)
            merged[title] = _order_series_entry(new_entry)
            continue

        _merge_existing_series(
            merged,
            title,
            new_entry,
            allowed,
        )

    return merged


def _merge_existing_series(  # pylint: disable=too-many-locals
    merged,
    title,
    new_entry,
    allowed,
):
    """Merge a single new series entry into existing data."""
    old_entry = merged[title]
    old_seasons = {s.get("season"): s for s in old_entry.get("seasons", [])}

    for new_season in new_entry.get("seasons", []):
        season_label = new_season.get("season")
        if season_label in old_seasons:
            old_eps = {
                str(ep.get("number")): ep
                for ep in old_seasons[season_label].get(
                    "episodes",
                    [],
                )
            }
            seen_new: set[str] = set()
            for new_ep in new_season.get("episodes", []):
                ep_num = str(new_ep.get("number"))
                if ep_num in old_eps:
                    old_w = old_eps[ep_num].get(
                        "watched",
                        False,
                    )
                    new_w = new_ep.get("watched", False)
                    if allowed.get("watched") and not old_w and new_w:
                        new_ep["watched"] = True
                    elif allowed.get("unwatched") and old_w and not new_w:
                        new_ep["watched"] = False
                    else:
                        new_ep["watched"] = old_w
                else:
                    # An episode the index has never seen. It enters only if
                    # the user approved new episodes, and it enters unwatched
                    # unless they also approved the watched change it arrived
                    # with.
                    if not allowed.get("new_episodes", True):
                        continue
                    if new_ep.get("watched", False) and not allowed.get("watched"):
                        new_ep["watched"] = False
                old_eps[ep_num] = new_ep
                seen_new.add(ep_num)
            if allowed.get("episode_remove", False):
                # This site's merge used to union old and new episodes, so an
                # episode bs.to had dropped could never leave the index -- the
                # sibling scrapers replace from the new scrape instead. Now the
                # user decides, and the default is still to keep.
                old_eps = {num: ep for num, ep in old_eps.items() if num in seen_new}
            old_seasons[season_label]["episodes"] = sorted(
                old_eps.values(),
                key=_episode_order,
            )
            # The episode list above was just rebuilt; refresh this season's
            # derived counters so they cannot drift away from it.
            sync_season_counts(old_seasons[season_label])
        else:
            # A season the index has never seen. Its episodes are new episodes
            # like any other and pass the same two gates: they enter only if
            # the user approved new episodes, and enter unwatched unless the
            # watched state was approved too. A new season used to skip both,
            # so declining "Add these new episodes?" still added the whole
            # season, watched flags and all.
            approved = []
            for ep in new_season.get("episodes", []):
                if not allowed.get("new_episodes", True):
                    continue
                if isinstance(ep, dict) and ep.get("watched", False) and not allowed.get("watched"):
                    ep["watched"] = False
                approved.append(ep)
            if new_season.get("episodes") and not approved:
                # Nothing of it was approved: leave the season out, so the
                # next scrape offers it again.
                continue
            new_season["episodes"] = approved
            sync_season_counts(new_season)
            old_seasons[season_label] = new_season

    new_labels = {season.get("season") for season in new_entry.get("seasons", [])}
    if allowed.get("season_remove", False) and (new_labels or new_entry.get("_seasons_agreed")):
        # `new_labels` must be non-empty: a series whose scrape failed arrives
        # here with no seasons at all, and that is a failed request, not the
        # site having deleted the whole show. A series the second read agreed
        # on is the exception (_agreed_series).
        old_seasons = {label: season for label, season in old_seasons.items() if label in new_labels}
    old_entry["seasons"] = list(old_seasons.values())
    old_entry["total_seasons"] = len(old_entry["seasons"])
    total_eps, watched_eps = get_episode_counts(old_entry)
    old_entry["watched_episodes"] = watched_eps
    old_entry["total_episodes"] = total_eps
    old_entry["unwatched_episodes"] = old_entry["total_episodes"] - old_entry["watched_episodes"]
    old_entry["url"] = new_entry.get(
        "url",
        old_entry.get("url"),
    )
    old_entry["last_updated"] = datetime.now().isoformat()
    # EMA-update per-series scrape timing (70% old / 30% new)
    new_dur = new_entry.get("scrape_duration_seconds")
    if isinstance(new_dur, (int, float)) and new_dur > 0:
        old_avg = old_entry.get("avg_scrape_seconds")
        if isinstance(old_avg, (int, float)) and old_avg > 0:
            old_entry["avg_scrape_seconds"] = round(old_avg * 0.7 + new_dur * 0.3, 3)
            # Also preserve the actual scrape duration from this scrape
            old_entry["scrape_duration_seconds"] = new_dur
        else:
            old_entry["avg_scrape_seconds"] = round(new_dur, 3)
            old_entry["scrape_duration_seconds"] = new_dur
    merged[title] = _order_series_entry(old_entry)


def _find_title_renames(old_data, new_dict):
    """Return (old_key, new_key) for each series the site renamed but kept at its link.

    A site fixes a typo in a title, or swaps it for another language's, without
    touching the link. Keyed by title, the scrape then read the series as a
    brand-new one and added it beside its old entry: the sibling s.to index
    held /serie/die-minverva-akademie twice, as "Die Minverva-Akademie" and
    "Die Minerva-Akademie", and only the duplicate-slug prompt noticed.

    Only unambiguous pairs are returned: the slug belongs to exactly one index
    entry this scrape did not also return under its own title. When the index
    already holds the slug more than once, the scrape's copy stays a new series
    and the duplicate-slug prompt settles it.
    """
    old_by_slug = defaultdict(list)
    for key, entry in old_data.items():
        slug = _extract_slug(entry)
        if slug and key not in new_dict:
            old_by_slug[slug].append(key)
    new_by_slug = defaultdict(list)
    for key, entry in new_dict.items():
        slug = _extract_slug(entry)
        if slug and key not in old_data:
            new_by_slug[slug].append(key)
    renames = [
        (old_by_slug[slug][0], new_keys[0])
        for slug, new_keys in new_by_slug.items()
        if len(new_keys) == 1 and len(old_by_slug.get(slug, ())) == 1
    ]
    return sorted(renames, key=lambda pair: _report_order(pair[1]))


def _gone_page_states(scraper, missing):
    """Read the page of each series missing from the site's list once; return {key: (state, url)}.

    The list is one page and can come back short; a series page is the series
    itself. state is "open" when the page is still served at its own link (the
    series is on the site, just not in its list), "moved" when the link now
    leads to another series (url is where), "gone" when the site says the
    series does not exist or sends the link to a page that is no series, and
    "unknown" when the check could not tell -- a timeout, a 5xx, a failed
    sign-in. Without a scraper nothing can be read, and the list decides.
    """
    if not missing:
        return {}
    if scraper is None:
        return dict.fromkeys(missing, ("gone", None))
    urls = {key: entry.get("url") or entry.get("link", "") for key, entry in missing.items()}
    print(f"\n→ {len(missing)} indexed series are not in the site's list; checking their pages...")
    try:
        # asyncio.run: the save is only reached from the synchronous CLI path
        # (main._run_scrape_and_save), so no event loop is running here.
        pages = asyncio.run(scraper.check_series_pages(sorted({url for url in urls.values() if url})))
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning("Checking %d series page(s) failed: %s", len(urls), exc)
        print(f"  ✗ The pages could not be checked: {exc}")
        pages = {}
    states = {}
    for key, url in urls.items():
        info = pages.get(url) or {}
        if info.get("reachable"):
            landed = _extract_slug({"url": info.get("final_url") or url})
            if landed == _extract_slug({"url": url}):
                states[key] = ("open", url)
            elif landed:
                states[key] = ("moved", info["final_url"])
            else:
                states[key] = ("gone", None)
        elif info.get("gone"):
            states[key] = ("gone", None)
        else:
            states[key] = ("unknown", None)
    return states


def _probable_successors(gone, added, moved):
    """Return {gone key: added key} for each gone series that seems to live on as a new one.

    Only a hint on the site-changes screen; nothing is carried over. A link
    that now redirects to one of the new series names it outright. Otherwise a
    new series qualifies on its title (a score of at least 0.75) or on its
    episodes -- nearly all of the gone entry's distinctive episode titles --
    and episode evidence outranks a title-only match, since a similar name is
    common and the same episode list is not. Each new series is named for at
    most one gone entry.
    """
    added_by_slug = {_extract_slug(entry): key for key, entry in added.items()}
    successors = {}
    for key, url in moved.items():
        target = added_by_slug.get(_extract_slug({"url": url}))
        if target is not None and target not in successors.values():
            successors[key] = target
    for key, entry in gone.items():
        if key in successors:
            continue
        taken = set(successors.values())
        best, best_rank = None, None
        for new_key, new_entry in added.items():
            if new_key in taken:
                continue
            score = _score_match(
                entry.get("title", key),
                entry.get("url") or entry.get("link", ""),
                new_entry.get("title", new_key),
                new_entry.get("url") or new_entry.get("link", ""),
            )
            by_episodes = _episode_overlap(entry, new_entry) >= _EPISODE_EVIDENCE_FLOOR
            if score < 0.75 and not by_episodes:
                continue
            rank = (by_episodes, score)
            if best_rank is None or rank > best_rank:
                best, best_rank = new_key, rank
        if best is not None:
            successors[key] = best
    return successors


def _apply_site_changes(index_manager, old_data, new_dict, added, gone, renames):
    """Write the site-changes screen's y in one save; False if nothing was saved."""
    now = datetime.now().isoformat()
    gone_ids = {id(entry) for entry in gone.values()}
    renamed = {id(old_data[old_key]): new_dict[new_key] for old_key, new_key in renames}
    entries = []
    for entry in index_manager.series_index.values():
        if id(entry) in gone_ids:
            continue
        site_entry = renamed.get(id(entry))
        if site_entry is not None:
            entry = dict(entry, title=site_entry.get("title", entry.get("title")))
        entries.append(entry)
    entries.extend(_new_index_entry(entry, now) for entry in added.values())
    previous = index_manager.series_index
    index_manager.series_index = _key_series(entries)
    if index_manager.save_index():
        return True
    index_manager.series_index = previous
    return False


def _review_site_changes(index_manager, new_entries, catalogue_slugs=None, scraper=None):
    """Show what the site added, dropped and renamed; one y applies all of it.

    The site is the record and the index mirrors it. Every save comes through
    here first, and one screen lists:

      + series this run read that the index does not hold yet -- added as the
        site shows them: episodes and watched state;
      - with *catalogue_slugs*, the site's full list from a run that fetched
        it: indexed series that list no longer names -- removed;
      ~ series the site renamed at the same link -- the title follows the
        site and the watch history stays, since it is the same entry.

    A series missing from the list is read once at its own page first
    (_gone_page_states). One that still opens is kept and named in a note, as
    is one whose page could not be checked; one whose link now leads to
    another series is listed as gone, "moved to" it. A gone series that looks
    like one of the new ones gets a "probably now" hint -- a hint only,
    nothing is carried over.

    One answer covers the screen. y writes it in one save. n, end of input or
    a run of unusable answers leave the index exactly as it was, and the next
    scrape shows the same screen again -- the answer for a run that read the
    site while it was having problems.

    Returns (settled, outcome). settled holds the ids of the *new_entries*
    decided here, for the caller to drop before the diff: on y the new series
    (saved as scraped), otherwise the new series and the renamed copies (not
    taken over, so not merged either). On y a renamed copy stays, to be
    diffed against its entry under the new title. outcome is "none" (nothing
    to decide), "applied", "declined", or "unsaved" when the write was
    refused -- the file on disk was not what this session loaded, and the
    user kept it.
    """
    old_entries = list(index_manager.series_index.values())
    key_of = _series_keyer(old_entries, new_entries)
    old_data = _key_series(old_entries, key_of)
    new_dict = _key_series(new_entries, key_of)

    renames = _find_title_renames(old_data, new_dict)
    renamed_keys = {new_key for _, new_key in renames}
    added = {key: entry for key, entry in new_dict.items() if key not in old_data and key not in renamed_keys}

    missing = {}
    if catalogue_slugs is not None:
        for key, entry in old_data.items():
            slug = _extract_slug(entry)
            if slug and slug not in catalogue_slugs:
                missing[key] = entry
    states = _gone_page_states(scraper, missing)
    gone = {key: entry for key, entry in missing.items() if states[key][0] in ("gone", "moved")}
    moved = {key: states[key][1] for key in gone if states[key][0] == "moved"}
    kept = sorted((key for key in missing if states[key][0] == "open"), key=_report_order)
    unchecked = sorted((key for key in missing if states[key][0] == "unknown"), key=_report_order)

    def url_of(entry):
        return entry.get("url") or entry.get("link", "")

    if kept:
        print(f"\n  ℹ {len(kept)} series not in the site's list, but their page still opens -- kept in the index:")
        for key in kept:
            print(f"    • {key}  {url_of(missing[key])}")
    if unchecked:
        print(
            f"\n  ⚠ {len(unchecked)} series not in the site's list whose page could not be checked "
            "-- kept, checked again next scrape:"
        )
        for key in unchecked:
            print(f"    • {key}  {url_of(missing[key])}")

    if not (added or gone or renames):
        if catalogue_slugs is not None and not unchecked:
            print("\n✓ Index and site are in sync: no new series, none gone.")
        return set(), "none"

    rule = "─" * 70
    counts = [f"{len(added)} new"] if added else []
    counts += [f"{len(gone)} gone"] if gone else []
    counts += [f"{len(renames)} renamed"] if renames else []
    print(f"\n{rule}\n  Changes on the site: {', '.join(counts)}\n{rule}")
    width = min(60, max(len(str(key)) for key in [*added, *gone, *(old for old, _ in renames)]))
    if added:
        print("\n  + New on the site (added to the index):")
        for key in sorted(added, key=_report_order):
            print(f"    + {key:<{width}}  {_series_progress_line(added[key])}")
    if gone:
        successors = _probable_successors(gone, added, moved)
        print("\n  − Gone from the site (removed from the index):")
        for key in sorted(gone, key=_report_order):
            print(f"    − {key:<{width}}  {_series_progress_line(gone[key])}")
            print(f"        {url_of(gone[key])}")
            label = "moved to" if key in moved else "probably now"
            if key in successors:
                successor = successors[key]
                print(f"        {label}: {successor}  {_series_progress_line(added[successor])}")
            elif key in moved:
                print(f"        {label}: {moved[key]}")
    if renames:
        print("\n  ~ Renamed on the site, same link (title updated, watch history kept):")
        for old_key, new_key in renames:
            print(f"    ~ {old_key} → {new_dict[new_key].get('title', new_key)}")
    print(f"\n{rule}")
    print("  y = the index takes all of this over · n = nothing changes, shown again next scrape")

    declined = {id(entry) for entry in added.values()} | {id(new_dict[key]) for key in renamed_keys}
    if not term.confirm("Apply to the index? (y/n): "):
        print("  → Nothing changed; the next scrape shows this again.")
        logger.info("Site changes declined: %s", ", ".join(counts))
        return declined, "declined"
    if not _apply_site_changes(index_manager, old_data, new_dict, added, gone, renames):
        return declined, "unsaved"
    print(f"  ✓ Index updated: {', '.join(counts)}.")
    logger.info(
        "Site changes applied: added %s, removed %s, renamed %s",
        sorted(added, key=_report_order)[:10],
        sorted(gone, key=_report_order)[:10],
        renames[:10],
    )
    if gone:
        _save_vanished_series_report(
            [(entry.get("title", key), url_of(entry), _series_progress_line(entry)) for key, entry in gone.items()],
            index_manager.index_file,
        )
    return {id(entry) for entry in added.values()}, "applied"


# ── Second read: a change counts only when two reads of the site agree ──────

# Series fields a change can name. Each takes the first read's value only when
# the second read gives the same one. bs.to records none of them (it has no
# subscribe or watchlist feature); they are named so the three projects stay
# alike.
_SERIES_FIELDS = ("subscribed", "watchlist", "title_ger", "title_eng")

# How the note of unconfirmed changes names each kind.
_EPISODE_CHANGE_WORDS = {
    "new_episodes": "new episode(s)",
    "newly_watched": "now watched",
    "newly_unwatched": "now unwatched",
    "removed_episodes": "removed episode(s)",
}
_SERIES_CHANGE_WORDS = {
    "newly_subscribed": "Sub ✗→✓",
    "newly_unsubscribed": "Sub ✓→✗",
    "watchlist_added": "WL ✗→✓",
    "watchlist_removed": "WL ✓→✗",
    "title_ger_changed": "German title",
    "title_eng_changed": "English title",
}


def _change_count(changes):
    """How many changes *changes* names for series the index holds; new series are settled before the diff."""
    return sum(len(items) for category, items in changes.items() if category != "new_series")


def _changed_series(changes, old_data):
    """The keys of the indexed series that *changes* names, in report order."""
    keys = set()
    for category, items in changes.items():
        if category == "new_series":
            continue
        keys.update(item[0] if isinstance(item, tuple) else item for item in items)
    return sorted((key for key in keys if key in old_data), key=_report_order)


def _same_row(first, second):
    """True when two reads show an episode the same way: both leave it out, or both list it, equally watched."""
    if first is None or second is None:
        return first is None and second is None
    return bool(first.get("watched", False)) == bool(second.get("watched", False))


def _agreed_season(old_season, first, second):
    """One season as both reads agree on it, episode by episode; the index's row wherever they differ.

    An episode both reads list but mark differently exists either way: it
    keeps the index's row, or, when the index has none yet, comes in as the
    first read's row unwatched -- only its watched mark waits. The episode-0
    ignore flag follows the reads only where they agree on it.
    """
    old_eps = {str(ep.get("number")): ep for ep in (old_season or {}).get("episodes", [])}
    first_eps = {str(ep.get("number")): ep for ep in first.get("episodes", [])}
    second_eps = {str(ep.get("number")): ep for ep in second.get("episodes", [])}
    episodes = []
    for number in dict.fromkeys([*first_eps, *old_eps, *second_eps]):
        row, other = first_eps.get(number), second_eps.get(number)
        if not _same_row(row, other):
            if row is not None and other is not None and number not in old_eps:
                row = dict(row, watched=False)
            else:
                row = old_eps.get(number)
        if row is not None:
            episodes.append(fast_copy(row))
    episodes.sort(key=_episode_order)
    season_entry: dict = dict(first)
    season_entry["episodes"] = episodes
    if bool(first.get("ignored_episode_0")) != bool(second.get("ignored_episode_0")):
        if (old_season or {}).get("ignored_episode_0"):
            season_entry["ignored_episode_0"] = True
        else:
            season_entry.pop("ignored_episode_0", None)
    sync_season_counts(season_entry)
    return season_entry


def _agreed_series(old_entry, first, second, season_pages=None):
    """One series as two reads of it agree; the index's own state wherever they differ.

    An episode keeps the first read's row when both reads list it equally
    watched, and stays out when both leave it out; otherwise the index's row
    stands, or no row where the index has none. A season both reads list is
    rebuilt that way. A season only one read lists stays as the index has it.
    A season both reads leave out goes only when its own page lists no
    episodes either -- *season_pages* maps its label to that page's episode
    count, None when the page could not tell -- and otherwise stays as the
    index has it; a new season none of whose episodes the reads agree on is
    left out. Sub/WL and titles take the first read's value only when the
    second read gives the same one and neither read is unknown (None).

    Returns (entry, kept), kept mapping each season both reads left out but
    its own page kept to that page's answer.
    """
    season_pages = season_pages or {}
    old_seasons = {s.get("season"): s for s in old_entry.get("seasons", [])}
    first_seasons = {s.get("season"): s for s in first.get("seasons", [])}
    second_seasons = {s.get("season"): s for s in second.get("seasons", [])}
    seasons = []
    kept = {}
    for label in dict.fromkeys([*first_seasons, *old_seasons, *second_seasons]):
        if label in first_seasons and label in second_seasons:
            agreed = _agreed_season(old_seasons.get(label), first_seasons[label], second_seasons[label])
            read_rows = first_seasons[label].get("episodes") or second_seasons[label].get("episodes")
            if label not in old_seasons and read_rows and not agreed["episodes"]:
                # A new season the reads agree on no episode of: nothing of it
                # is confirmed, and an empty season would enter unasked.
                continue
            seasons.append(agreed)
        elif label not in old_seasons:
            continue
        elif label in first_seasons or label in second_seasons:
            seasons.append(fast_copy(old_seasons[label]))
        elif season_pages.get(label) != 0:
            kept[label] = season_pages.get(label)
            seasons.append(fast_copy(old_seasons[label]))
    entry: dict = dict(first)
    entry["seasons"] = seasons
    # Built from two reads, so even an empty season list is the site's answer,
    # not a failed scrape; the merge applies an approved season removal then.
    entry["_seasons_agreed"] = True
    for field in _SERIES_FIELDS:
        value = first.get(field)
        if value is None or value != second.get(field):
            # Unknown in a read (a button the page did not show), or two
            # reads that differ: the index's value stands.
            if field in old_entry:
                entry[field] = old_entry[field]
            else:
                entry.pop(field, None)
    total, watched = get_episode_counts(entry)
    entry["total_seasons"] = len(seasons)
    entry["total_episodes"] = total
    entry["watched_episodes"] = watched
    entry["unwatched_episodes"] = total - watched
    return entry, kept


def _unconfirmed_lines(before, after, kept_seasons, unread):
    """One line per change *before* lists that *after* does not, grouped by series and season.

    Changes of a series in *unread* are left out: that series gets its own
    line elsewhere.
    """
    lines = []
    grouped = defaultdict(list)
    for category, words in _EPISODE_CHANGE_WORDS.items():
        confirmed = set(after.get(category, []))
        for title, label, number in before.get(category, []):
            if (title, label, number) not in confirmed and title not in unread:
                grouped[(title, label, words)].append(str(number))
    for (title, label, words), numbers in sorted(grouped.items(), key=lambda kv: (_report_order(kv[0][0]), kv[0][1:])):
        lines.append(f"    • {title} [{label}]: {words} {', '.join(numbers)}")
    confirmed_seasons = set(after.get("removed_seasons", []))
    for title, label in sorted(before.get("removed_seasons", []), key=lambda x: (_report_order(x[0]), x[1])):
        if (title, label) in confirmed_seasons or title in unread:
            continue
        if (title, label) not in kept_seasons:
            why = "the two reads disagree"
        elif kept_seasons[(title, label)] is None:
            why = "its own page could not be checked"
        else:
            why = f"its own page still lists {kept_seasons[(title, label)]} episode(s)"
        lines.append(f"    • {title}: season {label} gone -- not confirmed, {why}")
    for category, words in _SERIES_CHANGE_WORDS.items():
        confirmed = set(after.get(category, []))
        for item in before.get(category, []):
            title = item[0] if isinstance(item, tuple) else item
            if item not in confirmed and title not in unread:
                lines.append(f"    • {title}: {words}")
    return lines


def _hold_for_retry(scraper, entries, reasons):
    """Put series whose changes could not be confirmed on the scraper's failed list.

    The retry option reads that list. A retry run has already taken the
    series off it on the first read's success, so without this the changes
    would wait for the next scrape that happens to include the series.
    """
    for key, entry in entries.items():
        scraper.failed_links.append(
            {
                "url": entry.get("url", ""),
                "title": entry.get("title", key),
                "link": entry.get("link", ""),
                "reason": f"second read: {reasons[key]}",
            }
        )
    scraper.save_failed_series()


def _confirm_by_second_read(scraper, old_data, new_dict, changes, also=()):
    """Read every changed series a second time; keep only the changes both reads agree on.

    Returns (new_dict, changes, held). Without a scraper nothing can be read
    again: the first read decides, as it always did, and held is None.
    Otherwise every indexed series with a change is scraped once more
    (scraper.read_again), every season from its own page, and rebuilt from
    what the two reads agree on (_agreed_series); a season both reads leave
    out is also read at its own address. A series the second read could not
    read keeps the index's state entirely, and so does every series when the
    second read cannot sign in; those series go on the failed list for the
    retry option. *also* names further series to read again (episode-0
    housekeeping, which changes does not list). The changes are then detected afresh, so the
    prompts list only confirmed ones; held is how many were not. Each is named
    on screen -- or, when the second read failed outright, counted in one
    line. Those stay as the index has them, and the next scrape looks at them
    again.
    """
    keys = sorted(
        set(_changed_series(changes, old_data)) | {key for key in also if key in old_data and key in new_dict},
        key=_report_order,
    )
    if scraper is None:
        return new_dict, changes, None
    if not keys:
        return new_dict, changes, 0
    before = _change_count(changes)
    season_urls = {}
    for title, label in changes.get("removed_seasons", []):
        for old_season in old_data[title].get("seasons", []):
            if old_season.get("season") == label and old_season.get("url"):
                season_urls[(title, label)] = old_season["url"]
    print(f"\n→ {len(keys)} series have changes; reading them a second time to confirm the changes...")
    failure = None
    try:
        # asyncio.run: as in _gone_page_states, no event loop runs here.
        results, pages = asyncio.run(
            scraper.read_again([new_dict[key] for key in keys], sorted(set(season_urls.values())))
        )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning("Second read of %d changed series failed: %s", len(keys), exc)
        failure = exc
        results, pages = {}, {}
    agreed = dict(new_dict)
    unread = {}
    kept_seasons = {}
    for key in keys:
        first = new_dict[key]
        second = results.get(first.get("url") or first.get("link", ""))
        if not second or second.get("_error"):
            # Nothing of this series is confirmed: it stays out of the merge.
            del agreed[key]
            unread[key] = (second or {}).get("_error_reason") or str(failure or "not read")
            continue
        labels = {label: pages.get(url) for (title, label), url in season_urls.items() if title == key}
        agreed[key], kept = _agreed_series(old_data[key], first, second, labels)
        kept_seasons.update({(key, label): count for label, count in kept.items()})
    if unread:
        _hold_for_retry(scraper, {key: new_dict[key] for key in unread}, unread)
    confirmed = detect_changes(old_data, agreed)
    held = before - _change_count(confirmed)
    logger.info("Second read: %d of %d change(s) confirmed, %d series not read", before - held, before, len(unread))
    if failure is not None:
        print(
            f"  ✗ The second read failed ({failure}): no change could be confirmed. "
            f"The index keeps all {before} as they are; the {len(unread)} series are on the failed list."
        )
        return agreed, confirmed, held
    print(f"  ✓ Confirmed by the second read: {before - held} of {before} change(s).")
    lines = _unconfirmed_lines(changes, confirmed, kept_seasons, unread)
    if lines:
        print("\n  ⚠ Not confirmed -- kept as the index has them, looked at again next scrape:")
        paginate_list(lines, lambda line: line)
    if unread:
        print(
            f"\n  ⚠ {len(unread)} series could not be read a second time -- their changes wait, "
            "and they are on the failed list:"
        )
        paginate_list(
            sorted(unread, key=_report_order),
            lambda key: f"    • {key}  {new_dict[key].get('url') or new_dict[key].get('link', '')}  ({unread[key]})",
        )
    return agreed, confirmed, held


def confirm_and_save_changes(new_data, description="data", index_manager=None, *, catalogue_slugs=None, scraper=None):
    """Settle what the site added, dropped and renamed, then confirm the rest by category, merge and save.

    The first step is the site-changes screen (_review_site_changes): new
    series, series gone from the site and same-link renames, on one y/n. What
    is left -- episodes and watched state of series the index already holds --
    is diffed and confirmed category by category.

    `index_manager` is the seam the sibling projects have always had: pass one
    and this reads and writes through it instead of touching the real index on
    disk. Without it a test or a script that only meant to inspect the prompts
    would merge into the live index -- which is exactly what happened once.

    Args:
        catalogue_slugs: the slugs of the site's full series list, when this
            run fetched it. Only then can a series be found gone from the site.
        scraper: this run's scraper, to read a gone series' own page once and
            to read every changed series a second time before its changes are
            shown (_confirm_by_second_read). Without one the first read decides.

    Returns (saved: bool, changes: dict | None): saved is True when the
    changes were saved or there were none, False when they were declined,
    could not be saved, or all wait on a second read that did not confirm
    them; changes is the diff of the series the index already
    held, None when nothing was diffed.
    """
    # Through an IndexManager either way. Without one this read the file raw:
    # an unreadable index came back as an empty list -- no backup tried -- so
    # every scraped series looked new, and the save then wrote that run's few
    # series over the whole file. The manager restores from a backup, keeps
    # entries it cannot use, and asks before replacing a file it could not
    # read or that changed since (IndexManager.save_index).
    if index_manager is None:
        index_manager = IndexManager(SERIES_INDEX_FILE)

    new_entries = list(new_data if isinstance(new_data, list) else dict(new_data).values())
    skipped_errors = [s for s in new_entries if isinstance(s, dict) and s.get("_error")]
    # A catalogue stub is not a scrape result: keyed by title it would shadow
    # the real entry for the same series, and on its own it would be added as
    # a series with no episodes. See _is_scrape_result.
    skipped_stubs = [s for s in new_entries if isinstance(s, dict) and not s.get("_error") and not _is_scrape_result(s)]
    new_entries = [s for s in new_entries if _is_scrape_result(s)]

    if skipped_errors:
        print(f"\n⚠ Skipping {len(skipped_errors)} failed/error series from save.")
        logger.warning("Skipped %d error series from save.", len(skipped_errors))
    if skipped_stubs:
        print(f"\n⚠ Skipping {len(skipped_stubs)} series that were listed but never scraped.")
        logger.warning(
            "Skipped %d unscraped catalogue entries from save: %s",
            len(skipped_stubs),
            [s.get("title") for s in skipped_stubs][:10],
        )

    # Settled before the diff, so only series the index already holds are
    # left to it: a renamed series not matched to its entry here would be
    # diffed as a new series and saved as a second copy of the same link.
    settled, outcome = _review_site_changes(index_manager, new_entries, catalogue_slugs, scraper)
    if outcome == "unsaved":
        # The file on disk was not what this session loaded and the user kept
        # it; the merge below would only ask the same question again.
        return False, None
    new_entries = [entry for entry in new_entries if id(entry) not in settled]
    if not new_entries:
        return outcome != "declined", None

    # One keyer over both sides: a series the scrape brings in under a title
    # the index already uses gets its slug in the key on both sides, so it is
    # diffed and merged as its own series instead of over the other one.
    old_entries = list(index_manager.series_index.values())
    key_of = _series_keyer(old_entries, new_entries)
    old_data = _key_series(old_entries, key_of)
    new_dict = _key_series(new_entries, key_of)

    changes = detect_changes(old_data, new_dict)
    logger.info(
        "Detected changes: %s",
        {k: len(v) for k, v in changes.items()},
    )

    # Nothing reaches a prompt on one read's word: every change is read a
    # second time first, and only what both reads agree on is asked about.
    new_dict, changes, held = _confirm_by_second_read(scraper, old_data, new_dict, changes)

    if sum(len(v) for v in changes.values()) == 0:
        if held:
            print(
                "\n→ Nothing confirmed to save; the changes the second read did not confirm wait for the next scrape."
            )
        elif outcome == "none":
            print(f"\n\u2713 {description} already up to date.")
        logger.info("No further changes to save for %s.", description)
        # A declined site-changes screen saved nothing, so the run does not
        # report itself as saved; nor does one whose changes all wait on the
        # second read, unless the site-changes screen wrote the index.
        return outcome == "applied" or (outcome == "none" and not held), changes

    show_changes(
        changes,
        include_unwatched=True,
        include_watched=True,
        new_data=new_dict,
    )

    allowed = _prompt_watch_status_changes(changes, new_dict, confirmed=held is not None)

    if not allowed.get("new_series", True):
        changes["new_series"] = []
    if not allowed.get("new_episodes", True):
        changes["new_episodes"] = []
    if not allowed["watched"]:
        changes["newly_watched"] = []
    if not allowed["unwatched"]:
        changes["newly_unwatched"] = []
    if not allowed["episode_remove"]:
        changes["removed_episodes"] = []
    if not allowed["season_remove"]:
        changes["removed_seasons"] = []

    merged = _merge_series_data(
        old_data,
        new_dict,
        allowed,
    )

    main_changes = sum(len(v) for k, v in changes.items() if k != "newly_unwatched")
    if allowed["unwatched"]:
        main_changes += len(changes["newly_unwatched"])

    if main_changes == 0:
        if outcome == "none":
            print(f"\n\u2713 {description} already up to date.")
        logger.info("No further changes to save for %s.", description)
        return outcome == "applied" or (outcome == "none" and not held), changes

    if not term.confirm("\nSave these changes? (y/n): "):
        print("\u2717 Changes discarded. Nothing saved.")
        logger.info("User discarded changes. Nothing saved.")
        return False, None

    previous = index_manager.series_index
    try:
        series_list = [_order_series_entry(series) for series in merged.values()]
        index_manager.series_index = _key_series(series_list)
        if not index_manager.save_index():
            # The file on disk was not what this session loaded and the user
            # kept it: the manager goes back to what it held.
            index_manager.series_index = previous
            return False, None
        print(f"\u2713 Saved {len(series_list)} series to index")
        logger.info(
            "Saved %d series to %s",
            len(series_list),
            index_manager.index_file,
        )
        return True, changes
    except Exception as exc:  # pylint: disable=broad-exception-caught
        print(f"\u2717 Failed to save: {exc}")
        logger.error("Failed to save index: %s", exc)
        return False, None


class IndexManager:
    """Manages the local series index file."""

    series_index: dict[str, dict]

    # Set by load_index. The class-level values are what a manager built
    # without loading anything (IndexManager.__new__ in a test) works with.
    #
    # unusable_entries: entries in the file that cannot be used, kept and
    #     written back untouched. Dropping them here used to mean the next save
    #     deleted them, watch history and all, without a word.
    # unreadable: why the index file could not be read when it was loaded,
    #     or None. While it is set, a save asks before replacing that file.
    # restored_from: the backup this session's index came from, or None.
    unusable_entries: list | tuple = ()
    unreadable: str | None = None
    restored_from: str | None = None
    _disk_stamp: tuple[int, int] | None = None
    _loaded_identities: frozenset = frozenset()

    def __init__(self, index_file):
        self.index_file = index_file
        self.series_index = {}
        self.load_index()

    def load_index(self):
        """Load series index from JSON with corruption detection.

        Converts both list and dict formats to dict format. Every way the
        file can fail to read is handled alike: say why, then load the newest
        backup that holds anything usable. One malformed entry used to raise
        inside validation and load the whole index as empty, and an encoding
        error crashed the load outright. The file is never written over from
        here, and save_index asks before it replaces one that could not be
        read.
        """
        self.series_index = {}
        self.unusable_entries = []
        self.unreadable = None
        self.restored_from = None
        # Taken before the read, so a write that lands in between shows up as
        # a change when this session saves, rather than being written over.
        self._disk_stamp = _file_stamp(self.index_file)
        if not os.path.exists(self.index_file):
            # A save that failed midway can leave the index missing while the
            # previous copy sits in .bak1. Loading an empty index instead makes
            # every series look brand new, so the backups are consulted first.
            if self._restore_from_backup():
                print("[INFO] Index file missing — restored from backup.")
                logger.warning("Index file missing at %s; restored from backup", self.index_file)
            else:
                logger.info("No existing index found at %s", self.index_file)
            self._remember_loaded()
            return
        try:
            data = _read_index_json(self.index_file)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            self.unreadable = _describe_read_error(exc)
            print(f"[ERROR] The index file could not be read: {self.unreadable}")
            logger.error("Index file %s could not be read: %s", self.index_file, exc)
            if self._restore_from_backup():
                print(
                    f"[INFO] Working from the newest readable backup instead: "
                    f"{self.restored_from} ({len(self.series_index)} series)."
                )
                logger.warning("Loaded %s instead of the unreadable index", self.restored_from)
            else:
                print("[WARN] No readable backup either -- this session starts from an EMPTY index.")
            print("       The unreadable file is left as it is; nothing is saved over it without asking you.")
            self._remember_loaded()
            return
        self._apply_index_data(data)
        self._remember_loaded()

    def _apply_index_data(self, data):
        """Take a parsed index file as this session's index.

        Usable entries are keyed as usual. The rest are kept aside, reported,
        and written back with the next save exactly as they were read: an
        entry this module cannot use is still the user's data, and the place
        to repair it is the file, not a silent delete.
        """
        usable, unusable = _split_index_entries(data)
        rehosted = 0
        for series in usable:
            # An entry stored against a mirror that has since left _SITE_URLS
            # keeps its data and gets its host rewritten. It used to be dropped
            # here and then written out of the index by the next save.
            moved = False
            for field in ("url", "link"):
                value = series.get(field)
                if value:
                    new_value, changed = _rehost_series_url(value)
                    if changed:
                        series[field] = new_value
                        moved = True
            rehosted += bool(moved)
        key_of = _series_keyer(usable)
        keyed = {}
        for series in usable:
            key = key_of(series)
            if key in keyed:
                # Same title and the same link twice. Keying used to keep only
                # the later copy, so the next save deleted the other one.
                unusable.append((keyed[key], "a second entry with the same title and link"))
            keyed[key] = series
        self.series_index = keyed
        self.unusable_entries = [entry for entry, _ in unusable]
        if rehosted:
            print(f"[INFO] Repointed {rehosted} index entry(s) to {SITE_URL} (stored host no longer configured).")
            logger.warning("Repointed %d index entry(s) to %s", rehosted, SITE_URL)
        if unusable:
            print(f"\n⚠ {len(unusable)} index entry(s) cannot be used and are kept in the file untouched:")
            for entry, problem in unusable[:10]:
                name = entry.get("title") if isinstance(entry, dict) else None
                print(f"  • {name or '(no title)'} — {problem}")
            if len(unusable) > 10:
                print(f"  ... and {len(unusable) - 10} more")
            print(f"  Repair or remove them by hand in {os.path.basename(self.index_file)}.")
            logger.warning(
                "%d unusable index entries kept untouched: %s",
                len(unusable),
                [problem for _, problem in unusable[:5]],
            )

    def _restore_from_backup(self):
        """Load the newest backup holding a usable entry; return True if one was found.

        Any backup that cannot be read is skipped the same way the index file
        is, so one damaged generation never hides an older good one.
        """
        backup_dir = os.path.dirname(self.index_file)
        filename = os.path.basename(self.index_file)
        for i in range(1, 4):
            backup_path = os.path.join(backup_dir, f"{filename}.bak{i}")
            if not os.path.exists(backup_path):
                continue
            try:
                data = _read_index_json(backup_path)
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.warning("Backup %s also unreadable: %s", backup_path, exc)
                continue
            if not _split_index_entries(data)[0]:
                # A readable backup holding nothing usable is not a restore.
                # Returning it anyway ended the search here, so a truncated
                # .bak1 hid a perfectly good .bak2 behind it.
                logger.warning("Backup %s held no usable entries; trying the next", backup_path)
                continue
            self._apply_index_data(data)
            self.restored_from = os.path.basename(backup_path)
            return True
        return False

    def _remember_loaded(self):
        """Note which series this session started from, for the save-time check."""
        self._loaded_identities = frozenset(_series_identity(entry) for entry in self.series_index.values())

    def _disk_change_lines(self):
        """Describe how the index file now differs from what this session loaded."""
        try:
            on_disk = _split_index_entries(_read_index_json(self.index_file))[0]
        except FileNotFoundError:
            return ["  The file has been deleted since then."]
        except Exception as exc:  # pylint: disable=broad-exception-caught
            return [f"  It cannot be read right now: {_describe_read_error(exc)}"]
        disk_ids = {_series_identity(entry) for entry in on_disk}
        lines = [f"  On disk now: {len(on_disk)} series. This session loaded {len(self._loaded_identities)}."]
        for label, ids in (
            ("on disk that this session never saw", disk_ids - self._loaded_identities),
            ("this session loaded that are no longer on disk", self._loaded_identities - disk_ids),
        ):
            if ids:
                titles = sorted(str(title) for title, _slug in ids)
                more = f" ... and {len(titles) - 5} more" if len(titles) > 5 else ""
                lines.append(f"  {len(titles)} series {label}: {', '.join(titles[:5])}{more}")
        lines.append("  Series both copies hold may differ too (watched episodes).")
        return lines

    def _confirm_save_over_disk(self):
        """Ask before a save replaces data this session never read; True to go ahead.

        Two things put such data on disk. The file could not be read when it
        was loaded, so this session worked from a backup or from nothing; or
        it was rewritten after it was loaded -- by another run of this
        program, a hand edit, or one of this module's own direct writes that
        a long-lived manager missed. Either way the save would quietly write
        over it, which is the one thing a save must not do. Nothing is
        decided for the user: n, end of input or a run of unusable answers
        leave the file exactly as it is.
        """
        if self.unreadable is None and _file_stamp(self.index_file) == self._disk_stamp:
            return True
        name = os.path.basename(self.index_file)
        print()
        if self.unreadable is not None:
            print(term.danger(f"⚠ {name} could not be read when this session loaded it."))
            print(f"  Reason: {self.unreadable}")
            if self.restored_from:
                print(f"  This session has been working from the backup {self.restored_from} instead.")
            else:
                print("  This session started from an EMPTY index instead.")
            try:
                readable_now = len(_split_index_entries(_read_index_json(self.index_file))[0])
            except Exception:  # pylint: disable=broad-exception-caught
                readable_now = None
            if readable_now is None:
                print(f"  It still cannot be read. Saving moves it to {name}.bak1 and writes this session's index.")
            else:
                print(f"  It can be read now and holds {readable_now} series this session never merged with.")
        else:
            print(term.danger(f"⚠ {name} has changed on disk since this session loaded it."))
            print("  Another run of this program, or an editor, wrote to it in the meantime.")
            for line in self._disk_change_lines():
                print(line)
        print(f"  Saving replaces it with this session's {len(self.series_index)} series: whatever only the")
        print(f"  file holds is lost (the replaced file is kept as {name}.bak1 for three more saves).")
        print("  Answer n to save nothing and leave the file as it is.")
        return term.confirm(term.danger("Replace the index file anyway?") + term.dim(" (y/n): "))

    def save_index(self):
        """Save series index to file atomically; False if the user chose not to.

        A save that would replace data this session never read asks first
        (see _confirm_save_over_disk). Entries load_index could not use go
        back into the file as they came.
        """
        if not self._confirm_save_over_disk():
            print("✗ Not saved. The index file was left as it is.")
            logger.warning("Index not saved: the file on disk was not what this session loaded")
            return False
        self._save_index_unlocked()
        # The file is now this session's own copy, whatever was there before.
        self.unreadable = None
        self._disk_stamp = _file_stamp(self.index_file)
        self._remember_loaded()
        return True

    def _reconcile_derived_counts(self):
        """Force every derived count in the index to agree with its episodes.

        ``episodes`` is the only field scraped from the site; the season and
        series counters are derived from it. Recomputing them here means a
        writer that forgets to refresh them can never persist a stale count,
        and the warning below surfaces the offending writer instead of
        letting the drift sit silently in the index for months.
        """
        drifted = 0
        for series in self.series_index.values():
            for season in series.get("seasons", []):
                before = (season.get("total_episodes"), season.get("watched_episodes"))
                total, watched = sync_season_counts(season)
                if before != (total, watched):
                    drifted += 1
            total_eps, watched_eps = get_episode_counts(series)
            series["total_seasons"] = len(series.get("seasons", []))
            series["total_episodes"] = total_eps
            series["watched_episodes"] = watched_eps
            series["unwatched_episodes"] = total_eps - watched_eps
        if drifted:
            logger.warning(
                "Reconciled %d season counter(s) that disagreed with their episode lists",
                drifted,
            )
        return drifted

    def _save_index_unlocked(self):
        """Actual index saving logic."""
        try:
            self._reconcile_derived_counts()
            series_list = [_order_series_entry(series) for series in self.series_index.values()]
            series_list += list(self.unusable_entries)
            _atomic_write_json(self.index_file, series_list)
            logger.info("Saved index with %d series", len(self.series_index))
        except Exception as exc:  # pylint: disable=broad-exception-caught
            print(f"[ERROR] Failed to save index: {exc}")
            logger.error("Error saving index: %s", exc)
            raise

    def get_statistics(  # pylint: disable=too-many-locals
        self,
    ):
        """Return detailed analytics about the series index."""
        series_with_progress = self.get_series_with_progress()
        total = len(series_with_progress)

        if total == 0:
            return {
                "total_series": 0,
                "watched": 0,
                "unwatched": 0,
                "watched_percentage": 0.0,
            }

        watched = sum(1 for s in series_with_progress if not s["is_incomplete"])
        unwatched = total - watched

        completion_pcts = [s["completion"] for s in series_with_progress]
        avg_completion = round(
            sum(completion_pcts) / total,
            2,
        )

        total_episodes = sum(s["total_episodes"] for s in series_with_progress)
        watched_episodes = sum(s["watched_episodes"] for s in series_with_progress)
        avg_eps = round(total_episodes / total, 1) if total > 0 else 0

        completion_ranges = {
            "0-25%": sum(1 for p in completion_pcts if 0 <= p < 25),
            "25-50%": sum(1 for p in completion_pcts if 25 <= p < 50),
            "50-75%": sum(1 for p in completion_pcts if 50 <= p < 75),
            "75-99%": sum(1 for p in completion_pcts if 75 <= p < 100),
            "100%": sum(1 for p in completion_pcts if p == 100),
        }

        ongoing_only = [s for s in series_with_progress if 0 < s["completion"] < 100]
        sorted_ongoing = sorted(
            ongoing_only,
            key=lambda x: x["completion"],
            reverse=True,
        )
        most_completed = sorted_ongoing[:5]
        least_completed = sorted_ongoing[-5:] if sorted_ongoing else []

        completed_count = watched
        ongoing_count = len(ongoing_only)
        not_started_count = sum(1 for s in series_with_progress if s["watched_episodes"] == 0)

        def _progress_entry(s):
            return {
                "title": s["title"],
                "completion": s["completion"],
                "progress": (f"{s['watched_episodes']}/{s['total_episodes']}"),
            }

        return {
            "total_series": total,
            "watched": watched,
            "unwatched": unwatched,
            "watched_percentage": round(
                (watched / total * 100),
                2,
            ),
            "completed_count": completed_count,
            "ongoing_count": ongoing_count,
            "not_started_count": not_started_count,
            "average_completion": avg_completion,
            "total_episodes": total_episodes,
            "watched_episodes": watched_episodes,
            "unwatched_episodes": (total_episodes - watched_episodes),
            "average_episodes_per_series": avg_eps,
            "completion_distribution": completion_ranges,
            "most_completed_series": [_progress_entry(s) for s in most_completed],
            "least_completed_series": [_progress_entry(s) for s in least_completed],
        }

    def get_full_report(  # pylint: disable=too-many-locals
        self,
    ):
        """Generate a comprehensive report with categories."""
        series_progress = self.get_series_with_progress()
        stats = self.get_statistics()

        watched_series = [s for s in series_progress if not s["is_incomplete"]]
        ongoing_series = [s for s in series_progress if s["is_incomplete"] and s["watched_episodes"] > 0]
        not_started_series = [s for s in series_progress if s["is_incomplete"] and s["watched_episodes"] == 0]

        ongoing_sorted = sorted(
            ongoing_series,
            key=lambda x: x["completion"],
            reverse=True,
        )
        ongoing_titles = [s["title"] for s in ongoing_sorted]

        not_started_titles = sorted([s["title"] for s in not_started_series])

        episode_ranges = {
            "short_series": [s["title"] for s in series_progress if s["total_episodes"] <= 5],
            "medium_series": [s["title"] for s in series_progress if 6 <= s["total_episodes"] <= 25],
            "long_series": [s["title"] for s in series_progress if s["total_episodes"] > 25],
        }

        near_completion = [s["title"] for s in ongoing_sorted if 80 <= s["completion"] < 100][:10]
        stalled = [s["title"] for s in ongoing_sorted if s["completion"] < 25][:10]

        def _detail_entry(s):
            return {
                "title": s["title"],
                "completion": s["completion"],
                "progress": (f"{s['watched_episodes']}/{s['total_episodes']}"),
            }

        report = {
            "metadata": {
                "generated": datetime.now().isoformat(),
                "total_series_in_index": len(self.series_index),
                "active_series": len(series_progress),
                "statistics": stats,
            },
            "categories": {
                "watched": {
                    "count": len(watched_series),
                    "titles": sorted([s["title"] for s in watched_series]),
                },
                "ongoing": {
                    "count": len(ongoing_series),
                    "titles": ongoing_titles,
                    # Parallel to "titles". The URL, not the title, is what
                    # finds the series again: two series can share a title.
                    "urls": [s["url"] for s in ongoing_sorted],
                    "details": [_detail_entry(s) for s in ongoing_sorted[:20]],
                },
                "not_started": {
                    "count": len(not_started_series),
                    "titles": not_started_titles,
                },
            },
            "insights": {
                "completion_distribution": stats.get(
                    "completion_distribution",
                    {},
                ),
                "episode_ranges": episode_ranges,
                "near_completion": near_completion,
                "stalled_series": stalled,
                "most_completed": stats.get(
                    "most_completed_series",
                    [],
                )[:10],
                "least_completed": stats.get(
                    "least_completed_series",
                    [],
                )[:10],
            },
            "raw_data": {
                "all_series": self.series_index,
                "series_progress": series_progress,
            },
        }
        return report

    def get_series_with_progress(
        self,
        sort_by="completion",
        reverse=False,
    ):
        """Return series list with progress and completion %."""
        series_list = []
        for s in self.series_index.values():
            total_eps = 0
            watched_eps = 0
            for season in s.get("seasons", []):
                eps = season.get("episodes", [])
                total_eps += len(eps)
                watched_eps += sum(1 for ep in eps if ep.get("watched", False))
            is_incomplete = total_eps == 0 or watched_eps < total_eps
            completion = round((watched_eps / total_eps) * 100, 2) if total_eps > 0 else 0.0
            series_list.append(
                {
                    "title": s.get("title", ""),
                    "url": s.get("url") or s.get("link", ""),
                    "watched_episodes": watched_eps,
                    "total_episodes": total_eps,
                    "is_incomplete": is_incomplete,
                    "completion": completion,
                    "empty": s.get("empty", False),
                }
            )
        if sort_by:
            series_list.sort(
                key=lambda x: x.get(sort_by, 0),
                reverse=reverse,
            )
        return series_list

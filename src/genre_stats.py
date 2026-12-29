"""Genre statistics for bs.to (menu option 7).

Self-contained by design: this module composes the existing scraper, index and
atomic-write helpers, and keeps its own data file. Nothing outside it -- other
than the menu wiring in main.py -- is touched, so the series index, the merge
paths and the golden parser fixtures stay exactly as they were.

Genres are read from *series pages*, never from the catalogue listing. The
listing files each series under one genre only; the series page carries all of
them. Every genre counts, all genres count equally, and a series counts in each
of its genres -- so the column totals are deliberately larger than the number of
series.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import sys
import time
from datetime import datetime
from typing import Protocol

import httpx

from config.config import DATA_DIR, NUM_WORKERS, SERIES_INDEX_FILE, SITE_URL
from src import term
from src.atomic_io import atomic_write_json
from src.index_manager import IndexManager, get_episode_counts, paginate_list
from src.scraper import (
    BsToScraper,
    ProgressWriter,
    SiteRequestError,
    _extract_title,
    _first,
    _hc,
    _is_logged_in,
    _stripped_text,
    error_text,
    make_doc,
)
from src.term import cinput as input
from src.term import cprint as print

logger = logging.getLogger(__name__)

GENRE_INDEX_FILE = os.path.join(DATA_DIR, "genre_index.json")
GENRE_REPORT_FILE = os.path.join(DATA_DIR, "genre_report.json")

SCHEMA_VERSION = 1

# Partial progress is flushed this often, so an interrupted run resumes instead
# of starting over. The file is derived, so a half-written one is never a loss.
SAVE_EVERY = 250

# Shown in the menu so the cost of option 1 is visible before choosing it.
SCRAPE_ESTIMATE = "~10 min"

_WS_RE = re.compile(r"\s+")


# ── Genre identity ──────────────────────────────────────────────────────────


def normalize_genre_key(value: object) -> str:
    """Return the stable lookup key for a genre href or display string.

    The same genre reaches us spelled several ways -- "Fighting-Shounen" as link
    text, "fighting-shounen" in the href. Keyed as-is one genre becomes two
    categories and every ratio is wrong, so everything that groups, counts or
    diffs genres goes through this one function.
    """
    if not value or not isinstance(value, str):
        return ""
    text = value.strip()
    # Both spellings occur: these sites emit absolute ("/genre/x") and relative
    # ("genre/x") hrefs, and bs.to supplies no href at all -- only display text.
    if "/genre/" in text:
        text = text.split("/genre/", 1)[1]
    elif text.startswith("genre/"):
        text = text[len("genre/") :]
    text = text.strip("/").split("/")[0].split("?")[0].split("#")[0]
    text = text.strip().rstrip(",").strip().casefold()
    return _WS_RE.sub("-", text)


# ── Site-specific parser ────────────────────────────────────────────────────
# The only part of this module that differs between the three scrapers.

# lxml translations of the CSS this module used to hand to BeautifulSoup.
# The genre scan runs once per series page, so it rides the same tree the
# title and login checks use rather than building a second one.
# `>` is a child step: div.infos > div must not reach a nested div, or the
# label test below is applied to the wrong block.
_XP_INFO_BLOCKS = f".//div[{_hc('infos')}]/div"
_XP_DIRECT_SPAN = "./span"
_XP_DIRECT_SPANS = "./span"


def _class_tokens(el) -> list[str]:
    """The element's class attribute as the token list bs4 used to return.

    Split rather than substring-tested: `"no-entry" in class_string` would
    also match `no-entry-wide`, the kind of near-miss that silently drops a
    real genre instead of raising.
    """
    return str(el.get("class") or "").split()


def extract_genres(doc) -> list[tuple[str, str]]:
    """Return [(key, label), ...] for every genre on a series page.

    bs.to has no genre hrefs -- every genre reaches us as plain text inside
    div.infos, five of whose child <div>s share the exact same shape
    (Produktionsjahre, Hauptdarsteller, Produzenten, Regisseure, Autoren).
    Scoping to the one <div> whose own label reads "Genres" -- never to
    div.infos as a whole -- is what keeps a person's name or a production
    year from being read as a genre. Unlike aniworld and s.to, bs.to does not
    truncate this list behind any CSS marker, so there is no hidden-count
    check here.
    """
    for block in doc.xpath(_XP_INFO_BLOCKS):
        label_el = _first(block, _XP_DIRECT_SPAN)
        if label_el is None or not _stripped_text(label_el).startswith("Genres"):
            continue
        p = _first(block, ".//p")
        if p is None:
            return []
        out: list[tuple[str, str]] = []
        seen: set[str] = set()
        for span in p.xpath(_XP_DIRECT_SPANS):
            if "no-entry" in _class_tokens(span):
                continue
            label = _stripped_text(span).rstrip(",").strip()
            if not label:
                continue
            key = normalize_genre_key(label)
            if key and key not in seen:
                seen.add(key)
                out.append((key, label))
        return out
    return []


# ── Storage ─────────────────────────────────────────────────────────────────


def _empty() -> dict:
    return {
        "version": SCHEMA_VERSION,
        "generated": "",
        "host": "",
        "catalogue_total": 0,
        "scraped_count": 0,
        "labels": {},
        "titles": {},
        "series": {},
        "previous_series": {},
    }


def load_genres() -> dict:
    """Load the genre file, returning an empty skeleton for anything unusable.

    Every field here is derived from the site plus the index, so a corrupt or
    unrecognised file is never a loss -- it just means the next scrape rebuilds
    it. Nothing in here is worth raising over.
    """
    if not os.path.exists(GENRE_INDEX_FILE):
        return _empty()
    try:
        with open(GENRE_INDEX_FILE, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning("Could not read %s (%s) -- starting fresh", GENRE_INDEX_FILE, exc)
        return _empty()
    if not isinstance(data, dict) or data.get("version") != SCHEMA_VERSION:
        logger.warning("Unrecognised genre file version -- starting fresh")
        return _empty()
    base = _empty()
    base.update({k: v for k, v in data.items() if k in base})
    if (
        not isinstance(base["series"], dict)
        or not isinstance(base["labels"], dict)
        or not isinstance(base["titles"], dict)
    ):
        return _empty()
    return base


def save_genres(data: dict) -> None:
    """Write the genre file atomically, with sorted keys for clean diffs.

    backup=False on purpose: this file is fully derived, so rotating three
    generations of a ~2-3 MB file would cost disk for nothing.
    """
    payload = dict(data)
    payload["series"] = {k: payload["series"][k] for k in sorted(payload["series"])}
    payload["labels"] = {k: payload["labels"][k] for k in sorted(payload["labels"])}
    payload["titles"] = {k: payload["titles"][k] for k in sorted(payload.get("titles") or {})}
    payload["previous_series"] = {
        k: payload["previous_series"][k] for k in sorted(payload.get("previous_series") or {})
    }
    atomic_write_json(GENRE_INDEX_FILE, payload, backup=False)


# ── Scraping ────────────────────────────────────────────────────────────────


def _targets(scraper, catalogue: list[dict]) -> list[tuple[str, str]]:
    """Return [(slug, url), ...] for the catalogue, minus ignored series.

    The URL is rebuilt from the *active* host plus the entry's path rather than
    taken from ``url``, which the catalogue hard-codes to the primary host.
    """
    ignored = scraper.get_ignored_slugs()
    seen: set[str] = set()
    out: list[tuple[str, str]] = []
    for entry in catalogue:
        path = entry.get("link") or ""
        slug = scraper.get_series_slug_from_url(path or entry.get("url", ""))
        if not slug or slug == "unknown" or slug in seen or slug in ignored:
            continue
        seen.add(slug)
        out.append((slug, f"{scraper.site_url}{path}" if path else entry.get("url", "")))
    return out


async def _scrape_async(site_url: str | None, data: dict, state: dict, *, refetch_all: bool = False) -> None:
    scraper = BsToScraper()
    scraper.site_url = site_url or SITE_URL
    # Private helpers on purpose: reusing the scraper's logged-in client and its
    # retry/rate-guard GET is the whole reason this feature needs no changes to
    # scraper.py. Re-implementing either would duplicate tuned behaviour.
    client = await scraper._create_logged_in_client()  # noqa: SLF001
    try:
        print("\n→ Fetching catalogue...")
        catalogue = await scraper._get_all_series(client)  # noqa: SLF001
        if refetch_all:
            # A refresh: snapshot the finished run as the baseline the change
            # list diffs against. Only now, with the catalogue in hand -- this
            # used to happen before the login, so a run that could not even
            # sign in still overwrote the baseline, and the changes the user
            # had not looked at yet were gone. See scrape_genres.
            data["previous_series"] = dict(data["series"])
        state["catalogue_fetched"] = True
        targets = _targets(scraper, catalogue)
        data["host"] = scraper.site_url
        data["catalogue_total"] = len(targets)
        results, labels, titles = data["series"], data["labels"], data["titles"]
        # A fresh pass re-fetches everything rather than filtering by what's
        # already in `results` -- `results` is *not* cleared for a refresh
        # (see scrape_genres), so filtering here would wrongly see the whole
        # catalogue as already done and fetch nothing.
        todo = list(targets) if refetch_all else [t for t in targets if t[0] not in results]
        if not refetch_all and results:
            print(f"  resuming — {len(results):,}/{len(targets):,} already known")
        print(f"✓ {len(targets):,} series in catalogue — fetching {len(todo):,} pages\n")
        if not todo:
            return

        queue: asyncio.Queue = asyncio.Queue()
        for item in todo:
            queue.put_nowait(item)
        lock = asyncio.Lock()
        progress = ProgressWriter()
        start = state["start"]
        total = len(todo)
        # Keys whose label this refresh has already taken from a live page.
        # A refresh used to empty `labels` up front so a renamed genre could
        # not keep its old text, which left every genre showing its raw key
        # when the refresh then failed or was stopped early. Now the old
        # labels stay, and each one is replaced the first time this pass
        # sees its genre.
        relabelled: set[str] = set()

        async def worker() -> None:
            while True:
                try:
                    slug, url = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                genres: list[tuple[str, str]] = []
                title = slug
                ok = True
                try:
                    resp = await scraper._get(client, url)  # noqa: SLF001
                    with scraper._profiler.phase("parse"):  # noqa: SLF001
                        doc = make_doc(resp.text)
                        if doc is not None:
                            genres = extract_genres(doc)
                            title = _extract_title(doc) or slug
                    if not genres:
                        # A body that is not markup lands here too. make_soup
                        # used to hand back an empty tree for it, which read as
                        # "this page has no genres"; make_doc says None instead.
                        # Kept on the empty branch rather than promoted to a
                        # failure, so the tally means what it always meant.
                        state["empty"] += 1
                    if not state["logged_out"] and doc is not None and not _is_logged_in(doc):
                        state["logged_out"] = True
                        logger.warning("Session expired mid-run; genres still parse anonymously")
                except Exception as exc:  # noqa: BLE001 - one bad page must never end the run
                    ok = False
                    state["failed"] += 1
                    logger.debug("Genre fetch failed for %s: %s", slug, error_text(exc))
                snapshot = None
                async with lock:
                    if ok:
                        # A failed slug is left out of `results` entirely --
                        # recording it as "genres: []" would look identical to
                        # a page that was fetched fine and genuinely has none,
                        # and it would then never be retried on the next run
                        # (todo is everything not already in `results`).
                        results[slug] = [key for key, _ in genres]
                        titles[slug] = title
                        for key, label in genres:
                            if refetch_all and key not in relabelled:
                                labels[key] = label
                                relabelled.add(key)
                            else:
                                labels.setdefault(key, label)
                    state["done"] += 1
                    done = state["done"]
                    if done % SAVE_EVERY == 0:
                        # dict.copy() is a cheap, synchronous O(n) op -- doing it
                        # here, still under the lock, gives the background write a
                        # frozen snapshot instead of a dict other workers keep
                        # mutating on the main thread while it serialises.
                        data["scraped_count"] = len(results)
                        snapshot = dict(data)
                        snapshot["series"] = dict(results)
                        snapshot["labels"] = dict(labels)
                        snapshot["titles"] = dict(titles)
                    elapsed = time.perf_counter() - start
                    rate = done / elapsed if elapsed > 0 else 0
                    eta = (total - done) / rate if rate > 0 else 0
                    progress.write(
                        f"  [{done:,}/{total:,}] {rate:.1f}/s  ETA {int(eta // 60)}m{int(eta % 60):02d}s  {slug}"
                    )
                if snapshot is not None:
                    # atomic_write_json is synchronous disk I/O (write + fsync +
                    # rename); run it off the event loop on the frozen snapshot so
                    # a periodic checkpoint never stalls every other worker's
                    # in-flight request for its duration. A write failure here
                    # (disk full, permissions) must not take the whole scrape
                    # down with it -- the next periodic save gets another try,
                    # and the final save in scrape_genres() is guarded too.
                    try:
                        await asyncio.to_thread(save_genres, snapshot)
                    except OSError as exc:
                        logger.warning("Periodic genre-index checkpoint failed: %s", exc)

        try:
            await asyncio.gather(*(worker() for _ in range(max(1, NUM_WORKERS))))
        finally:
            progress.flush()
        scraper._profiler.report(wall=time.perf_counter() - state["start"])  # noqa: SLF001
    finally:
        await client.aclose()


def scrape_genres(site_url: str | None = None) -> dict:
    """Fetch every series page and record its genres. Resumable, never fatal."""
    data = load_genres()
    was_complete = data["catalogue_total"] > 0 and data["scraped_count"] >= data["catalogue_total"]
    # A finished run means this is a refresh. `series`/`titles` are
    # deliberately *not* cleared for it -- _scrape_async() overwrites each
    # slug in place as its page completes, so Ctrl+C partway through a
    # refresh leaves whatever hasn't been re-fetched yet instead of wiping
    # thousands of series down to whatever fraction finished before the
    # interrupt. The baseline and the labels are handled in _scrape_async,
    # once the catalogue has actually been read.
    fresh_pass = was_complete or not data["series"]
    state = {
        "done": 0,
        "empty": 0,
        "failed": 0,
        "logged_out": False,
        "catalogue_fetched": False,
        "start": time.perf_counter(),
    }
    interrupted = False
    try:
        asyncio.run(_scrape_async(site_url, data, state, refetch_all=fresh_pass))
    except KeyboardInterrupt:
        interrupted = True
        if state["catalogue_fetched"]:
            print("\n⚠ Interrupted — saving progress so far...")
    except (SiteRequestError, httpx.HTTPError) as exc:
        # The site is down, not a bug: no traceback, as in the scraper's run().
        print(f"\n✗ Genre scrape failed: {error_text(exc)}")
        logger.error("Genre scrape failed: %s", error_text(exc), extra=term.FILE_ONLY)
    except Exception as exc:  # noqa: BLE001
        print(f"\n✗ Genre scrape failed: {error_text(exc)}")
        logger.exception("Genre scrape failed")
    if not state["catalogue_fetched"]:
        # Nothing was fetched -- the login or the catalogue failed, or the run
        # was stopped before either finished -- so there is nothing to save.
        # Saving anyway used to stamp the old data with a fresh timestamp and
        # report "N/N series recorded" over a run that recorded nothing.
        if interrupted:
            print("\n⚠ Interrupted before the catalogue was read.")
        print("  Genre data left unchanged.\n")
        return data
    data["scraped_count"] = len(data["series"])
    data["generated"] = datetime.now().isoformat()
    try:
        save_genres(data)
    except OSError as exc:
        print(f"\n✗ Could not save genre data: {exc}")
        logger.exception("Failed to save %s", GENRE_INDEX_FILE)
        return data

    elapsed = time.perf_counter() - state["start"]
    print(f"\n✓ {data['scraped_count']:,}/{data['catalogue_total']:,} series recorded in {elapsed:.0f}s")
    if state["empty"]:
        print(f"  {state['empty']:,} series returned no genre block")
    if state["failed"]:
        print(f"  {state['failed']:,} pages failed to fetch")
    if state["logged_out"]:
        print("  ⚠ the session expired during the run (genres still parsed anonymously)")
    if interrupted:
        print("  Run option 1 again to continue where this stopped.")
    print(f"  Saved to {GENRE_INDEX_FILE}\n")
    return data


# ── Analysis ────────────────────────────────────────────────────────────────


class _HasSeriesIndex(Protocol):
    """The only part of IndexManager this module reads -- real or faked in tests."""

    series_index: dict


def _index_by_slug(index: _HasSeriesIndex) -> dict:
    """Map slug -> index entry using the scraper's own slug function.

    Trap worth naming: the three scrapers do not agree about slugs. bs.to has no
    ``_extract_slug_from_field`` at all, s.to's two slug helpers disagree about
    case, and bs.to slugs carry capitals. Both sides of this join therefore go
    through ``get_series_slug_from_url`` and nothing else -- a case mismatch here
    would zero every number with no error anywhere.
    """
    out = {}
    for entry in index.series_index.values():
        slug = BsToScraper.get_series_slug_from_url(entry.get("link") or entry.get("url") or "")
        if slug and slug != "unknown":
            out[slug] = entry
    return out


def build_snapshot(genre_data: dict, by_slug: dict) -> dict:
    """Count done/indexed per genre.

    A series counts in *every* genre it carries -- no deduplication, no main
    genre -- so the category totals add up to more than the series count. That
    is the intended reading: "how much of this genre have I finished".

    Only series present in the local index are counted. A "how many does the
    site have in this genre" column was tried and dropped on aniworld: on real
    data the index and the catalogue are in near-perfect sync (verified: 0 of
    34 categories differed on a complete scrape), so it only ever repeated the
    Watched column's own denominator. Index-vs-catalogue staleness is already
    surfaced once, globally, by the main scrape's own catalogue-size check --
    it does not need a second, per-genre copy here.
    """
    categories: dict[str, dict] = {}
    without_genres: list[str] = []
    done_series = 0
    indexed_series = 0

    for slug, keys in genre_data["series"].items():
        entry = by_slug.get(slug)
        is_indexed = entry is not None
        is_done = False
        if is_indexed:
            total, watched = get_episode_counts(entry)
            is_done = total > 0 and watched == total
            indexed_series += 1
            done_series += int(is_done)
        if not keys:
            without_genres.append(slug)
            continue
        if not is_indexed:
            continue
        for key in keys:
            cat = categories.setdefault(key, {"done": 0, "indexed": 0})
            cat["indexed"] += 1
            cat["done"] += int(is_done)

    return {
        "categories": categories,
        "without_genres": sorted(without_genres),
        "indexed_without_genre_data": sorted(set(by_slug) - set(genre_data["series"])),
        "indexed_series": indexed_series,
        "done_series": done_series,
    }


def _is_partial(data: dict) -> bool:
    """A scrape that stopped before covering the whole catalogue.

    One definition, used everywhere a caller needs to know whether the
    numbers on screen are the whole picture -- so the three sites this
    module's design centers on can never drift apart on what "partial" means.
    """
    return 0 < data["scraped_count"] < data["catalogue_total"]


def _format_when(data: dict) -> str:
    """Render the last-scrape timestamp for display, or "unknown" if unset."""
    return data["generated"][:16].replace("T", " ") if data["generated"] else "unknown"


def _load_snapshot(data: dict) -> dict:
    """Join genre data against the index and count done/indexed per genre.

    The one non-trivial setup step show_stats() and export_report() both
    need -- building the index, resolving every entry to a slug, and
    counting -- lives here once instead of as two independent copies that a
    future fix to the join would have to be applied to twice.
    """
    index = IndexManager(SERIES_INDEX_FILE)
    by_slug = _index_by_slug(index)
    return build_snapshot(data, by_slug)


def diff_snapshots(old: dict, new: dict) -> dict:
    """Compare two slug -> genres maps and describe what moved."""
    added_to_category: list[tuple[str, list[str]]] = []
    changed: list[tuple[str, list[str], list[str]]] = []
    for slug, keys in new.items():
        if slug not in old:
            if keys:
                added_to_category.append((slug, sorted(keys)))
            continue
        before, after = set(old[slug]), set(keys)
        if before != after:
            changed.append((slug, sorted(after - before), sorted(before - after)))
    old_cats = {k for keys in old.values() for k in keys}
    new_cats = {k for keys in new.values() for k in keys}
    return {
        "new_series": sorted(added_to_category),
        "changed": sorted(changed),
        "new_categories": sorted(new_cats - old_cats),
        "gone_categories": sorted(old_cats - new_cats),
    }


# ── Rendering ───────────────────────────────────────────────────────────────


def _bar(percent: float, width: int = 10) -> str:
    filled = max(0, min(width, int(round(percent / 100.0 * width))))
    return "█" * filled + "░" * (width - filled)


def _table_lines(rows: list[tuple[str, int, int]]) -> list[str]:
    """Render (label, done, indexed) rows, fitting the terminal."""
    if not rows:
        return []
    term = max(shutil.get_terminal_size().columns, 60)
    watched_txt = [f"{d:,}/{i:,}" for _, d, i in rows]
    w_col = max([len(t) for t in watched_txt] + [len("Watched")])
    bar_w = 10
    overhead = 2 + 2 + w_col + 2 + bar_w + 1 + 4
    n_col = max(10, min(max(len(r[0]) for r in rows), term - overhead))

    head = f"  {'GENRES':<{n_col}}  {'Watched':>{w_col}}  {'Progress':<{bar_w + 5}}"
    rule = f"  {'─' * n_col}  {'─' * w_col}  {'─' * (bar_w + 5)}"
    lines = [head.rstrip(), rule]

    for (label, done, indexed), wt in zip(rows, watched_txt, strict=True):
        percent = (done / indexed * 100) if indexed else 0.0
        name = label if len(label) <= n_col else label[: n_col - 1] + "…"
        line = f"  {name:<{n_col}}  {wt:>{w_col}}  {_bar(percent, bar_w)} {percent:>3.0f}%"
        lines.append(line.rstrip())
    return lines


# ── Views ───────────────────────────────────────────────────────────────────


def _sorted_rows(categories: dict, labels: dict) -> list[tuple[str, int, int]]:
    """Most-completed first, so finished genres are visible at a glance and
    what needs the most attention settles at the bottom."""

    def rank(item):
        key, cat = item
        ratio = (cat["done"] / cat["indexed"]) if cat["indexed"] else 0.0
        return (-ratio, -cat["indexed"], labels.get(key, key).casefold())

    return [(labels.get(key, key), cat["done"], cat["indexed"]) for key, cat in sorted(categories.items(), key=rank)]


def _change_lines(data: dict, changes: dict) -> list[str]:
    """One line per change, using display labels and series titles rather than keys/slugs."""
    label = data["labels"]
    title = data["titles"]
    lines = []
    for slug, keys in changes["new_series"]:
        lines.append(f"    + {title.get(slug, slug)} is new in {', '.join(label.get(k, k) for k in keys)}")
    for slug, gained, lost in changes["changed"]:
        parts = []
        if gained:
            parts.append("+ " + ", ".join(label.get(k, k) for k in gained))
        if lost:
            parts.append("- " + ", ".join(label.get(k, k) for k in lost))
        lines.append(f"    ~ {title.get(slug, slug)}: {'  '.join(parts)}")
    for key in changes["new_categories"]:
        lines.append(f"    + new category: {label.get(key, key)}")
    for key in changes["gone_categories"]:
        lines.append(f"    - category gone: {label.get(key, key)}")
    return lines


def show_stats(site_url: str | None = None) -> None:
    """Print watched/total per genre, joined against the series index."""
    data = load_genres()
    if not data["series"]:
        print("\n→ No genre data yet. Run option 1 (Scrape genres) first.\n")
        return

    snap = _load_snapshot(data)
    categories = snap["categories"]
    if not categories:
        print("\n[WARN] Genre data exists but no genres were parsed - the parser may be broken.\n")
        return

    host = data["host"] or site_url or SITE_URL
    print(
        f"\n→ Watch Stats of Categories   ({host} · scraped {_format_when(data)} · {data['scraped_count']:,} series)\n"
    )

    if _is_partial(data):
        print(
            f"  ⚠ PARTIAL — {data['scraped_count']:,}/{data['catalogue_total']:,} series scraped; totals are incomplete"
        )
        print("    Run option 1 again to finish.\n")

    changes = diff_snapshots(data.get("previous_series") or {}, data["series"])
    lines = _change_lines(data, changes)
    if lines:
        print(f"  ⚠ {len(lines)} change(s) since you last checked")
        for line in lines[:25]:
            print(line)
        if len(lines) > 25:
            print(f"    ... and {len(lines) - 25} more")
        print()
        # Viewing the change list marks it as seen: the next call to show_stats
        # diffs against *this* moment, not against the last scrape forever.
        # Only a scrape introduces new changes to report.
        data["previous_series"] = dict(data["series"])
        save_genres(data)

    for line in _table_lines(_sorted_rows(categories, data["labels"])):
        print(line)

    print(
        f"\n  Totals: {snap['done_series']:,}/{snap['indexed_series']:,} series fully watched, "
        f"across {len(categories)} genres"
    )
    print("  (column totals exceed the series count — a series counts in each of its genres)")
    if snap["without_genres"]:
        print(f"  {len(snap['without_genres']):,} series returned no genre data")
    if snap["indexed_without_genre_data"]:
        print(f"  {len(snap['indexed_without_genre_data']):,} indexed series were not in the catalogue")
    print()


def export_report(site_url: str | None = None) -> None:
    """Write the full category breakdown to data/genre_report.json."""
    data = load_genres()
    if not data["series"]:
        print("\n→ No genre data yet. Run option 1 (Scrape genres) first.\n")
        return

    snap = _load_snapshot(data)
    rows = _sorted_rows(snap["categories"], data["labels"])

    titles = data["titles"]
    report = {
        "generated": datetime.now().isoformat(),
        "host": data["host"] or site_url or SITE_URL,
        "genre_data_scraped": data["generated"],
        "catalogue_total": data["catalogue_total"],
        "scraped_count": data["scraped_count"],
        "partial": _is_partial(data),
        "series_indexed": snap["indexed_series"],
        "series_fully_watched": snap["done_series"],
        "categories": [
            {
                "genre": label,
                "done": done,
                "indexed": indexed,
                "percent": round(done / indexed * 100, 1) if indexed else 0.0,
            }
            for label, done, indexed in rows
        ],
        "changes": diff_snapshots(data.get("previous_series") or {}, data["series"]),
        "series_without_genres": snap["without_genres"],
        "indexed_without_genre_data": snap["indexed_without_genre_data"],
        # Title and genres live together per series -- a separate top-level
        # "titles" map meant every consumer had to cross-reference two dicts
        # by slug just to answer "what is this series and what does it carry".
        "series": {
            slug: {"title": titles.get(slug, slug), "genres": genres} for slug, genres in data["series"].items()
        },
    }
    atomic_write_json(GENRE_REPORT_FILE, report, backup=False)
    print(f"\n[OK] Genre report written to {GENRE_REPORT_FILE}")
    print(f"  {len(rows)} genres · {snap['done_series']:,}/{snap['indexed_series']:,} series fully watched\n")
    if snap["indexed_without_genre_data"]:
        print("  Indexed series with no genre data:")
        paginate_list(snap["indexed_without_genre_data"], lambda slug: f"    - {titles.get(slug, slug)}")
        print()


def _prompt_genre_choice(choices: dict[str, str], *, allow_back: bool = True) -> str:
    """Interactive, case-insensitive genre picker.

    Prints the full genre list once, then keeps a single prompt line.
    Tab autocompletes/cycles through matching labels, Enter confirms,
    Backspace deletes, Esc clears. Type 0 (or the literal "Back" label)
    and press Enter to return to the previous menu when ``allow_back`` is
    True. Unknown input loops back to retry instead of falling back to a
    silent default. Falls back to plain ``input()`` on non-interactive
    terminals. Returns the selected genre key or ``"__back__"`` when the
    user chooses to go back.
    """
    back_key = "__back__"
    back_label = "0. Back"

    genre_items = sorted(((k, v) for k, v in choices.items() if k != "all"), key=lambda kv: kv[1].lower())
    all_items: list[tuple[str, str]] = [("all", choices["all"])]
    if allow_back:
        all_items.append((back_key, back_label))
    all_items.extend(genre_items)

    def _resolve(text: str) -> str | None:
        text = text.strip().lower()
        if not text:
            return None
        if allow_back and text in ("0", "back"):
            return back_key
        for key, label in all_items:
            if label.lower() == text:
                return key
        for key, label in all_items:
            if text in label.lower():
                return key
        return None

    def _resolve_exact(text: str) -> str | None:
        """Only a listed label or the back answer; see the non-tty fallback."""
        text = text.strip().lower()
        if not text:
            return None
        if allow_back and text in ("0", "back"):
            return back_key
        for key, label in all_items:
            if label.lower() == text:
                return key
        return None

    def _matches(query: str) -> list[tuple[str, str]]:
        """Every selectable entry matching the query, in display order.

        The empty-query branch used to return `genre_items`, which leaves the
        "all" pseudo-entry out, while the filtered branch searched `all_items`,
        which includes it. Because "All genres / no filter" sorts first and Tab
        took the first match, typing any letter that appears in that label and
        pressing Tab silently completed to "show everything" instead of the
        genre being typed. Both branches now search the same list.
        """
        selectable = [(k, v) for k, v in all_items if k != back_key]
        query = query.strip().lower()
        if not query:
            return selectable
        parts = query.split()
        return [(k, v) for k, v in selectable if all(part in v.lower() for part in parts)]

    print("\nSelect a genre")
    print("Available genres:")
    for _, label in all_items:
        print(f"  {label}")
    print("\nType to filter. Tab = cycle matches, Enter = confirm, 0 = back.")

    def _read_char() -> str | None:
        try:
            import msvcrt

            # Deliberately no kbhit() drain here. Draining ran before *every*
            # character read, not once at startup, so anything typed while the
            # prompt line was being redrawn was thrown away -- and because
            # matching is substring-based, the surviving fragment usually still
            # matched something, so "dram" selected Comedy rather than failing.
            ch = msvcrt.getwch()
            if ch in ("\x00", "\xe0"):
                msvcrt.getwch()
                return ""
            if ch == "\r":
                return "\n"
            return ch
        except Exception:
            pass
        try:
            import termios
            import tty

            fd = sys.stdin.fileno()
            old = termios.tcgetattr(fd)  # pyright: ignore[reportAttributeAccessIssue]
            try:
                tty.setcbreak(fd)  # pyright: ignore[reportAttributeAccessIssue]
                return sys.stdin.read(1)
            finally:
                termios.tcsetattr(fd, termios.TCSADRAIN, old)  # pyright: ignore[reportAttributeAccessIssue]
        except Exception:
            return None

    def _interactive() -> str | None:
        if not sys.stdout.isatty():
            return None
        query = ""
        current_match = ""
        # Anchor + position for Tab cycling; reset by any key that edits the query.
        tab_base: str | None = None
        tab_index = 0
        prompt_prefix = "> "
        hint = "  [Tab: cycle, Enter: pick, 0: back]"
        print(f"{hint}{prompt_prefix}{query}", end="", flush=True)

        while True:
            ch = _read_char()
            if ch is None:
                return None
            if ch in ("\n", "\r"):
                selected = _resolve(query)
                if selected is None:
                    print("\n✗ No genre matched. Please try again.")
                    print(f"{hint}{prompt_prefix}{query}", end="", flush=True)
                    continue
                print()
                return selected
            if ch == "\t":
                # Real cycling, which the hint and the docstring both promise.
                # The old code reassigned `query` to the first match and then
                # recomputed from it, so every further Tab matched only the
                # entry just completed and the list never advanced. Cycling is
                # anchored to the text actually typed, kept in `tab_base`.
                base = query if tab_base is None else tab_base
                matches = _matches(base)
                if matches:
                    if tab_base is None:
                        tab_base, tab_index = base, 0
                    else:
                        tab_index = (tab_index + 1) % len(matches)
                    query = matches[tab_index][1]
                    current_match = query
            elif ch in ("\x08", "\x7f"):
                query = query[:-1]
                tab_base, tab_index = None, 0
            elif ch == "\x1b":
                query = ""
                current_match = ""
                tab_base, tab_index = None, 0
            elif ch and ch.isprintable():
                query += ch
                tab_base, tab_index = None, 0
            else:
                continue

            matches = _matches(query)
            current_match = matches[0][1] if matches else ""
            line = f"{hint}{prompt_prefix}{query}"
            if current_match and current_match.lower() != query.lower():
                line += f"  → {current_match}"
            sys.stdout.write("\r\033[K" + line)
            sys.stdout.flush()

    selected = _interactive()
    if selected is not None:
        return selected

    # Fallback for non-tty or unsupported terminals. Stricter than the live
    # picker above, which shows the match it will take before Enter: with no
    # preview, a fragment is a guess, so only a listed label (any case) or the
    # back answer counts. End of input or MAX_UNRECOGNIZED misses give the
    # answer that shows nothing new -- back, or every genre where there is no
    # back. This loop used to run forever and let EOFError escape.
    safe = back_key if allow_back else "all"
    hint = "type a genre exactly as listed" + (", or 0 to go back" if allow_back else "")
    for _ in range(term.MAX_UNRECOGNIZED):
        try:
            answer = input("Enter genre name" + (" (0 = back)" if allow_back else "") + ": ").strip()
        except EOFError:
            print("  -> No input available; going back.")
            return safe
        selected = _resolve_exact(answer)
        if selected is not None:
            return selected
        print(f"✗ No genre matched - {hint}.")
    print(f"  ⚠ No usable answer after {term.MAX_UNRECOGNIZED} tries; going back.")
    return safe


def list_unwatched_by_genre(site_url: str | None = None) -> None:
    """List indexed series that still have unwatched episodes, filtered by genre."""
    data = load_genres()
    if not data["series"]:
        print("\n→ No genre data yet. Run option 1 (Scrape genres) first.\n")
        return

    labels = data.get("labels", {})
    choices = {"all": "All genres / no filter"}
    for key, label in sorted(labels.items()):
        choices[key] = label

    selected = _prompt_genre_choice(choices)
    if selected == "__back__":
        return

    index = IndexManager(SERIES_INDEX_FILE)
    by_slug = _index_by_slug(index)

    unwatched: list[tuple[str, str, str, int, int]] = []
    for slug, entry in by_slug.items():
        total, watched = get_episode_counts(entry)
        if total <= 0 or watched >= total:
            continue
        genres = data["series"].get(slug, [])
        if selected != "all" and selected not in genres:
            continue
        title = entry.get("title") or data.get("titles", {}).get(slug, slug)
        link = entry.get("url") or entry.get("link", "")
        unwatched.append((title, link, slug, watched, total))

    if not unwatched:
        suffix = f" for genre '{choices[selected]}'" if selected != "all" else ""
        print(f"\n✓ No unwatched series found{suffix}.")
        return

    unwatched.sort(key=lambda x: x[0].lower())

    def _format(item: tuple[str, str, str, int, int]) -> str:
        title, link, _slug, watched, total = item
        return f"  - {title}  ({watched}/{total})  {link}"

    suffix = f" in {choices[selected]}" if selected != "all" else ""
    print(f"\nUnwatched series ({len(unwatched)}){suffix}:")
    paginate_list(unwatched, _format)


# ── Menu ────────────────────────────────────────────────────────────────────


def _status_lines(data: dict) -> list[str]:
    """Describe the genre data on hand, so a stale file is visible up front."""
    if not data["series"]:
        return ["Genre data: none yet — run 1 first"]
    genres = {key for keys in data["series"].values() for key in keys}
    lines = [
        f"Genre data: {data['scraped_count']:,} series · {len(genres)} genres",
        f"            scraped {_format_when(data)}",
    ]
    if _is_partial(data):
        lines.append(f"            ⚠ PARTIAL — {data['scraped_count']:,}/{data['catalogue_total']:,}")
    return lines


def menu(site_url: str | None = None) -> None:
    """Option 7: the whole feature, self-contained."""
    while True:
        print("\n→ Watch Stats of Categories")
        # Loaded once per redraw -- scrape_genres() below can change it on
        # disk between passes, but it does not change while this pass prints.
        for line in _status_lines(load_genres()):
            print(f"  {line}")
        print(f"\n  1. Scrape genres      (refresh, {SCRAPE_ESTIMATE})")
        print("  2. Show stats (watched / total)")
        print("  3. Export genre report")
        print("  4. Show unwatched by genre")
        print("  0. Back\n")

        # term.ask: a listed number or nothing. End of input or five unusable
        # answers in a row go back, which changes nothing; a bare input() here
        # let EOFError escape to the top of the program as a traceback.
        choice = term.ask(
            "Choose (0-4): ",
            ("0", "1", "2", "3", "4"),
            safe="0",
            hint="type a number from 0 to 4",
        )
        if choice == "0":
            return
        if choice == "1":
            scrape_genres(site_url)
        elif choice == "2":
            show_stats(site_url)
        elif choice == "3":
            export_report(site_url)
        elif choice == "4":
            list_unwatched_by_genre(site_url)

#!/usr/bin/env python3
"""
OpenAI Status Page Tracker (multi-service)

Tracks one or many status pages and prints new incidents/updates. Supports two
modes:

- **Event-based (ATOM feed)**: Uses the status page's ATOM feed (e.g.
  https://status.openai.com/history.atom). Each feed entry is treated as an
  event; we only react when the feed changes (conditional GET when supported)
  and only print entries we haven't seen. This is the recommended, scalable
  approach for many status pages.

- **API (JSON)**: Uses Statuspage-style incidents.json + summary.json when
  no feed_url is configured.
"""

import argparse
import asyncio
import json
import re
import sys
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import aiohttp

# Default configuration
OPENAI_STATUS_API = "https://status.openai.com/api/v2"
OPENAI_FEED_URL = "https://status.openai.com/history.atom"
INCIDENTS_URL = f"{OPENAI_STATUS_API}/incidents.json"
SUMMARY_URL = f"{OPENAI_STATUS_API}/summary.json"
POLL_INTERVAL_SEC = 90
REQUEST_TIMEOUT_SEC = 30
USER_AGENT = "OpenAI-Status-Tracker/1.0"
MAX_CONCURRENT_REQUESTS = 50

ATOM_NS = "http://www.w3.org/2005/Atom"


@dataclass
class ServiceConfig:
    """Configuration for one status page. Use feed_url for event-based (ATOM), or incidents_url+summary_url for API."""
    name: str
    incidents_url: str = ""
    summary_url: str = ""
    feed_url: str = ""  # When set, use ATOM feed (event-based) instead of API


@dataclass
class ServiceState:
    """Per-service state for event-style deduplication."""
    seen: dict[str, set[str]] = field(default_factory=dict)  # incident_id -> set(update_id) (API)
    components_by_id: dict[str, str] = field(default_factory=dict)
    summary_etag: str | None = None
    incidents_etag: str | None = None
    initial_seeded: bool = False
    # Feed-based (event stream): set of (entry_id, updated) already emitted
    feed_seen: set[tuple[str, str]] = field(default_factory=set)
    feed_etag: str | None = None
    feed_last_modified: str | None = None


def _ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


async def fetch_json(
    session: aiohttp.ClientSession,
    url: str,
    *,
    etag: str | None = None,
    semaphore: asyncio.Semaphore | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """
    Fetch JSON from URL. If etag is provided, send If-None-Match and
    return (None, etag) when response is 304.
    Optional semaphore limits concurrent requests across many services.
    """
    headers = {"Accept": "application/json", "User-Agent": USER_AGENT}
    if etag:
        headers["If-None-Match"] = etag

    async def _do_fetch() -> tuple[dict[str, Any] | None, str | None]:
        try:
            timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SEC)
            async with session.get(url, headers=headers, timeout=timeout) as resp:
                if resp.status == 304:
                    return None, etag
                if resp.status != 200:
                    print(f"[{_ts()}] HTTP {resp.status} from {url}", file=sys.stderr)
                    return None, etag
                try:
                    data = await resp.json()
                except (json.JSONDecodeError, aiohttp.ContentTypeError) as e:
                    print(f"[{_ts()}] Invalid JSON from {url}: {e}", file=sys.stderr)
                    return None, etag
                new_etag = resp.headers.get("ETag")
                return data, (new_etag or etag)
        except asyncio.TimeoutError:
            print(f"[{_ts()}] Timeout fetching {url}", file=sys.stderr)
            return None, etag
        except aiohttp.ClientError as e:
            print(f"[{_ts()}] Error fetching {url}: {e}", file=sys.stderr)
            return None, etag

    if semaphore:
        async with semaphore:
            return await _do_fetch()
    return await _do_fetch()


async def fetch_feed(
    session: aiohttp.ClientSession,
    url: str,
    *,
    etag: str | None = None,
    last_modified: str | None = None,
    semaphore: asyncio.Semaphore | None = None,
) -> tuple[str | None, str | None, str | None]:
    """
    Fetch ATOM feed. Uses conditional GET (If-None-Match, If-Modified-Since).
    Returns (body_or_None, new_etag, new_last_modified). On 304 returns (None, etag, last_modified).
    """
    headers = {"Accept": "application/atom+xml, application/xml, */*", "User-Agent": USER_AGENT}
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified

    async def _do_fetch() -> tuple[str | None, str | None, str | None]:
        try:
            timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SEC)
            async with session.get(url, headers=headers, timeout=timeout) as resp:
                if resp.status == 304:
                    return None, etag, last_modified
                if resp.status != 200:
                    print(f"[{_ts()}] HTTP {resp.status} from {url}", file=sys.stderr)
                    return None, etag, last_modified
                body = await resp.text()
                new_etag = resp.headers.get("ETag")
                new_lm = resp.headers.get("Last-Modified")
                return body, (new_etag or etag), (new_lm or last_modified)
        except asyncio.TimeoutError:
            print(f"[{_ts()}] Timeout fetching feed {url}", file=sys.stderr)
            return None, etag, last_modified
        except aiohttp.ClientError as e:
            print(f"[{_ts()}] Error fetching feed {url}: {e}", file=sys.stderr)
            return None, etag, last_modified

    if semaphore:
        async with semaphore:
            return await _do_fetch()
    return await _do_fetch()


def _strip_html(html: str) -> str:
    """Remove HTML tags and normalize whitespace for display."""
    if not html:
        return ""
    text = re.sub(r"<[^>]+>", " ", html)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _element_text(el: ET.Element | None) -> str:
    """Get all text content of an element (including CDATA)."""
    if el is None:
        return ""
    return "".join(el.itertext()).strip()


def parse_atom_entries(xml_body: str) -> list[dict[str, str]]:
    """Parse ATOM XML and return list of entries: [{id, updated, title, summary}, ...]. Newest first in feed."""
    entries: list[dict[str, str]] = []
    try:
        root = ET.fromstring(xml_body)
        for entry in root.findall(f".//{{{ATOM_NS}}}entry"):
            eid_el = entry.find(f"{{{ATOM_NS}}}id")
            updated_el = entry.find(f"{{{ATOM_NS}}}updated")
            title_el = entry.find(f"{{{ATOM_NS}}}title")
            summary_el = entry.find(f"{{{ATOM_NS}}}summary")
            content_el = entry.find(f"{{{ATOM_NS}}}content")
            raw_el = summary_el if summary_el is not None else content_el
            summary_text = _strip_html(_element_text(raw_el)) if raw_el is not None else ""
            title_text = _strip_html(_element_text(title_el)) if title_el is not None else ""
            entries.append({
                "id": _element_text(eid_el),
                "updated": _element_text(updated_el),
                "title": title_text or "Unknown",
                "summary": summary_text or "Update",
            })
    except ET.ParseError as e:
        print(f"[{_ts()}] Invalid ATOM XML: {e}", file=sys.stderr)
    return entries


def process_feed_entries(service_name: str, entries: list[dict[str, str]], state: ServiceState) -> None:
    """Emit only new feed entries (event-based: each entry is one event)."""
    for entry in entries:
        eid = entry.get("id") or ""
        updated = entry.get("updated") or ""
        key = (eid, updated)
        if key in state.feed_seen:
            continue
        state.feed_seen.add(key)
        product = entry.get("title") or "Unknown"
        status = entry.get("summary") or entry.get("updated") or "Update"
        if re.match(r"^Status:\s", status, re.IGNORECASE):
            status = status[8:].lstrip()  # drop leading "Status: "
        print(f"[{_ts()}] [{service_name}] Product: {product}")
        print(f"Status: {status}")
        print()


def _product_label(incident: dict[str, Any], components_by_id: dict[str, str]) -> str:
    name = incident.get("name") or "Unknown"
    return name.strip()


def _status_message(incident: dict[str, Any]) -> str:
    updates = incident.get("incident_updates") or []
    if not updates:
        return incident.get("status") or "No updates"
    latest = updates[0]
    body = (latest.get("body") or "").strip()
    if body:
        return body
    status = latest.get("status") or "update"
    return status.replace("_", " ").capitalize()


def load_components_from_summary(data: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for comp in data.get("components") or []:
        cid = comp.get("id")
        name = comp.get("name")
        if cid and name:
            out[cid] = name
    return out


def seed_seen_from_incidents(incidents_data: dict[str, Any], seen: dict[str, set[str]]) -> None:
    for inc in incidents_data.get("incidents") or []:
        inc_id = inc.get("id")
        if not inc_id:
            continue
        seen[inc_id] = set()
        for upd in inc.get("incident_updates") or []:
            upd_id = upd.get("id")
            if upd_id:
                seen[inc_id].add(upd_id)


def process_incidents(
    service_name: str,
    data: dict[str, Any],
    state: ServiceState,
) -> None:
    """Process incidents for one service; print only new updates. Updates state in place."""
    incidents = data.get("incidents") or []
    for inc in incidents:
        inc_id = inc.get("id")
        if not inc_id:
            continue
        updates = inc.get("incident_updates") or []
        ordered = sorted(updates, key=lambda u: (u.get("created_at") or "", u.get("id") or ""))
        for upd in ordered:
            upd_id = upd.get("id")
            if not upd_id:
                continue
            if inc_id not in state.seen:
                state.seen[inc_id] = set()
            if upd_id in state.seen[inc_id]:
                continue
            state.seen[inc_id].add(upd_id)
            product = _product_label(inc, state.components_by_id)
            body = (upd.get("body") or "").strip()
            status = body if body else (upd.get("status") or "update").replace("_", " ").capitalize()
            print(f"[{_ts()}] [{service_name}] Product: {product}")
            print(f"Status: {status}")
            print()


def load_services_from_config(path: Path) -> list[ServiceConfig]:
    """Load list of ServiceConfig from JSON. Supports "feed_url" (event-based) or "incidents_url"+"summary_url" (API)."""
    text = path.read_text()
    raw = json.loads(text)
    services = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        name = item.get("name", "unknown")
        feed_url = item.get("feed_url", "")
        incidents_url = item.get("incidents_url", "")
        summary_url = item.get("summary_url", "")
        services.append(ServiceConfig(name=name, incidents_url=incidents_url, summary_url=summary_url, feed_url=feed_url))
    return services


async def poll_one_cycle(
    session: aiohttp.ClientSession,
    services: list[ServiceConfig],
    states: dict[str, ServiceState],
    semaphore: asyncio.Semaphore | None,
) -> None:
    """
    For each service: if feed_url is set, fetch ATOM feed (event-based, conditional GET);
    else fetch incidents + summary JSON. Process only new events/updates.
    """
    feed_services = [s for s in services if s.feed_url]
    api_services = [s for s in services if not s.feed_url and s.incidents_url]

    # Feed-based: fetch all feeds concurrently
    feed_tasks = []
    for svc in feed_services:
        state = states[svc.name]
        t = asyncio.create_task(
            fetch_feed(
                session, svc.feed_url,
                etag=state.feed_etag, last_modified=state.feed_last_modified,
                semaphore=semaphore,
            )
        )
        feed_tasks.append((svc, t))

    # API-based: fetch summary + incidents for each
    api_tasks = []
    for svc in api_services:
        state = states[svc.name]
        t_summary = asyncio.create_task(fetch_json(session, svc.summary_url, etag=state.summary_etag, semaphore=semaphore))
        t_incidents = asyncio.create_task(fetch_json(session, svc.incidents_url, etag=state.incidents_etag, semaphore=semaphore))
        api_tasks.append((svc, t_summary, t_incidents))

    # Process feed responses
    for svc, t in feed_tasks:
        body, etag, last_modified = await t
        state = states[svc.name]
        state.feed_etag = etag
        state.feed_last_modified = last_modified
        if body is None:
            continue
        entries = parse_atom_entries(body)
        if entries and not state.feed_seen:
            # First run: seed so we only emit future events
            for e in entries:
                state.feed_seen.add((e.get("id") or "", e.get("updated") or ""))
        else:
            process_feed_entries(svc.name, entries, state)

    # Process API responses
    for svc, t_summary, t_incidents in api_tasks:
        state = states[svc.name]
        summary_data, state.summary_etag = await t_summary
        incidents_data, state.incidents_etag = await t_incidents
        if summary_data:
            state.components_by_id = load_components_from_summary(summary_data)
        if incidents_data:
            if not state.initial_seeded:
                seed_seen_from_incidents(incidents_data, state.seen)
                state.initial_seeded = True
            process_incidents(svc.name, incidents_data, state)


async def run_tracker(
    services: list[ServiceConfig],
    poll_interval: float = POLL_INTERVAL_SEC,
    max_concurrent: int = MAX_CONCURRENT_REQUESTS,
) -> None:
    """
    Main async loop: each cycle fetches all services concurrently (with optional
    semaphore), then processes responses. Scales to 100+ services in one process.
    """
    states: dict[str, ServiceState] = {svc.name: ServiceState() for svc in services}
    semaphore = asyncio.Semaphore(max_concurrent) if max_concurrent > 0 else None

    print(f"[{_ts()}] Tracking {len(services)} service(s). Poll interval: {poll_interval}s.", file=sys.stderr)
    for svc in services:
        url = svc.feed_url or svc.incidents_url
        mode = "feed (event-based)" if svc.feed_url else "API"
        print(f"[{_ts()}]  - {svc.name} [{mode}]: {url}", file=sys.stderr)
    print("-" * 60, file=sys.stderr)

    async with aiohttp.ClientSession() as session:
        try:
            while True:
                await poll_one_cycle(session, services, states, semaphore)
                await asyncio.sleep(poll_interval)
        except KeyboardInterrupt:
            print(f"[{_ts()}] Keyboard interrupt. Exiting.", file=sys.stderr)



async def run_once(services: list[ServiceConfig]) -> None:
    """Fetch once per service (concurrently); for feed use feed, else API. Print latest per incident/entry."""
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)

    async def do_feed(session: aiohttp.ClientSession, svc: ServiceConfig) -> bool:
        body, _, _ = await fetch_feed(session, svc.feed_url, semaphore=semaphore)
        if not body:
            return False
        entries = parse_atom_entries(body)
        if not entries:
            return False
        for e in entries:
            print(f"[{_ts()}] [{svc.name}] Product: {e.get('title', 'Unknown')}")
            print(f"Status: {e.get('summary', 'Update')}")
            print()
        return True

    async def do_api(session: aiohttp.ClientSession, svc: ServiceConfig) -> bool:
        summary_data, _ = await fetch_json(session, svc.summary_url, etag=None, semaphore=semaphore)
        incidents_data, _ = await fetch_json(session, svc.incidents_url, etag=None, semaphore=semaphore)
        components = load_components_from_summary(summary_data) if summary_data else {}
        if not incidents_data or not incidents_data.get("incidents"):
            return False
        for inc in incidents_data.get("incidents") or []:
            product = _product_label(inc, components)
            status = _status_message(inc)
            print(f"[{_ts()}] [{svc.name}] Product: {product}")
            print(f"Status: {status}")
            print()
        return True

    async with aiohttp.ClientSession() as session:
        tasks = [
            do_feed(session, svc) if svc.feed_url else do_api(session, svc)
            for svc in services
        ]
        results = await asyncio.gather(*tasks)
    if not any(results):
        print(f"[{_ts()}] No incidents in history for any service.", file=sys.stderr)


def get_default_services() -> list[ServiceConfig]:
    """Default: OpenAI via ATOM feed (event-based)."""
    return [
        ServiceConfig(name="OpenAI", feed_url=OPENAI_FEED_URL),
    ]


def main() -> None:
    p = argparse.ArgumentParser(description="Track status pages for new incidents/updates (multi-service).")
    p.add_argument(
        "--once",
        action="store_true",
        help="Fetch once and print latest status per incident, then exit.",
    )
    p.add_argument(
        "--interval",
        type=float,
        default=POLL_INTERVAL_SEC,
        help=f"Poll interval in seconds (default: {POLL_INTERVAL_SEC}).",
    )
    p.add_argument(
        "--config",
        type=Path,
        default=None,
        help="JSON file with list of services: [{\"name\": \"...\", \"incidents_url\": \"...\", \"summary_url\": \"...\"}]",
    )
    p.add_argument(
        "--max-concurrent",
        type=int,
        default=MAX_CONCURRENT_REQUESTS,
        help=f"Max concurrent HTTP requests (0 = unlimited). Default: {MAX_CONCURRENT_REQUESTS}.",
    )
    args = p.parse_args()

    if args.config is not None:
        if not args.config.exists():
            print(f"Config file not found: {args.config}", file=sys.stderr)
            sys.exit(1)
        services = load_services_from_config(args.config)
        if not services:
            print("No services in config file.", file=sys.stderr)
            sys.exit(1)
    else:
        services = get_default_services()

    if args.once:
        asyncio.run(run_once(services))
    else:
        asyncio.run(run_tracker(
            services,
            poll_interval=args.interval,
            max_concurrent=args.max_concurrent,
        ))


if __name__ == "__main__":
    main()

# Status Page Tracker

A Python script that monitors status pages (e.g. [OpenAI](https://status.openai.com/)) and prints **new** incidents and updates to the console. It supports **event-based** tracking via ATOM feeds and scales to many services in a single process.

## Overview

- **Event-based (ATOM feed)** — Default for OpenAI. Uses the status page’s ATOM feed (e.g. `https://status.openai.com/history.atom`). Each feed entry is one event; we only react when the feed changes and only print entries we haven’t seen. Uses conditional GET when supported (304 = no work).
- **API (JSON)** — For providers that expose Statuspage-style APIs: `incidents.json` and `summary.json`. Same “only new updates” behaviour with ETag when available.
- **Multi-service** — Track one or many status pages from a single config; all are fetched concurrently each cycle.

## Requirements

- **Python 3.10+**
- **aiohttp** — see `requirements.txt`

## Installation

```bash
python3 -m venv env
source env/bin/activate   # Windows: env\Scripts\activate
pip install -r requirements.txt
```

## Usage

| Command | Description |
|--------|--------------|
| `python status_tracker.py` | Track default service (OpenAI via ATOM). Poll every 90s; print only new incidents/updates. |
| `python status_tracker.py --once` | Fetch once, print latest status per incident/entry, then exit. |
| `python status_tracker.py --config services.json` | Track all services defined in the config file. |
| `python status_tracker.py --interval 60` | Use a 60-second poll interval (default: 90). |
| `python status_tracker.py --max-concurrent 100` | Allow up to 100 concurrent HTTP requests (default: 50; use `0` for no limit). |

## Configuration

Config is a JSON array. Each item is one service.

**Event-based (ATOM feed)** — use `feed_url`:

```json
{
  "name": "OpenAI",
  "feed_url": "https://status.openai.com/history.atom"
}
```

**API (Statuspage-style)** — use `incidents_url` and `summary_url`:

```json
{
  "name": "GitHub",
  "incidents_url": "https://www.githubstatus.com/api/v2/incidents.json",
  "summary_url": "https://www.githubstatus.com/api/v2/summary.json"
}
```

Example multi-service config: `services.example.json`.

## Output

When a **new** incident or update is detected:

```
[2025-11-03 14:32:00] [OpenAI] Product: Chat Completions
Status: Degraded performance due to upstream issue
```

- **Product** — Incident title (e.g. “Increased latency in ChatGPT for some users”).
- **Status** — Latest update message or status (e.g. Resolved, Investigating).

On startup we seed state from the current feed/API and **do not** print that history; only **subsequent** new events are printed.

## Event-based behaviour

1. **Feed as event stream** — The ATOM feed is a list of entries; each entry is one incident or update. We treat it as an event stream.
2. **Conditional GET** — We send `If-None-Match` and `If-Modified-Since` when we have them. If the server responds **304 Not Modified**, we do no parsing and no work until the next poll.
3. **Emit only new events** — We track `(entry id, updated)` per service. We print only when we see an entry we haven’t seen before (new incident or new update to an incident).

So we only do real work when the feed (or API) actually changes, which scales well to 100+ status pages.

## Scaling to many services

- Add all services to one JSON config; each can use `feed_url` or `incidents_url` + `summary_url`.
- All services are fetched **concurrently** each poll cycle; `--max-concurrent` caps simultaneous requests.
- Each service has its own state (seen entries/updates, ETags). No shared state between services.

## License

Use as you like; no formal license specified.

# Slack Channel Scraper

## Architecture

Single-file Python CLI (`slack_scraper.py`, ~790 lines) with 3 commands:

```
slack_scraper.py
├── extract   — Download channel members via Slack internal API
├── crossref  — Find users in both channel A and channel B (offline CSV operation)
└── history   — Fetch message history for specific users
```

## Auth

Slack's official API is unavailable (no custom app on third-party workspaces). Instead we use the browser session approach — same as Phantombuster:

1. `d` cookie (`xoxd-...`) from browser → set as `SLACK_COOKIE` in `.env`
2. `xoxc-` token from localStorage → set as `SLACK_TOKEN` in `.env` (or auto-extracted from workspace HTML / `client.boot` endpoint)
3. Both are sent with every API call: cookie as header, token as form param

Tokens expire periodically. On auth errors, prompt the user to grab fresh credentials from browser dev tools.

## Data flow

```
extract:
  Slack API → member IDs (paginated) → profile fetch (10 concurrent workers) → CSV per channel

crossref:
  CSV files on disk → set intersection → crossref CSV with LinkedIn search URLs

history:
  Slack search.messages API → CSV per user in user_history/ subfolder
```

## Output structure

```
output/{workspace_name}/
├── {channel}_members.csv           # One per extracted channel
├── crossref_{ch_a}_x_{ch_b}.csv   # Cross-reference results
├── user_history/
│   └── user_{user_id}_history.csv  # Message history per user
└── .cache/
    ├── profiles.json               # Cached user profiles (keyed by user ID)
    └── channels.json               # Cached channel name→ID mapping
```

Workspace name is auto-detected via `team.info` API (not derived from the URL).

## Rate limiting

- `threading.Semaphore(10)` limits concurrent requests
- 0.1s delay per request (~10 req/s throughput)
- 429 responses trigger `Retry-After` sleep + retry (max 3 attempts)
- Profile cache prevents re-fetching on subsequent runs

## Key design decisions

- **Single file**: No need for packages/modules — it's a personal CLI tool
- **No `all_members.csv`**: Each channel gets its own CSV. Combined export was removed to avoid resource waste on large workspaces
- **Crossref is offline**: Operates on previously-extracted CSVs, no API calls needed
- **Interactive crossref**: When run without args, lists available channels and prompts user to pick
- **Channel input flexibility**: Accepts channel names, IDs (`C...`), or full Slack URLs (`https://app.slack.com/client/T.../C...`)

## Dependencies

- `requests` — HTTP client
- `python-dotenv` — `.env` file loading
- Everything else is stdlib (`csv`, `json`, `argparse`, `concurrent.futures`, `threading`)

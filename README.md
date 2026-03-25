# Slack Channel Scraper

CLI tool to extract members from Slack channels, cross-reference users across channels, pull message history, and enrich leads with LinkedIn data. Built for lead generation workflows.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Then fill in `.env` with your Slack credentials (see below).

### Getting your credentials

Open Slack in your browser (`https://app.slack.com`), then:

1. **`SLACK_COOKIE`** — Open Dev Tools (F12) → Application → Cookies → `https://app.slack.com` → copy the `d` cookie value (starts with `xoxd-`)

2. **`SLACK_TOKEN`** — In Dev Tools → Console, paste:
   ```js
   JSON.parse(localStorage.localConfig_v2).teams["YOUR_TEAM_ID"].token
   ```
   Replace `YOUR_TEAM_ID` with the workspace ID from your Slack URL (`https://app.slack.com/client/TXXXXXXXX/...` — the `T...` part). Copy the `xoxc-...` value.

3. **`SLACK_WORKSPACE_URL`** — Your workspace's `{name}.slack.com` URL (NOT `app.slack.com`). Example: `https://dbtcommunity.slack.com`. You can find it in Slack → Settings → About this workspace.

## Usage

### Extract channel members

```bash
# Test auth and channel resolution (no data fetched)
python slack_scraper.py extract --channels "channel-name" --dry-run

# Extract by channel name
python slack_scraper.py extract --channels "leading-data-teams"

# Extract by channel URL (paste from browser)
python slack_scraper.py extract --channels "https://app.slack.com/client/T055CQZV7L6/C05694G1XPS"

# Multiple channels (comma-separated)
python slack_scraper.py extract --channels "leading-data-teams,tools-looker"
```

### Cross-reference two channels

Find users who appear in both channels:

```bash
# Interactive mode — lists available channels and lets you pick
python slack_scraper.py crossref

# Explicit channels
python slack_scraper.py crossref --channel-a "leading-data-teams" --channel-b "tools-looker"

# Specify workspace folder (if you have multiple)
python slack_scraper.py crossref --workspace-name "dbtcommunity"
```

### Fetch user message history

```bash
# Single user
python slack_scraper.py history --user-ids "U01ABCDEF" --limit 50

# Multiple users
python slack_scraper.py history --user-ids "U01ABC,U02DEF" --limit 100
```

### Search for prospect signals

Search workspace messages for keywords (frustration, tool comparisons, etc.):

```bash
# Use built-in keyword presets (frustration, tool comparison, migration signals)
python slack_scraper.py prospect

# Custom keywords
python slack_scraper.py prospect --keywords "expensive,switching,alternative"

# Limit to last 30 days
python slack_scraper.py prospect --days 30
```

### Enrich leads with LinkedIn data

Enrich a CSV of leads with LinkedIn profile data (title, company, company size):

```bash
# Full pipeline: DuckDuckGo search + headless browser fallback
python slack_scraper.py enrich --input "output/getdbt/icp_shortlist.csv"

# Company size lookup only (for leads already matched)
python slack_scraper.py enrich --input "leads.csv" --company-size-only

# Filter to specific tier
python slack_scraper.py enrich --input "leads.csv" --company-size-only --tier "Decision Maker"

# Control delay between requests (default 5s)
python slack_scraper.py enrich --input "leads.csv" --delay 10
```

Requires a headless browser (gstack browse skill) for the browser pass. DuckDuckGo search works without any additional setup.

## Output

All files go to `output/{workspace_name}/`:

```
output/
└── dbtcommunity/
    ├── leading-data-teams_members.csv
    ├── tools-looker_members.csv
    ├── crossref/
    │   └── leading-data-teams_x_tools-looker.csv
    ├── user_history/
    │   ├── user_U01ABC_history.csv
    │   └── user_U02DEF_history.csv
    └── .cache/
        ├── profiles.json
        └── channels.json
```

| Command | Output |
|---------|--------|
| extract | `{channel}_members.csv` per channel |
| crossref | `crossref/{channel_a}_x_{channel_b}.csv` |
| history | `user_history/user_{id}_history.csv` per user |
| prospect | `prospects/prospect_results.csv` |
| enrich | `enriched/enriched_{input_name}.csv` + `.cache/linkedin_enrich.json` |

Profiles and channel mappings are cached in `.cache/` — re-runs skip already-fetched data.

## Notes

- Cookie and token expire periodically. If you get auth errors, grab fresh ones from the browser.
- Rate limits are respected automatically (retries on 429).
- Large channels (4k+ members) take a few minutes due to rate limiting.
- The workspace name is auto-detected from the Slack API (not the URL).

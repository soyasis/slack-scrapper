#!/usr/bin/env python3
"""
Slack Channel Scraper & Lead Cross-Referencing Tool

Extracts members from Slack channels, cross-references across channels,
and pulls message history for lead generation.

Usage:
    python slack_scraper.py extract --channels "channel-name" [--dry-run]
    python slack_scraper.py crossref [--channel-a "ch1" --channel-b "ch2"]
    python slack_scraper.py history --user-ids "U01ABC,U02DEF" [--limit 100]
    python slack_scraper.py prospect [--keywords "budget,renewal"] [--days 90]
    python slack_scraper.py enrich --input "path/to/shortlist.csv" [--delay 5] [--limit 20]
"""

import argparse
import csv
import json
import os
import re
import sys
import tempfile
import time
import urllib.parse
from datetime import datetime, timezone
import subprocess
import shutil
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Semaphore

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass  # python-dotenv not installed, rely on env vars

import requests

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DEFAULT_WORKSPACE_URL = "https://dbtcommunity.slack.com"
BASE_OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")

# These are set in main() based on workspace URL
OUTPUT_DIR = None
CACHE_DIR = None
PROFILE_CACHE_PATH = None
CHANNEL_CACHE_PATH = None


def init_output_dirs(workspace_name):
    """Set output paths based on workspace name. Call from main()."""
    global OUTPUT_DIR, CACHE_DIR, PROFILE_CACHE_PATH, CHANNEL_CACHE_PATH
    OUTPUT_DIR = os.path.join(BASE_OUTPUT_DIR, workspace_name)
    CACHE_DIR = os.path.join(OUTPUT_DIR, ".cache")
    PROFILE_CACHE_PATH = os.path.join(CACHE_DIR, "profiles.json")
    CHANNEL_CACHE_PATH = os.path.join(CACHE_DIR, "channels.json")


def get_workspace_domain(token, cookie):
    """Fetch workspace domain name via team.info API."""
    try:
        resp = requests.post(
            "https://slack.com/api/team.info",
            headers={"Cookie": f"d={cookie}"},
            data={"token": token},
            timeout=15,
        )
        data = resp.json()
        if data.get("ok"):
            return data["team"].get("domain", "default")
    except Exception:
        pass
    return "default"

CSV_COLUMNS = [
    "id", "firstName", "lastName", "pictureUrl", "fullName", "title",
    "displayName", "email", "phone", "skype", "timezone", "admin",
    "lastUpdate", "query", "channel",
]

# Rate limiting: max 3 concurrent requests
REQUEST_SEMAPHORE = Semaphore(3)
REQUEST_DELAY = 1.0  # seconds between requests per worker

# ---------------------------------------------------------------------------
# Prospect keyword presets
# ---------------------------------------------------------------------------

PROSPECT_KEYWORDS = {
    "frustration": {
        "signal_score": 1.0,
        "keywords": [
            "expensive", "pricing", "cost too", "frustrating", "slow",
            "broken", "hate", "annoying", "workaround", "missing feature",
            "deal breaker", "painful", "clunky", "nightmare",
            "switching from", "migrating away", "dropping", "canceling",
        ],
    },
    "migration": {
        "signal_score": 0.9,
        "keywords": [
            "migrating from", "moving away from", "replacing metabase",
            "replacing looker", "dbt metrics layer", "semantic layer",
            "self-serve analytics",
        ],
    },
    "evaluation": {
        "signal_score": 0.8,
        "keywords": [
            "lightdash", "preset", "hex", "mode analytics",
            "which bi tool", "recommend a bi", "open source bi",
            "evaluating", "comparison", "alternative to", "looking for",
            "anyone tried", "thoughts on", "replaced looker",
            "replaced metabase",
        ],
    },
}

# Title scoring for ICP matching
TITLE_PATTERNS = [
    (r"\b(head|vp|vice president|chief|cto|cdo|cao)\b", 1.0),
    (r"\b(director)\b", 1.0),
    (r"\b(manager|lead|principal)\b", 0.7),
    (r"\b(senior|staff|sr\.)\b", 0.4),
]


# ---------------------------------------------------------------------------
# Cache helpers
# ---------------------------------------------------------------------------

def load_cache(cache_path):
    """Load JSON cache from disk. Returns empty dict if missing/corrupt."""
    try:
        with open(cache_path, "r") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_cache(cache_path, data):
    """Atomically write JSON cache to disk."""
    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=os.path.dirname(cache_path), suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, cache_path)
    except Exception:
        os.unlink(tmp_path)
        raise


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

def get_xoxc_token(cookie, workspace_url):
    """
    Extract the xoxc- API token using the d cookie.

    Primary: GET workspace HTML and regex parse api_token.
    Fallback: POST /api/client.boot.
    """
    headers = {
        "Cookie": f"d={cookie}",
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                      "Chrome/131.0.0.0 Safari/537.36",
    }

    # Primary: parse from workspace HTML
    try:
        resp = requests.get(workspace_url, headers=headers, allow_redirects=True, timeout=30)
        resp.raise_for_status()
        match = re.search(r'"api_token"\s*:\s*"(xoxc-[^"]+)"', resp.text)
        if match:
            return match.group(1)
        # Also try boot_data pattern
        match = re.search(r'"token"\s*:\s*"(xoxc-[^"]+)"', resp.text)
        if match:
            return match.group(1)
    except requests.RequestException as e:
        print(f"  Warning: HTML token extraction failed: {e}")

    # Fallback: client.boot endpoint
    print("  Trying client.boot fallback...")
    try:
        resp = requests.post(
            f"{workspace_url}/api/client.boot",
            headers=headers,
            data={"token": ""},
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        if data.get("ok"):
            token = data.get("self", {}).get("token") or data.get("api_token")
            if token and token.startswith("xoxc-"):
                return token
    except requests.RequestException as e:
        print(f"  Warning: client.boot fallback failed: {e}")

    return None


def slack_api_call(endpoint, token, cookie, workspace_url, params=None, max_retries=5):
    """
    Make a POST request to Slack's internal API.

    Handles rate limiting (429 + Retry-After) and auth errors (401/403).
    """
    url = f"{workspace_url}/api/{endpoint}"
    headers = {
        "Cookie": f"d={cookie}",
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                      "AppleWebKit/537.36 (KHTML, like Gecko) "
                      "Chrome/131.0.0.0 Safari/537.36",
    }
    form_data = {"token": token}
    if params:
        form_data.update(params)

    for attempt in range(max_retries):
        REQUEST_SEMAPHORE.acquire()
        try:
            time.sleep(REQUEST_DELAY)
            resp = requests.post(url, headers=headers, data=form_data, timeout=30)

            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", 5))
                backoff = retry_after + (attempt * 2)  # exponential backoff
                print(f"  Rate limited. Waiting {backoff}s (attempt {attempt + 1}/{max_retries})...")
                time.sleep(backoff)
                continue

            if resp.status_code in (401, 403):
                print(f"\n  ERROR: Authentication failed (HTTP {resp.status_code}).")
                print("  Your Slack cookie has likely expired.")
                print("  Get a fresh 'd' cookie from browser dev tools and update .env")
                sys.exit(1)

            resp.raise_for_status()
            data = resp.json()

            if not data.get("ok"):
                error = data.get("error", "unknown")
                if error in ("not_authed", "invalid_auth", "token_revoked"):
                    print(f"\n  ERROR: Slack auth error: {error}")
                    print("  Your cookie or token has expired. Update .env with a fresh cookie.")
                    sys.exit(1)
                if error == "ratelimited":
                    retry_after = int(resp.headers.get("Retry-After", 5))
                    backoff = retry_after + (attempt * 2)
                    print(f"  Rate limited (API). Waiting {backoff}s (attempt {attempt + 1}/{max_retries})...")
                    time.sleep(backoff)
                    continue
                raise RuntimeError(f"Slack API error: {error}")

            return data
        finally:
            REQUEST_SEMAPHORE.release()

    raise RuntimeError(f"Max retries exceeded for {endpoint}")


# ---------------------------------------------------------------------------
# Channel resolution
# ---------------------------------------------------------------------------

def parse_channel_input(raw):
    """Extract channel ID from a Slack URL or return as-is."""
    # Handle URLs like https://app.slack.com/client/T055CQZV7L6/C05694G1XPS
    match = re.search(r"/(C[A-Z0-9]+)", raw)
    if match:
        return match.group(1)
    return raw.strip()


def resolve_channel(name_or_id, token, cookie, workspace_url, channel_cache):
    """
    Resolve a channel name, ID, or URL to a (channel_id, channel_name) tuple.

    Accepts: channel name, channel ID (C...), or full Slack URL.
    """
    # Parse URL if needed
    name_or_id = parse_channel_input(name_or_id)

    # Direct ID — resolve name via API
    if name_or_id.startswith("C") and name_or_id.isalnum():
        # Check reverse cache (id → name)
        for cached_name, cached_id in channel_cache.items():
            if cached_id == name_or_id:
                return name_or_id, cached_name
        # Fetch name via conversations.info
        try:
            data = slack_api_call("conversations.info", token, cookie, workspace_url, {"channel": name_or_id})
            ch_name = data.get("channel", {}).get("name", name_or_id)
            channel_cache[ch_name] = name_or_id
            save_cache(CHANNEL_CACHE_PATH, channel_cache)
            return name_or_id, ch_name
        except Exception:
            return name_or_id, name_or_id

    # Check cache
    if name_or_id in channel_cache:
        return channel_cache[name_or_id], name_or_id

    # Fetch via conversations.list
    print(f"  Resolving channel '{name_or_id}' via API...")
    cursor = None
    while True:
        params = {"types": "public_channel", "limit": "1000"}
        if cursor:
            params["cursor"] = cursor

        data = slack_api_call("conversations.list", token, cookie, workspace_url, params)
        for ch in data.get("channels", []):
            channel_cache[ch["name"]] = ch["id"]
            if ch["name"] == name_or_id:
                save_cache(CHANNEL_CACHE_PATH, channel_cache)
                return ch["id"], name_or_id

        cursor = data.get("response_metadata", {}).get("next_cursor")
        if not cursor:
            break

    save_cache(CHANNEL_CACHE_PATH, channel_cache)
    return None, name_or_id


# ---------------------------------------------------------------------------
# Profile fetching
# ---------------------------------------------------------------------------

def fetch_profile(user_id, token, cookie, workspace_url):
    """Fetch a single user's profile via users.info."""
    data = slack_api_call("users.info", token, cookie, workspace_url, {"user": user_id})
    return data.get("user", {})


def profile_to_row(user_data, channel_name, channel_id):
    """Convert a Slack user object to a CSV row dict."""
    profile = user_data.get("profile", {})
    return {
        "id": user_data.get("id", ""),
        "firstName": profile.get("first_name", ""),
        "lastName": profile.get("last_name", ""),
        "pictureUrl": profile.get("image_192", profile.get("image_72", "")),
        "fullName": profile.get("real_name", ""),
        "title": profile.get("title", ""),
        "displayName": profile.get("display_name", ""),
        "email": profile.get("email", ""),
        "phone": profile.get("phone", ""),
        "skype": profile.get("skype", ""),
        "timezone": user_data.get("tz_label", user_data.get("tz", "")),
        "admin": str(user_data.get("is_admin", False)),
        "lastUpdate": str(user_data.get("updated", "")),
        "query": channel_name,
        "channel": channel_id,
    }


# ---------------------------------------------------------------------------
# Extract command
# ---------------------------------------------------------------------------

def get_channel_members(channel_id, token, cookie, workspace_url):
    """Fetch all member user IDs for a channel (paginated)."""
    members = []
    cursor = None
    while True:
        params = {"channel": channel_id, "limit": "200"}
        if cursor:
            params["cursor"] = cursor
        data = slack_api_call("conversations.members", token, cookie, workspace_url, params)
        members.extend(data.get("members", []))
        cursor = data.get("response_metadata", {}).get("next_cursor")
        if not cursor:
            break
        print(f"    Fetched {len(members)} member IDs so far...")
    return members


def write_csv(filepath, rows):
    """Write rows to a CSV file."""
    os.makedirs(os.path.dirname(filepath), exist_ok=True)
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def cmd_extract(channels_str, token, cookie, workspace_url, dry_run=False):
    """Extract members from one or more Slack channels."""
    channel_names = [c.strip() for c in channels_str.split(",") if c.strip()]
    channel_cache = load_cache(CHANNEL_CACHE_PATH)
    profile_cache = load_cache(PROFILE_CACHE_PATH)

    print(f"\nResolving {len(channel_names)} channel(s)...")
    resolved = []
    for name in channel_names:
        ch_id, ch_name = resolve_channel(name, token, cookie, workspace_url, channel_cache)
        if ch_id is None:
            print(f"  WARNING: Channel '{name}' not found. Skipping.")
            continue
        resolved.append((ch_id, ch_name))
        print(f"  {ch_name} -> {ch_id}")

    if dry_run:
        print("\n--dry-run: Auth OK, channels resolved. Exiting.")
        return

    # Safety check: if multiple channels, warn about large ones
    LARGE_CHANNEL_THRESHOLD = 500
    if len(resolved) > 1:
        # Peek at member counts before fetching profiles
        large_channels = []
        for ch_id, ch_name in resolved:
            data = slack_api_call("conversations.info", token, cookie, workspace_url, {"channel": ch_id})
            count = data.get("channel", {}).get("num_members", 0)
            if count > LARGE_CHANNEL_THRESHOLD:
                large_channels.append((ch_name, count))

        if large_channels:
            print(f"\n  WARNING: Large channels detected (>{LARGE_CHANNEL_THRESHOLD} members):")
            for name, count in large_channels:
                print(f"    #{name}: {count} members")
            print(f"\n  Extracting multiple large channels in one run may trigger rate limits.")
            print(f"  Recommendation: extract large channels one at a time.")
            try:
                answer = input("  Continue anyway? (y/N): ").strip().lower()
                if answer != "y":
                    print("  Aborted. Run each channel separately.")
                    return
            except (EOFError, KeyboardInterrupt):
                print("\n  Aborted.")
                return

    for ch_id, ch_name in resolved:
        print(f"\nExtracting members from #{ch_name} ({ch_id})...")

        # Get member IDs
        member_ids = get_channel_members(ch_id, token, cookie, workspace_url)
        print(f"  Found {len(member_ids)} members")

        # Split into cached and uncached
        uncached_ids = [uid for uid in member_ids if uid not in profile_cache]
        cached_ids = [uid for uid in member_ids if uid in profile_cache]
        print(f"  {len(cached_ids)} cached, {len(uncached_ids)} to fetch")

        # Fetch uncached profiles concurrently
        if uncached_ids:
            done_count = 0
            failed_ids = []

            with ThreadPoolExecutor(max_workers=3) as executor:
                futures = {
                    executor.submit(fetch_profile, uid, token, cookie, workspace_url): uid
                    for uid in uncached_ids
                }
                for future in as_completed(futures):
                    uid = futures[future]
                    try:
                        user_data = future.result()
                        if user_data:
                            profile_cache[uid] = user_data
                    except Exception as e:
                        failed_ids.append(uid)
                        print(f"    Failed to fetch {uid}: {e}")

                    done_count += 1
                    if done_count % 50 == 0 or done_count == len(uncached_ids):
                        print(f"    Fetching profiles... {done_count}/{len(uncached_ids)}")

            # Save cache after each channel
            save_cache(PROFILE_CACHE_PATH, profile_cache)

            if failed_ids:
                print(f"  WARNING: Failed to fetch {len(failed_ids)} profiles: {failed_ids[:5]}...")

        # Build CSV rows
        channel_rows = []
        for uid in member_ids:
            if uid in profile_cache:
                row = profile_to_row(profile_cache[uid], ch_name, ch_id)
                channel_rows.append(row)

        # Write per-channel CSV
        csv_path = os.path.join(OUTPUT_DIR, f"{ch_name}_members.csv")
        write_csv(csv_path, channel_rows)
        print(f"  Wrote {len(channel_rows)} rows to {csv_path}")


# ---------------------------------------------------------------------------
# Crossref command
# ---------------------------------------------------------------------------

def load_channel_csv(channel_name):
    """Load a channel's members CSV into a dict keyed by user ID."""
    filepath = os.path.join(OUTPUT_DIR, f"{channel_name}_members.csv")
    if not os.path.exists(filepath):
        print(f"  ERROR: CSV not found: {filepath}")
        print(f"  Run 'extract --channels \"{channel_name}\"' first.")
        return {}
    users = {}
    with open(filepath, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            users[row["id"]] = row
    return users


def list_available_channels(workspace_dir):
    """List extracted channel CSVs in a workspace dir."""
    if not os.path.exists(workspace_dir):
        return []
    channels = []
    for f in sorted(os.listdir(workspace_dir)):
        if f.endswith("_members.csv") and f != "all_members.csv":
            name = f.replace("_members.csv", "")
            filepath = os.path.join(workspace_dir, f)
            with open(filepath, "r", encoding="utf-8") as fh:
                count = sum(1 for _ in fh) - 1
            channels.append((name, count))
    return channels


def pick_channel(prompt_text, available, exclude=None):
    """Prompt user to pick a channel from available list."""
    choices = [(name, count) for name, count in available if name != exclude]
    if not choices:
        print("No channels available to pick from.")
        return None
    if len(choices) == 1:
        print(f"\n{prompt_text} {choices[0][0]} ({choices[0][1]} members)")
        return choices[0][0]
    print(f"\n{prompt_text}")
    for i, (name, count) in enumerate(choices, 1):
        print(f"  {i}) {name} ({count} members)")
    while True:
        try:
            selection = input("\nEnter number: ").strip()
            idx = int(selection) - 1
            if 0 <= idx < len(choices):
                return choices[idx][0]
            print(f"  Please enter a number between 1 and {len(choices)}")
        except (ValueError, IndexError, EOFError):
            print(f"  Please enter a number between 1 and {len(choices)}")


def cmd_crossref(channel_a_name, channel_b_name, workspace=None):
    """Cross-reference two channels to find users in both."""
    global OUTPUT_DIR

    # Determine workspace dir: explicit --workspace flag, or auto-detect
    if workspace:
        workspace_dir = os.path.join(BASE_OUTPUT_DIR, workspace)
    elif OUTPUT_DIR:
        workspace_dir = OUTPUT_DIR
    else:
        # List available workspaces for the user
        if not os.path.exists(BASE_OUTPUT_DIR):
            print(f"No output data found. Run 'extract' first to download channel members.")
            return
        workspaces = [d for d in sorted(os.listdir(BASE_OUTPUT_DIR))
                      if os.path.isdir(os.path.join(BASE_OUTPUT_DIR, d)) and not d.startswith(".")]
        if len(workspaces) == 1:
            workspace_dir = os.path.join(BASE_OUTPUT_DIR, workspaces[0])
            print(f"Using workspace: {workspaces[0]}")
        elif workspaces:
            print("\nAvailable workspaces:")
            for i, w in enumerate(workspaces, 1):
                print(f"  {i}) {w}")
            try:
                idx = int(input("\nPick workspace: ").strip()) - 1
                workspace_dir = os.path.join(BASE_OUTPUT_DIR, workspaces[idx])
            except (ValueError, IndexError, EOFError):
                print("Invalid selection.")
                return
        else:
            print(f"No workspace data found in {BASE_OUTPUT_DIR}/")
            return

    OUTPUT_DIR = workspace_dir

    # If channels not provided, let user pick interactively
    available = list_available_channels(workspace_dir)
    if not available:
        print(f"\nNo extracted channel CSVs found in {workspace_dir}/")
        print("Run 'extract' first to download channel members.")
        return

    if not channel_a_name:
        channel_a_name = pick_channel("Pick channel A:", available)
        if not channel_a_name:
            return

    if not channel_b_name:
        channel_b_name = pick_channel("Pick channel B:", available, exclude=channel_a_name)
        if not channel_b_name:
            return

    print(f"\nLoading channel A: {channel_a_name}")
    users_a = load_channel_csv(channel_a_name)
    if not users_a:
        return
    print(f"  {len(users_a)} users")

    print(f"Loading channel B: {channel_b_name}")
    users_b = load_channel_csv(channel_b_name)
    if not users_b:
        return
    print(f"  {len(users_b)} users")

    # Find users in both channels
    overlap_ids = set(users_a.keys()) & set(users_b.keys())

    results = []
    for uid in overlap_ids:
        user_row = users_a[uid]
        full_name = user_row.get("fullName", "")
        linkedin_query = urllib.parse.quote(full_name)
        results.append({
            "id": uid,
            "firstName": user_row.get("firstName", ""),
            "lastName": user_row.get("lastName", ""),
            "fullName": full_name,
            "title": user_row.get("title", ""),
            "displayName": user_row.get("displayName", ""),
            "email": user_row.get("email", ""),
            "timezone": user_row.get("timezone", ""),
            "channel_a": channel_a_name,
            "channel_b": channel_b_name,
            "profile_url": f"https://www.linkedin.com/search/results/all/?keywords={linkedin_query}",
        })

    # Sort by fullName
    results.sort(key=lambda r: r["fullName"])

    # Write CSV
    crossref_columns = [
        "id", "firstName", "lastName", "fullName", "title", "displayName",
        "email", "timezone", "channel_a", "channel_b", "profile_url",
    ]
    crossref_dir = os.path.join(OUTPUT_DIR, "crossref")
    os.makedirs(crossref_dir, exist_ok=True)
    crossref_path = os.path.join(crossref_dir, f"{channel_a_name}_x_{channel_b_name}.csv")
    with open(crossref_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=crossref_columns)
        writer.writeheader()
        writer.writerows(results)

    print(f"\nFound {len(results)} users in both channels")
    print(f"Wrote to {crossref_path}")

    if results:
        print(f"\nOverlapping users:")
        for r in results[:10]:
            print(f"  {r['fullName']} ({r['title']})")


# ---------------------------------------------------------------------------
# History command
# ---------------------------------------------------------------------------

def cmd_history(user_ids_str, limit, token, cookie, workspace_url):
    """Fetch message history for one or more users."""
    user_ids = [u.strip() for u in user_ids_str.split(",") if u.strip()]
    total_messages = 0

    profile_cache = load_cache(PROFILE_CACHE_PATH)

    for user_id in user_ids:
        # Resolve full name from cache or API
        if user_id in profile_cache:
            full_name = profile_cache[user_id].get("profile", {}).get("real_name", "")
        else:
            try:
                user_data = fetch_profile(user_id, token, cookie, workspace_url)
                if user_data:
                    profile_cache[user_id] = user_data
                    save_cache(PROFILE_CACHE_PATH, profile_cache)
                    full_name = user_data.get("profile", {}).get("real_name", "")
                else:
                    full_name = ""
            except Exception:
                full_name = ""

        display = f"{full_name} ({user_id})" if full_name else user_id
        print(f"\nFetching messages for {display} (limit: {limit})...")

        messages = []
        page = 1
        remaining = limit

        while remaining > 0:
            count = min(remaining, 100)
            params = {
                "query": f"from:<@{user_id}>",
                "count": str(count),
                "sort": "timestamp",
                "sort_dir": "desc",
                "page": str(page),
            }

            data = slack_api_call("search.messages", token, cookie, workspace_url, params)
            matches = data.get("messages", {}).get("matches", [])

            if not matches:
                break

            for msg in matches:
                messages.append({
                    "user_id": user_id,
                    "full_name": full_name,
                    "timestamp": msg.get("ts", ""),
                    "channel": msg.get("channel", {}).get("id", ""),
                    "channel_name": msg.get("channel", {}).get("name", ""),
                    "text": msg.get("text", ""),
                })

            remaining -= len(matches)
            page += 1

            total_in_response = data.get("messages", {}).get("total", 0)
            if len(messages) >= total_in_response:
                break

        # Resolve missing channel names
        channel_cache = load_cache(CHANNEL_CACHE_PATH)
        # Build reverse lookup: id → name
        id_to_name = {v: k for k, v in channel_cache.items()}
        unresolved_ids = set()
        for msg in messages:
            if not msg["channel_name"] and msg["channel"]:
                unresolved_ids.add(msg["channel"])

        # Fetch names for unresolved channels (one API call each, cached)
        for ch_id in unresolved_ids:
            if ch_id in id_to_name:
                continue
            try:
                data = slack_api_call("conversations.info", token, cookie, workspace_url, {"channel": ch_id})
                ch_name = data.get("channel", {}).get("name", "")
                if ch_name:
                    id_to_name[ch_id] = ch_name
                    channel_cache[ch_name] = ch_id
            except Exception:
                pass
        if unresolved_ids:
            save_cache(CHANNEL_CACHE_PATH, channel_cache)

        # Fill in channel names
        for msg in messages:
            if not msg["channel_name"]:
                ch = msg["channel"]
                if ch in id_to_name:
                    msg["channel_name"] = id_to_name[ch]
                elif ch.startswith("D"):
                    msg["channel_name"] = "DM"
                elif ch.startswith("G"):
                    msg["channel_name"] = "group-DM"

        # Write CSV
        if messages:
            history_columns = ["user_id", "full_name", "timestamp", "channel", "channel_name", "text"]
            history_dir = os.path.join(OUTPUT_DIR, "user_history")
            history_path = os.path.join(history_dir, f"user_{user_id}_history.csv")
            os.makedirs(history_dir, exist_ok=True)
            with open(history_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=history_columns)
                writer.writeheader()
                writer.writerows(messages)
            print(f"  Wrote {len(messages)} messages to {history_path}")
        else:
            print(f"  No messages found for {user_id}")

        # Per-user summary
        if messages:
            channels_active = sorted(set(m["channel_name"] for m in messages if m["channel_name"]))
            timestamps = [float(m["timestamp"]) for m in messages if m["timestamp"]]
            date_range = ""
            if timestamps:
                oldest = time.strftime("%Y-%m-%d", time.localtime(min(timestamps)))
                newest = time.strftime("%Y-%m-%d", time.localtime(max(timestamps)))
                date_range = f"{oldest} to {newest}"

            print(f"  Summary for {user_id}:")
            print(f"    Messages: {len(messages)}")
            print(f"    Active in: {', '.join(channels_active) if channels_active else 'N/A'}")
            print(f"    Date range: {date_range or 'N/A'}")

        total_messages += len(messages)

    print(f"\nTotal: {len(user_ids)} user(s), {total_messages} message(s)")


# ---------------------------------------------------------------------------
# Prospect command
# ---------------------------------------------------------------------------

def score_title(title):
    """Score a Slack title against ICP title patterns. Returns 0.0-1.0."""
    if not title:
        return 0.2
    title_lower = title.lower()
    for pattern, score in TITLE_PATTERNS:
        if re.search(pattern, title_lower):
            return score
    return 0.2


def score_recency(ts_str, now=None):
    """Score a message timestamp by recency. Returns 0.0-1.0."""
    if now is None:
        now = datetime.now(timezone.utc)
    try:
        msg_time = datetime.fromtimestamp(float(ts_str), tz=timezone.utc)
        days_ago = (now - msg_time).days
    except (ValueError, TypeError, OSError):
        return 0.1
    if days_ago < 30:
        return 1.0
    elif days_ago < 60:
        return 0.7
    elif days_ago < 90:
        return 0.4
    else:
        return 0.1


def score_prospect_match(ts_str, signal_score, title):
    """Compute final prospect score: recency × 0.4 + signal × 0.4 + title × 0.2."""
    recency = score_recency(ts_str)
    title_s = score_title(title)
    return round(recency * 0.4 + signal_score * 0.4 + title_s * 0.2, 3)


def cmd_prospect(token, cookie, workspace_url, keywords_extra=None,
                 keywords_only=None, days=90, limit=100):
    """Search workspace for keyword signals and output a ranked prospect list."""

    profile_cache = load_cache(PROFILE_CACHE_PATH)
    channel_cache = load_cache(CHANNEL_CACHE_PATH)
    id_to_channel = {v: k for k, v in channel_cache.items()}

    # Build keyword list
    keyword_groups = []
    if keywords_only:
        # Custom only — skip presets
        for kw in keywords_only.split(","):
            kw = kw.strip()
            if kw:
                keyword_groups.append((kw, "custom", 0.8))
    else:
        # Built-in presets
        for group_name, group_data in PROSPECT_KEYWORDS.items():
            for kw in group_data["keywords"]:
                keyword_groups.append((kw, group_name, group_data["signal_score"]))
        # Plus any custom additions
        if keywords_extra:
            for kw in keywords_extra.split(","):
                kw = kw.strip()
                if kw:
                    keyword_groups.append((kw, "custom", 0.8))

    print(f"\nSearching for {len(keyword_groups)} keywords (last {days} days)...")

    # Build date filter
    from datetime import timedelta
    after_date = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")

    # Search for each keyword
    all_matches = {}  # keyed by (user_id, ts) to dedupe
    seen_user_ids = set()

    for i, (keyword, group_name, signal_score) in enumerate(keyword_groups):
        query = f'"{keyword}" after:{after_date}'
        page = 1
        found = 0

        while found < limit:
            count = min(limit - found, 100)
            params = {
                "query": query,
                "count": str(count),
                "sort": "timestamp",
                "sort_dir": "desc",
                "page": str(page),
            }

            try:
                data = slack_api_call("search.messages", token, cookie, workspace_url, params)
            except RuntimeError as e:
                print(f"  Warning: search failed for '{keyword}': {e}")
                break

            matches = data.get("messages", {}).get("matches", [])
            if not matches:
                break

            for msg in matches:
                user_id = msg.get("user", "") or msg.get("username", "")
                ts = msg.get("ts", "")
                if not user_id or not ts:
                    continue

                dedup_key = (user_id, ts)
                if dedup_key in all_matches:
                    continue

                ch_info = msg.get("channel", {})
                ch_id = ch_info.get("id", "")
                ch_name = ch_info.get("name", "")
                if not ch_name and ch_id:
                    ch_name = id_to_channel.get(ch_id, ch_id)

                text = msg.get("text", "")
                snippet = text[:200].replace("\n", " ").strip()

                all_matches[dedup_key] = {
                    "user_id": user_id,
                    "ts": ts,
                    "signal_type": group_name,
                    "signal_score": signal_score,
                    "keyword_matched": keyword,
                    "message_snippet": snippet,
                    "channel": ch_name,
                    "channel_id": ch_id,
                }
                seen_user_ids.add(user_id)

            found += len(matches)
            total_available = data.get("messages", {}).get("total", 0)
            if found >= total_available:
                break
            page += 1

        if (i + 1) % 10 == 0 or i == len(keyword_groups) - 1:
            print(f"  Searched {i + 1}/{len(keyword_groups)} keywords, {len(all_matches)} matches so far...")

    print(f"\nFound {len(all_matches)} matching messages from {len(seen_user_ids)} unique users")

    if not all_matches:
        print("No matches found. Try broader keywords or a longer time window (--days).")
        return

    # Fetch profiles for all matched users
    print(f"\nFetching profiles for {len(seen_user_ids)} users...")
    user_profiles = {}
    uncached = []
    for uid in seen_user_ids:
        if uid in profile_cache:
            user_profiles[uid] = profile_cache[uid]
        else:
            uncached.append(uid)

    if uncached:
        print(f"  {len(user_profiles)} cached, {len(uncached)} to fetch...")
        for j, uid in enumerate(uncached):
            try:
                user_data = fetch_profile(uid, token, cookie, workspace_url)
                if user_data:
                    profile_cache[uid] = user_data
                    user_profiles[uid] = user_data
            except Exception as e:
                print(f"  Warning: could not fetch profile for {uid}: {e}")
            if (j + 1) % 20 == 0:
                print(f"    Fetched {j + 1}/{len(uncached)} profiles...")
                save_cache(PROFILE_CACHE_PATH, profile_cache)
        save_cache(PROFILE_CACHE_PATH, profile_cache)
    else:
        print(f"  All {len(user_profiles)} profiles cached.")

    # Build prospect rows with scoring
    prospect_rows = []
    for (user_id, ts), match in all_matches.items():
        profile = user_profiles.get(user_id, {}).get("profile", {})
        full_name = profile.get("real_name", "")
        title = profile.get("title", "")

        msg_date = ""
        try:
            msg_date = datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M")
        except (ValueError, TypeError, OSError):
            pass

        linkedin_query = urllib.parse.quote(full_name) if full_name else ""
        linkedin_url = f"https://www.linkedin.com/search/results/all/?keywords={linkedin_query}" if linkedin_query else ""

        score = score_prospect_match(ts, match["signal_score"], title)

        prospect_rows.append({
            "user_id": user_id,
            "fullName": full_name,
            "title": title,
            "score": score,
            "signal_type": match["signal_type"],
            "keyword_matched": match["keyword_matched"],
            "message_snippet": match["message_snippet"],
            "message_date": msg_date,
            "channel": match["channel"],
            "linkedin_search_url": linkedin_url,
        })

    # Sort by score descending
    prospect_rows.sort(key=lambda r: r["score"], reverse=True)

    # Deduplicate: keep best (highest score) message per user
    best_per_user = {}
    all_rows_per_user = {}
    for row in prospect_rows:
        uid = row["user_id"]
        if uid not in best_per_user:
            best_per_user[uid] = row
            all_rows_per_user[uid] = [row]
        else:
            all_rows_per_user[uid].append(row)

    # Output: all matches (not just best per user) — user can filter in spreadsheet
    # But sort so best-per-user entries come first within each user group

    # Write CSV
    prospect_columns = [
        "user_id", "fullName", "title", "score", "signal_type",
        "keyword_matched", "message_snippet", "message_date", "channel",
        "linkedin_search_url",
    ]
    prospect_dir = os.path.join(OUTPUT_DIR, "prospects")
    os.makedirs(prospect_dir, exist_ok=True)
    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    prospect_path = os.path.join(prospect_dir, f"prospects_{timestamp_str}.csv")

    with open(prospect_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=prospect_columns)
        writer.writeheader()
        writer.writerows(prospect_rows)

    print(f"\nWrote {len(prospect_rows)} matches to {prospect_path}")
    print(f"Unique users: {len(best_per_user)}")

    # Print top 20 (best per user)
    print(f"\n{'='*80}")
    print(f"TOP PROSPECTS (best match per user, ranked by score)")
    print(f"{'='*80}")
    top_users = sorted(best_per_user.values(), key=lambda r: r["score"], reverse=True)
    for i, row in enumerate(top_users[:20]):
        extra_count = len(all_rows_per_user[row["user_id"]]) - 1
        extra_label = f" (+{extra_count} more matches)" if extra_count > 0 else ""
        print(f"\n  #{i+1} [{row['score']:.2f}] {row['fullName'] or row['user_id']}")
        if row["title"]:
            print(f"       Title: {row['title']}")
        print(f"       Signal: {row['signal_type']} ('{row['keyword_matched']}')")
        print(f"       Date: {row['message_date']} in #{row['channel']}")
        print(f"       Message: {row['message_snippet'][:120]}...")
        if extra_label:
            print(f"       {extra_label}")

    print(f"\n{'='*80}")
    print(f"Next steps:")
    print(f"  1. Review the CSV: {prospect_path}")
    print(f"  2. Deep-dive on top leads: python slack_scraper.py history --user-ids \"U01,U02,...\"")
    print(f"  3. Enrich with LinkedIn data for company size and role verification")


# ---------------------------------------------------------------------------
# Enrich command — LinkedIn enrichment via headless browser (gstack browse)
# ---------------------------------------------------------------------------
#
# Dependencies:
#   - gstack browse binary: ~/.claude/skills/gstack/browse/dist/browse
#   - bun runtime: ~/.bun/bin/bun (install: curl -fsSL https://bun.sh/install | bash)
#   - A LinkedIn session: log in via `$BROWSE handoff` on first run
#
# Two-pass enrichment:
#   Pass 1: Navigate to LinkedIn search URL → extract name, title, company, profile URL
#   Pass 2: Navigate to profile page → extract experience details, company size
# ---------------------------------------------------------------------------

BROWSE_BIN = os.path.expanduser("~/.claude/skills/gstack/browse/dist/browse")
BUN_PATH = os.path.expanduser("~/.bun/bin")
try:
    from ddgs import DDGS
except ImportError:
    DDGS = None  # pip install ddgs — only needed for enrich command

ENRICH_COLUMNS = [
    "user_id", "fullName", "title", "email", "tier", "bi_tool",
    "linkedin_url", "linkedin_title", "linkedin_company", "company_size",
    "match_status", "moved_date", "linkedin_search_url",
]

# LinkedIn page chrome that should never appear in extracted fields
_LI_NOISE = [
    "Are these results", "followers", "Ad Options", "Why am I", "Load more",
    "mutual connection", "Show all people", "Feed post", "Manage your ad",
    "Report this ad", "Help Center", "Privacy & Terms", "LinkedIn Corporation",
    "people results", "From my network", "Past 24 hours", "Past week",
]


def sanitize_li_field(value, max_len=80):
    """Clean a LinkedIn-extracted text field: strip page noise, truncate."""
    if not value:
        return ""
    # Cut at first occurrence of LinkedIn page chrome
    for noise in _LI_NOISE:
        idx = value.find(noise)
        if idx > 0:
            value = value[:idx]
    # Cut at profile markers that signal wrong-person data bleeding in
    for marker in [" • 2nd", " • 3rd", " • 1st"]:
        idx = value.find(marker)
        if idx > 0:
            value = value[:idx]
    # Strip trailing follower counts (e.g. "Company Name3K" or "Title423")
    value = re.sub(r'\d+[K+]?\s*$', '', value)
    # Strip trailing "Connect", "Follow", "Message" buttons
    value = re.sub(r'\s*(Connect|Follow|Message)\s*$', '', value, flags=re.I)
    # Strip location bleed (e.g. "CompanyCity, State, Country")
    # Only if there's no space before the city name (concatenated)
    value = re.sub(r'([a-z])([A-Z][a-z]+,\s*[A-Z].*?)$', r'\1', value)
    # Clean whitespace and trailing punctuation
    value = value.strip().rstrip(",.")
    # Hard truncate at word boundary
    if len(value) > max_len:
        value = value[:max_len].rsplit(" ", 1)[0].rstrip(",.")
    return value


def ddg_search(query, max_results=5):
    """Search using DuckDuckGo. Returns list of {title, url, description}."""
    if DDGS is None:
        return []
    try:
        raw = list(DDGS().text(query, max_results=max_results))
        results = []
        for item in raw:
            results.append({
                "title": item.get("title", ""),
                "url": item.get("href", ""),
                "description": item.get("body", ""),
            })
        return results
    except Exception as e:
        print(f"  Warning: DuckDuckGo search failed: {e}")
        return []


def enrich_websearch_pass(name, title):
    """Pass 0: Use Brave Search API to find LinkedIn profile + company info."""
    # Extract company from Slack title for better search
    company = ""
    m = re.search(r'(?:^|\s)(?:at|@)\s+(.+?)(?:\s*\(|$)', title, re.I)
    if m:
        company = m.group(1).strip().rstrip(',.')
    elif "," in title:
        # "head of analytics, AgentSync.io" pattern
        parts = title.split(",")
        if len(parts) >= 2:
            company = parts[-1].strip()

    # Build search query
    query_parts = [f'"{name}"']
    if company:
        query_parts.append(f'"{company}"')
    query_parts.append("site:linkedin.com/in")
    query = " ".join(query_parts)

    results = ddg_search(query)
    if not results:
        # Retry without company
        query = f'"{name}" linkedin.com/in'
        results = ddg_search(query)

    if not results:
        return {"match_status": "not_found"}

    # Find best LinkedIn /in/ URL — validate name appears in result
    name_parts = [p.lower() for p in name.split() if len(p) > 2]
    for r in results:
        url = r["url"]
        if "/in/" in url and "linkedin.com" in url:
            # Name validation: check that the person's name appears in
            # the search result title or URL slug to avoid wrong matches
            result_title_lower = r.get("title", "").lower()
            slug = url.split("/in/")[-1].strip("/").replace("-", " ").lower()
            name_matches = sum(1 for p in name_parts if p in result_title_lower or p in slug)
            if name_matches == 0:
                # No name overlap at all — likely wrong person, skip this result
                continue

            result = {
                "linkedin_url": url,
                "match_status": "matched",
            }
            # Extract info from search title: "Name - Title - Company | LinkedIn"
            title_text = r["title"].replace(" | LinkedIn", "").strip()
            parts = [p.strip() for p in title_text.split(" - ") if p.strip()]
            if len(parts) >= 3:
                result["linkedin_title"] = sanitize_li_field(parts[1])
                result["linkedin_company"] = sanitize_li_field(parts[2])
            elif len(parts) == 2:
                result["linkedin_company"] = sanitize_li_field(parts[1])

            # Check description for "Past:" or company size hints
            desc = r.get("description", "")
            if "employees" in desc.lower():
                size_match = re.search(r'([\d,]+)\s*employees', desc, re.I)
                if size_match:
                    result["company_size"] = size_match.group(1).replace(",", "")

            # If we found a match but no company size yet, try a company size lookup
            if not result.get("company_size") and result.get("linkedin_company"):
                company_name = result["linkedin_company"]
                size_results = ddg_search(f'"{company_name}" employees linkedin.com/company', max_results=3)
                for sr in size_results:
                    body = sr.get("description", "") + " " + sr.get("title", "")
                    # Look for patterns like "220 employees", "51-200 employees", "View all 150 employees"
                    size_match = re.search(r'(?:View all\s*)?([\d,]+(?:\s*-\s*[\d,]+)?)\s*employees', body, re.I)
                    if size_match:
                        result["company_size"] = size_match.group(1).replace(",", "").strip()
                        break

            return result

    return {"match_status": "not_found"}


def browse_cmd(cmd_str, timeout=15):
    """Run a gstack browse command and return stdout."""
    env = os.environ.copy()
    env["PATH"] = BUN_PATH + ":" + env.get("PATH", "")
    try:
        result = subprocess.run(
            [BROWSE_BIN] + cmd_str.split(" ", 1)[-1:] if " " not in cmd_str
            else [BROWSE_BIN] + cmd_str.split(),
            capture_output=True, text=True, timeout=timeout, env=env,
        )
        return result.stdout.strip()
    except subprocess.TimeoutExpired:
        return ""
    except FileNotFoundError:
        return ""


def browse_run(args_list, timeout=15):
    """Run a browse command with proper arg list."""
    env = os.environ.copy()
    env["PATH"] = BUN_PATH + ":" + env.get("PATH", "")
    try:
        result = subprocess.run(
            [BROWSE_BIN] + args_list,
            capture_output=True, text=True, timeout=timeout, env=env,
        )
        return result.stdout.strip()
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return ""


def browse_available():
    """Check if gstack browse binary is available."""
    return os.path.isfile(BROWSE_BIN) and os.access(BROWSE_BIN, os.X_OK)


def browse_goto(url, timeout=20):
    """Navigate to a URL."""
    return browse_run(["goto", url], timeout=timeout)


def browse_js(expr, timeout=10):
    """Run JavaScript in the current page."""
    return browse_run(["js", expr], timeout=timeout)


def browse_text(timeout=10):
    """Get page text."""
    return browse_run(["text"], timeout=timeout)


def browse_ensure_session():
    """Ensure browse is running. If not logged into LinkedIn, hand off to user."""
    status = browse_run(["status"])
    if "healthy" not in status:
        print("  Starting headless browser...")
        browse_goto("https://www.linkedin.com")

    # Check if we're logged in
    browse_goto("https://www.linkedin.com/feed/")
    time.sleep(2)
    url = browse_run(["url"])
    if "/feed" not in url:
        print("\n  LinkedIn login required. Opening browser for you to log in...")
        browse_run(["handoff", "Please log into LinkedIn, then press Enter here."])
        input("  Press Enter after logging in...")
        browse_run(["resume"])
        time.sleep(2)
        url = browse_run(["url"])
        if "/feed" not in url:
            print("  ERROR: Still not logged in. Aborting.")
            sys.exit(1)
    print("  LinkedIn session active.")


def enrich_search_pass(name, search_url, delay=5):
    """Pass 1: Navigate to LinkedIn search URL, extract first result."""
    browse_goto(search_url)
    time.sleep(delay)

    text = browse_text()

    # Check for "No results found"
    if "No results found" in text:
        return {"match_status": "not_found"}

    # Extract profile URL from the page
    profile_url = browse_js(
        "document.querySelector('a[href*=\"/in/\"]')?.href || ''"
    )

    # Extract first result info from page text
    # LinkedIn search results format: "Name • Connection\nTitle\nLocation\nCurrent: Role at Company"
    result = {
        "linkedin_url": profile_url or "",
        "match_status": "matched" if profile_url else "not_found",
    }

    # Try to extract title and company from search result text
    # browse_text() returns everything on one line, so use known delimiters
    if "Current:" in text:
        current_match = re.search(r'Current:\s*(.+?)(?:Are these|followers|mutual connect|Load more|$)', text)
        if current_match:
            current_text = sanitize_li_field(current_match.group(1))
            if " at " in current_text:
                parts = current_text.rsplit(" at ", 1)
                result["linkedin_title"] = sanitize_li_field(parts[0])
                result["linkedin_company"] = sanitize_li_field(parts[1])
            else:
                result["linkedin_title"] = current_text

    # Check for "Past:" which indicates they've moved
    if "Past:" in text and "Current:" not in text:
        result["match_status"] = "moved_company"
        past_match = re.search(r'Past:\s*(.+?)(?:Are these|followers|mutual connect|Load more|$)', text)
        if past_match:
            result["linkedin_title"] = "(moved) " + sanitize_li_field(past_match.group(1))

    return result


def enrich_profile_pass(profile_url, delay=5):
    """Pass 2: Navigate to profile page, extract detailed info + company size.

    Flow:
    1. Go to person's LinkedIn profile
    2. Extract experience section (title, company, tenure)
    3. Find first /company/ link from their experience
    4. Navigate to /company/{slug}/about/ to get employee count
    """
    if not profile_url:
        return {}

    browse_goto(profile_url)
    time.sleep(delay)

    result = {}

    # Extract experience section for title, company, tenure
    exp_data = browse_js("""
    (() => {
        const text = document.body.textContent;
        const expMatch = text.match(/Experience(.{0,2000}?)Education/s);
        return expMatch ? expMatch[1].replace(/\\s+/g, ' ').trim().substring(0, 1000) : '';
    })()
    """)

    if exp_data:
        result["experience_raw"] = exp_data[:500]

        # Extract current role details
        # Pattern: "Title\nCompany · Full-time\nDate - Present · Duration"
        present_match = re.search(
            r'([\w\s,&/]+?)(?:·\s*Full-time)?\s*'
            r'(\w+ \d{4})\s*-\s*Present\s*·\s*([\w\s]+)',
            exp_data
        )
        if present_match:
            result["linkedin_tenure"] = present_match.group(3).strip()[:50]
            result["start_date"] = present_match.group(2).strip()[:20]

    # Step 3: Find first /company/ link from their profile (current employer)
    company_slug = browse_js("""
    (() => {
        const links = [...document.querySelectorAll('a[href*="/company/"]')];
        for (const link of links) {
            const match = link.href.match(/\\/company\\/([\\w-]+)/);
            if (match) return match[1];
        }
        return '';
    })()
    """)

    # Step 4: Navigate to company about page for employee count
    if company_slug:
        time.sleep(delay)
        browse_goto(f"https://www.linkedin.com/company/{company_slug}/about/")
        time.sleep(delay)

        company_size = browse_js("""
        (() => {
            const text = document.body.textContent;
            // LinkedIn about page: "201-500 employees" or "X employees on LinkedIn"
            const range = text.match(/(\\d[\\d,]*\\s*-\\s*\\d[\\d,]*)\\s*employees/i);
            if (range) return range[1].replace(/\\s/g, '');
            const exact = text.match(/(\\d[\\d,]+)\\s*employees/i);
            if (exact) return exact[1].replace(/,/g, '');
            return '';
        })()
        """)
        if company_size:
            result["company_size"] = company_size

    return result


def enrich_company_size_only(profile_url, delay=5):
    """Navigate to a LinkedIn profile, find company link, get employee count from company about page."""
    if not profile_url:
        return {}

    browse_goto(profile_url)
    time.sleep(delay)

    # Find first /company/ link from their profile
    company_slug = browse_js("""
    (() => {
        const links = [...document.querySelectorAll('a[href*="/company/"]')];
        for (const link of links) {
            const match = link.href.match(/\\/company\\/([\\w-]+)/);
            if (match) return match[1];
        }
        return '';
    })()
    """)

    if not company_slug:
        return {}

    time.sleep(delay)
    browse_goto(f"https://www.linkedin.com/company/{company_slug}/about/")
    time.sleep(delay)

    company_size = browse_js("""
    (() => {
        const text = document.body.textContent;
        const range = text.match(/(\\d[\\d,]*\\s*-\\s*\\d[\\d,]*)\\s*employees/i);
        if (range) return range[1].replace(/\\s/g, '');
        const exact = text.match(/(\\d[\\d,]+)\\s*employees/i);
        if (exact) return exact[1].replace(/,/g, '');
        return '';
    })()
    """)

    return {"company_size": company_size} if company_size else {}


def cmd_enrich(input_path, delay=5, limit=0, profile_pass=True, skip_browse=False,
               company_size_only=False, tier_filter=None):
    """Enrich a CSV with LinkedIn data. Pass 0: Brave Search API, Pass 1+2: headless browser."""

    has_ddgs = DDGS is not None
    has_browse = browse_available()

    # Company-size-only mode: just browse profiles → company about pages
    if company_size_only:
        if not has_browse:
            print("ERROR: --company-size-only requires headless browser (gstack browse)")
            sys.exit(1)

        with open(input_path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            input_columns = reader.fieldnames
            rows = list(reader)

        # Filter: has linkedin_url, no company_size, optional tier filter
        targets = [r for r in rows if r.get("linkedin_url") and not r.get("company_size")
                   and r.get("match_status") == "matched"]
        if tier_filter:
            targets = [r for r in targets if r.get("tier") == tier_filter]

        print(f"Company size lookup: {len(targets)} leads to process")
        if tier_filter:
            print(f"  Filtered to tier: {tier_filter}")
        if limit:
            targets = targets[:limit]

        # Check LinkedIn session
        browse_goto("https://www.linkedin.com/feed/")
        time.sleep(2)
        url = browse_js("window.location.href")
        if "login" in url or "signup" in url:
            print("\n  ❌ Not logged into LinkedIn. Please run with browse handoff first.")
            sys.exit(1)
        print("  LinkedIn session active.\n")

        done = 0
        for i, target in enumerate(targets):
            name = target["fullName"]
            url = target["linkedin_url"]
            print(f"  [{i+1}/{len(targets)}] {name}...", end="", flush=True)

            result = enrich_company_size_only(url, delay=delay)
            if result.get("company_size"):
                target["company_size"] = result["company_size"]
                print(f" 📊 {result['company_size']} emp")
                done += 1
            else:
                print(" (no size found)")

            # Save after every 5
            if (i + 1) % 5 == 0 or i == len(targets) - 1:
                with open(input_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=input_columns)
                    writer.writeheader()
                    writer.writerows(rows)

        print(f"\nDone! Got company size for {done}/{len(targets)} leads")
        print(f"Output: {input_path}")
        return

    if not has_ddgs and not has_browse:
        print("ERROR: No enrichment method available.")
        print("  Option A: pip install ddgs (DuckDuckGo search — free, no API key)")
        print("  Option B: Install gstack browse (cd ~/.claude/skills/gstack/browse && ./setup)")
        sys.exit(1)

    if has_ddgs:
        print("  DuckDuckGo search: ✅ available")
    else:
        print("  DuckDuckGo search: ❌ pip install ddgs (skipping websearch pass)")

    if has_browse and not skip_browse:
        print("  Headless browser:  ✅ available")
    else:
        print("  Headless browser:  ❌ " + ("skipped" if skip_browse else "not available"))

    # Load input CSV
    with open(input_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        input_columns = reader.fieldnames
        rows = list(reader)

    print(f"\nLoaded {len(rows)} rows from {input_path}")

    # Load cache
    cache_dir = os.path.join(os.path.dirname(input_path), ".cache")
    os.makedirs(cache_dir, exist_ok=True)
    cache_path = os.path.join(cache_dir, "linkedin_enrich.json")
    cache = load_cache(cache_path) if os.path.exists(cache_path) else {}

    # Filter: only enrich rows not yet matched (or not_searched)
    to_enrich = []
    for i, row in enumerate(rows):
        status = row.get("match_status", "not_searched")
        if status in ("not_searched", ""):
            to_enrich.append((i, row))

    if limit > 0:
        to_enrich = to_enrich[:limit]

    already_done = len(rows) - len([r for r in rows if r.get("match_status", "") in ("not_searched", "")])
    print(f"  Already enriched: {already_done}")
    print(f"  To enrich: {len(to_enrich)}")

    if not to_enrich:
        print("Nothing to enrich.")
        return

    enriched_count = 0
    browse_needed = []  # Leads that websearch couldn't resolve

    # === Pass 0: DuckDuckGo Search (fast, free, no LinkedIn session needed) ===
    if has_ddgs:
        print(f"\n--- Pass 0: WebSearch ({len(to_enrich)} leads) ---\n")
        for idx, (row_idx, row) in enumerate(to_enrich):
            name = row.get("fullName", "").strip()
            slack_title = row.get("title", "")

            if not name or len(name.split()) < 2:
                rows[row_idx]["match_status"] = "skipped"
                print(f"  [{idx+1}/{len(to_enrich)}] SKIP {name or '(empty)'}")
                continue

            cache_key = name.lower().strip()
            if cache_key in cache and cache[cache_key].get("match_status") not in ("not_found", ""):
                cached = cache[cache_key]
                for k, v in cached.items():
                    if v:
                        rows[row_idx][k] = v
                print(f"  [{idx+1}/{len(to_enrich)}] CACHE {name} → {cached.get('linkedin_company', '?')}")
                enriched_count += 1
                continue

            print(f"  [{idx+1}/{len(to_enrich)}] WEB {name}...", end="", flush=True)
            ws_result = enrich_websearch_pass(name, slack_title)
            time.sleep(1.0)  # Gentle rate limit for DuckDuckGo

            for k, v in ws_result.items():
                if v:
                    rows[row_idx][k] = v

            if ws_result.get("match_status") == "not_found":
                print(f" ❌")
                browse_needed.append((row_idx, row))
            else:
                company = ws_result.get("linkedin_company", "")
                url_short = (ws_result.get("linkedin_url", "") or "?")[:50]
                size = ws_result.get("company_size", "")
                size_str = f" ({size} emp)" if size else ""
                print(f" ✅ {company or url_short}{size_str}")
                cache[cache_key] = {k: rows[row_idx].get(k, "") for k in ENRICH_COLUMNS if rows[row_idx].get(k)}
                enriched_count += 1

            if (idx + 1) % 10 == 0:
                save_cache(cache_path, cache)

        save_cache(cache_path, cache)
        print(f"\nWebSearch pass complete: {enriched_count} matched, {len(browse_needed)} need browser")
    else:
        # No Brave API key — all leads need browse
        for row_idx, row in to_enrich:
            name = row.get("fullName", "").strip()
            if not name or len(name.split()) < 2:
                rows[row_idx]["match_status"] = "skipped"
                continue
            cache_key = name.lower().strip()
            if cache_key in cache and cache[cache_key].get("match_status") not in ("not_found", ""):
                cached = cache[cache_key]
                for k, v in cached.items():
                    if v:
                        rows[row_idx][k] = v
                enriched_count += 1
            else:
                browse_needed.append((row_idx, row))

    # === Pass 1+2: Headless browser for remaining leads ===
    if browse_needed and has_browse and not skip_browse:
        print(f"\n--- Pass 1: Browser search ({len(browse_needed)} leads, {delay}s delay) ---\n")
        browse_ensure_session()

        for idx, (row_idx, row) in enumerate(browse_needed):
            name = row.get("fullName", "").strip()
            search_url = row.get("linkedin_search_url", "")
            if not search_url:
                query = urllib.parse.quote(name)
                search_url = f"https://www.linkedin.com/search/results/people/?keywords={query}"

            cache_key = name.lower().strip()

            print(f"  [{idx+1}/{len(browse_needed)}] BROWSE {name}...", end="", flush=True)
            search_result = enrich_search_pass(name, search_url, delay=delay)

            for k, v in search_result.items():
                if v:
                    rows[row_idx][k] = v

            if search_result.get("match_status") == "not_found":
                print(f" ❌")
                cache[cache_key] = search_result
            else:
                company = search_result.get("linkedin_company", "")
                url_short = (search_result.get("linkedin_url", "") or "?")[:60]
                print(f" ✅ {company or url_short}")

                # Pass 2: Profile details
                if profile_pass and search_result.get("linkedin_url"):
                    time.sleep(delay)
                    print(f"           PROFILE...", end="", flush=True)
                    profile_result = enrich_profile_pass(search_result["linkedin_url"], delay=delay)
                    for k, v in profile_result.items():
                        if v and k in ENRICH_COLUMNS:
                            rows[row_idx][k] = v
                    size = profile_result.get("company_size", "")
                    print(f" {'📊 ' + size + ' emp' if size else '(no size)'}")

                cache[cache_key] = {k: rows[row_idx].get(k, "") for k in ENRICH_COLUMNS if rows[row_idx].get(k)}
                enriched_count += 1

            if (idx + 1) % 5 == 0:
                save_cache(cache_path, cache)

        save_cache(cache_path, cache)
    elif browse_needed and not has_browse:
        print(f"\n⚠  {len(browse_needed)} leads need manual enrichment (no browser available)")

    # Final cache save
    save_cache(cache_path, cache)

    # Write output
    output_dir = os.path.dirname(input_path)
    if "enriched" not in output_dir:
        output_dir = os.path.join(output_dir, "enriched")
    os.makedirs(output_dir, exist_ok=True)

    basename = os.path.basename(input_path)
    if not basename.startswith("enriched_"):
        basename = f"enriched_{basename}"
    output_path = os.path.join(output_dir, basename)

    # Merge columns: original + enrichment columns
    all_columns = list(ENRICH_COLUMNS)
    for col in (input_columns or []):
        if col not in all_columns:
            all_columns.append(col)

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=all_columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    print(f"\n{'='*60}")
    print(f"Enrichment complete!")
    print(f"  Enriched: {enriched_count}/{len(to_enrich)}")
    print(f"  Output: {output_path}")
    print(f"  Cache: {cache_path}")

    # Summary
    matched = sum(1 for r in rows if r.get("match_status") == "matched")
    moved = sum(1 for r in rows if r.get("match_status") == "moved_company")
    not_found = sum(1 for r in rows if r.get("match_status") == "not_found")
    skipped = sum(1 for r in rows if r.get("match_status") == "skipped")
    remaining = sum(1 for r in rows if r.get("match_status", "") in ("not_searched", ""))
    print(f"\n  ✅ Matched:       {matched}")
    print(f"  🔄 Moved company: {moved}")
    print(f"  ❌ Not found:     {not_found}")
    print(f"  ⏭  Skipped:      {skipped}")
    print(f"  ⬜ Remaining:     {remaining}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Slack Channel Scraper & Lead Cross-Referencing Tool"
    )
    parser.add_argument(
        "--workspace", default=None,
        help="Workspace API base URL (e.g., https://dbtcommunity.slack.com). Workspace name is auto-detected from API. Defaults to SLACK_WORKSPACE_URL env var."
    )
    subparsers = parser.add_subparsers(dest="command", help="Command to run")

    # extract
    extract_parser = subparsers.add_parser("extract", help="Extract members from channels")
    extract_parser.add_argument(
        "--channels", required=True,
        help='Comma-separated channel names or IDs (e.g., "leading-data-teams,C012X6VNCTV")'
    )
    extract_parser.add_argument(
        "--dry-run", action="store_true",
        help="Only authenticate and resolve channels, don't fetch members"
    )

    # crossref
    crossref_parser = subparsers.add_parser("crossref", help="Cross-reference two channels")
    crossref_parser.add_argument(
        "--channel-a", default=None, help="First channel name (optional — will prompt if omitted)"
    )
    crossref_parser.add_argument(
        "--channel-b", default=None, help="Second channel name (optional — will prompt if omitted)"
    )
    crossref_parser.add_argument(
        "--workspace-name", default=None, dest="crossref_workspace",
        help="Workspace folder name in output/ (e.g., 'glazedanalytics'). Auto-detected if omitted."
    )

    # history
    history_parser = subparsers.add_parser("history", help="Fetch user message history")
    history_parser.add_argument(
        "--user-ids", required=True,
        help='Comma-separated user IDs (e.g., "U01ABC,U02DEF")'
    )
    history_parser.add_argument(
        "--limit", type=int, default=100,
        help="Max messages per user (default: 100)"
    )

    # prospect
    prospect_parser = subparsers.add_parser("prospect", help="Search for lead signals in workspace chat history")
    prospect_parser.add_argument(
        "--keywords", default=None,
        help='Additional keywords to search for, comma-separated (added to built-in presets)'
    )
    prospect_parser.add_argument(
        "--keywords-only", default=None,
        help='Use ONLY these keywords (skip built-in presets), comma-separated'
    )
    prospect_parser.add_argument(
        "--days", type=int, default=90,
        help="Only search messages from last N days (default: 90)"
    )
    prospect_parser.add_argument(
        "--limit", type=int, default=100,
        help="Max messages per keyword to fetch (default: 100)"
    )

    # enrich
    enrich_parser = subparsers.add_parser("enrich", help="Enrich CSV with LinkedIn data via headless browser")
    enrich_parser.add_argument(
        "--input", required=True,
        help="Path to CSV to enrich (e.g., output/getdbt/icp_shortlist.csv)"
    )
    enrich_parser.add_argument(
        "--delay", type=int, default=5,
        help="Seconds between LinkedIn requests (default: 5)"
    )
    enrich_parser.add_argument(
        "--limit", type=int, default=0,
        help="Max leads to enrich in this run (0 = all remaining, default: 0)"
    )
    enrich_parser.add_argument(
        "--search-only", action="store_true",
        help="Only do search pass, skip profile detail pass"
    )
    enrich_parser.add_argument(
        "--skip-browse", action="store_true",
        help="Only use Brave Search API, skip headless browser passes"
    )
    enrich_parser.add_argument(
        "--company-size-only", action="store_true",
        help="Only fetch company size via browse for leads that already have a linkedin_url but no company_size"
    )
    enrich_parser.add_argument(
        "--tier", type=str, default=None,
        help="Filter to specific tier (e.g., 'Decision Maker' or 'Influencer')"
    )

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    # Enrich doesn't need Slack auth — handle early
    if args.command == "enrich":
        cmd_enrich(
            args.input,
            delay=args.delay,
            limit=args.limit,
            profile_pass=not args.search_only,
            skip_browse=args.skip_browse,
            company_size_only=args.company_size_only,
            tier_filter=args.tier,
        )
        return

    # Read credentials
    cookie = os.environ.get("SLACK_COOKIE", "")
    token = os.environ.get("SLACK_TOKEN", "")
    workspace_url = (args.workspace or os.environ.get("SLACK_WORKSPACE_URL", DEFAULT_WORKSPACE_URL)).rstrip("/")

    if token and cookie:
        # Auto-detect workspace name from API
        workspace_domain = get_workspace_domain(token, cookie)
        init_output_dirs(workspace_domain)
        print(f"Workspace: {workspace_domain} (output/{workspace_domain}/)")
    else:
        # Fall back to URL-based name
        hostname = urllib.parse.urlparse(workspace_url).hostname or ""
        init_output_dirs(hostname.split(".")[0] if hostname else "default")

    # Crossref doesn't need auth
    if args.command == "crossref":
        cmd_crossref(args.channel_a, args.channel_b, workspace=args.crossref_workspace)
        return

    # Auth required for extract and history
    if not cookie:
        print("ERROR: SLACK_COOKIE environment variable not set.")
        print("Set it in .env or export it: export SLACK_COOKIE='xoxd-...'")
        sys.exit(1)

    if not token:
        print(f"No SLACK_TOKEN set. Attempting auto-extraction from {workspace_url}...")
        token = get_xoxc_token(cookie, workspace_url)
        if not token:
            print("\nERROR: Could not extract xoxc token.")
            print("Get it manually: open Slack in browser → F12 → Console → paste:")
            print('  JSON.parse(localStorage.localConfig_v2).teams["YOUR_TEAM_ID"].token')
            print("Then set SLACK_TOKEN in .env")
            sys.exit(1)
        print(f"  Auto-extracted token: {token[:15]}...")

    if args.command == "extract":
        cmd_extract(args.channels, token, cookie, workspace_url, args.dry_run)
    elif args.command == "history":
        cmd_history(args.user_ids, args.limit, token, cookie, workspace_url)
    elif args.command == "prospect":
        cmd_prospect(token, cookie, workspace_url,
                     keywords_extra=args.keywords,
                     keywords_only=args.keywords_only,
                     days=args.days, limit=args.limit)


if __name__ == "__main__":
    main()

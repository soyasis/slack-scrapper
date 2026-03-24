#!/usr/bin/env python3
"""
Slack Channel Scraper & Lead Cross-Referencing Tool

Extracts members from Slack channels, cross-references across channels,
and pulls message history for lead generation.

Usage:
    python slack_scraper.py extract --channels "channel-name" [--dry-run]
    python slack_scraper.py crossref [--channel-a "ch1" --channel-b "ch2"]
    python slack_scraper.py history --user-ids "U01ABC,U02DEF" [--limit 100]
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

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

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


if __name__ == "__main__":
    main()
)

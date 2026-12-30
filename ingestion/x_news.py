"""Pull new posts from a short list of X accounts (the fast lane's trigger).

This one costs money: X bills about $0.005 per post returned. Three choices
here keep the bill small and predictable:

  1. One search for all accounts at once ("from:a OR from:b ...") instead of
     one call per account.
  2. A bookmark (since_id) so each run only asks for posts newer than the
     last one we saw. Without it, every run would pay for the same posts again.
  3. A hard cap on posts per run (X_MAX_POSTS_PER_RUN). If something goes
     wrong, the worst case is a capped amount, not a drained balance.
     Also set a spend limit in the X developer console as a second guard.

This script only *collects* posts. Deciding whether a post is injury news,
and which player it's about, is the AI classification step, built later.

Run:  python -m ingestion.x_news
Needs X_BEARER_TOKEN, and account handles in config/x_accounts.txt.
"""

import os
from datetime import timedelta
from pathlib import Path

from ingestion.common import get_json, read_state, save_records, utc_now, write_state

SEARCH_URL = "https://api.x.com/2/tweets/search/recent"
ACCOUNTS_FILE = Path(__file__).resolve().parent.parent / "config" / "x_accounts.txt"
MAX_POSTS_PER_RUN = int(os.getenv("X_MAX_POSTS_PER_RUN", "100"))
FIRST_RUN_LOOKBACK = timedelta(hours=2)  # don't pay for days of backlog on the first run


def load_accounts() -> list[str]:
    lines = ACCOUNTS_FILE.read_text().splitlines()
    return [ln.strip().lstrip("@") for ln in lines if ln.strip() and not ln.startswith("#")]


def main() -> None:
    token = os.getenv("X_BEARER_TOKEN")
    if not token:
        print("X_BEARER_TOKEN not set: skipping X ingestion")
        return
    accounts = load_accounts()
    if not accounts:
        print(f"No accounts listed in {ACCOUNTS_FILE}: skipping X ingestion")
        return

    ts = utc_now()
    query = " OR ".join(f"from:{a}" for a in accounts) + " -is:retweet"
    params = {
        "query": query,
        "max_results": min(100, MAX_POSTS_PER_RUN),
        "tweet.fields": "created_at,author_id",
        "expansions": "author_id",
        "user.fields": "username",
    }

    state = read_state("x_news")
    if state.get("since_id"):
        params["since_id"] = state["since_id"]
    else:
        params["start_time"] = (ts - FIRST_RUN_LOOKBACK).strftime("%Y-%m-%dT%H:%M:%SZ")

    headers = {"Authorization": f"Bearer {token}"}
    posts, usernames = [], {}
    while len(posts) < MAX_POSTS_PER_RUN:
        page = get_json(SEARCH_URL, params=params, headers=headers)
        posts.extend(page.get("data", []))
        for user in page.get("includes", {}).get("users", []):
            usernames[user["id"]] = user["username"]
        next_token = page.get("meta", {}).get("next_token")
        if not next_token:
            break
        params["next_token"] = next_token

    posts = posts[:MAX_POSTS_PER_RUN]
    print(f"X ingestion: {len(posts)} new posts from {len(accounts)} accounts")
    if not posts:
        return

    # Attach the handle to each post so later steps can weigh sources.
    for p in posts:
        p["author_username"] = usernames.get(p.get("author_id"))
    save_records("x", "posts", posts, ts)

    # Post IDs increase over time, so the largest one is the newest.
    newest = max(posts, key=lambda p: int(p["id"]))["id"]
    write_state("x_news", {"since_id": newest, "updated_at": ts.isoformat()})


if __name__ == "__main__":
    main()

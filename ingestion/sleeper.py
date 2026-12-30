"""Pull data from the Sleeper API into the raw layer.

Sleeper's API is free, read-only and needs no key. Sleeper asks developers to
stay under 1,000 calls a minute and to fetch the full player list at most
once a day, because it's large (several MB).

What we pull and why:
  state         current season and week, so every other call knows "when" it is
  players       every NFL player: injury_status, depth_chart_order, team, etc.
  trending_add  the players Sleeper users are adding most (a "Joes" signal)
  trending_drop the players they're dropping most
  league        your league's settings, including scoring rules
  league_users  the managers in your league
  rosters       who is on each fantasy team (player IDs come as a list)
  matchups      this week's head-to-head pairings and points
  transactions  adds, drops and trades in your league this week

Run:  python -m ingestion.sleeper
Needs SLEEPER_LEAGUE_ID for the league datasets; without it they're skipped.
"""

import os

from ingestion.common import get_json, save_records, utc_now

BASE = "https://api.sleeper.app/v1"


def fetch_state() -> dict:
    return get_json(f"{BASE}/state/nfl")


def ingest_players(ts) -> None:
    # The API returns one big dict: {"4046": {...player...}, "4881": {...}, ...}
    # BigQuery wants one row per player, so we turn the dict into a list.
    # The player's ID is already inside each record as "player_id".
    players = get_json(f"{BASE}/players/nfl", timeout=120)
    save_records("sleeper", "players", list(players.values()), ts)


def ingest_trending(ts, lookback_hours: int = 24, limit: int = 100) -> None:
    for kind in ("add", "drop"):
        rows = get_json(f"{BASE}/players/nfl/trending/{kind}",
                        params={"lookback_hours": lookback_hours, "limit": limit})
        # Each row is just {"player_id": "...", "count": N}. We note the
        # lookback window so later we know what the count covered.
        save_records("sleeper", f"trending_{kind}", rows, ts,
                     extra={"lookback_hours": lookback_hours})


def ingest_league(ts, league_id: str, week: int) -> None:
    league = get_json(f"{BASE}/league/{league_id}")
    save_records("sleeper", "league", [league], ts)

    users = get_json(f"{BASE}/league/{league_id}/users")
    save_records("sleeper", "league_users", users, ts)

    rosters = get_json(f"{BASE}/league/{league_id}/rosters")
    save_records("sleeper", "rosters", rosters, ts)

    # Matchups and transactions are per week, so we record which week.
    # Transactions use "round", which equals the week during the season.
    meta = {"league_id": league_id, "week": week}
    matchups = get_json(f"{BASE}/league/{league_id}/matchups/{week}")
    save_records("sleeper", "matchups", matchups, ts, extra=meta)

    txns = get_json(f"{BASE}/league/{league_id}/transactions/{week}")
    save_records("sleeper", "transactions", txns, ts, extra=meta)


def main(include_players: bool = True) -> None:
    ts = utc_now()
    print("Sleeper ingestion")

    state = fetch_state()
    save_records("sleeper", "state", [state], ts)
    week = state.get("week") or state.get("display_week") or 1
    print(f"  season {state.get('season')}, week {week}")

    if include_players:
        ingest_players(ts)
    ingest_trending(ts)

    league_id = os.getenv("SLEEPER_LEAGUE_ID")
    if league_id:
        ingest_league(ts, league_id, week)
    else:
        print("  SLEEPER_LEAGUE_ID not set: skipping league, rosters, matchups, transactions")


if __name__ == "__main__":
    main()

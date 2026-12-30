"""One-off: fetch this season's Sleeper history so past weeks can be rebuilt.

Sleeper's API only returns rosters as they are *now*. To backtest ("what would
the agent have suggested in week 8?") we need rosters as they were each week.
Sleeper does keep the full history of transactions and matchups, plus the
draft. Starting from the draft and applying every add, drop and trade in
order rebuilds any week's rosters; that happens later, in dbt.

What this fetches, for weeks 1 through the current week:
  draft_picks   every pick from your league's draft (the starting rosters)
  transactions  every add, drop, trade and waiver claim, per week
  matchups      each week's pairings, starters and points

Files land in the same bucket folders as the daily run, so load_raw.py loads
them into the same tables. Running it twice is harmless: dbt keeps the most
recent copy of each transaction and matchup.

nflverse needs no backfill: its daily download already holds the whole season.

Run once:  python -m ingestion.backfill
Then:      python -m ingestion.load_raw
Needs SLEEPER_LEAGUE_ID, plus GCS_BUCKET to write to Cloud Storage.
"""

import os

from ingestion.common import get_json, save_records, utc_now

BASE = "https://api.sleeper.app/v1"


def main(first_week: int = 1, last_week: int | None = None) -> None:
    league_id = os.getenv("SLEEPER_LEAGUE_ID")
    if not league_id:
        raise SystemExit("Set SLEEPER_LEAGUE_ID first.")
    ts = utc_now()

    state = get_json(f"{BASE}/state/nfl")
    last_week = last_week or state.get("week") or state.get("display_week")
    print(f"Backfilling league {league_id}, weeks {first_week}-{last_week}")

    # The draft: a league can have more than one draft record (e.g. a
    # cancelled one), so fetch picks for every draft the league lists.
    for i, draft in enumerate(get_json(f"{BASE}/league/{league_id}/drafts")):
        picks = get_json(f"{BASE}/draft/{draft['draft_id']}/picks")
        save_records("sleeper", "draft_picks", picks, ts,
                     extra={"league_id": league_id}, suffix=f"_d{i}")

    # Week by week. Sleeper calls the week "round" for transactions; during
    # the regular season and playoffs they're the same number. The suffix
    # (_w01, _w02...) keeps each week's file separate, since the whole run
    # happens within a few seconds.
    for week in range(first_week, last_week + 1):
        meta = {"league_id": league_id, "week": week}
        txns = get_json(f"{BASE}/league/{league_id}/transactions/{week}")
        matchups = get_json(f"{BASE}/league/{league_id}/matchups/{week}")
        save_records("sleeper", "transactions", txns, ts, extra=meta, suffix=f"_w{week:02d}")
        save_records("sleeper", "matchups", matchups, ts, extra=meta, suffix=f"_w{week:02d}")


if __name__ == "__main__":
    main()

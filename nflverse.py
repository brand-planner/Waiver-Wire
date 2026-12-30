"""Pull NFL usage data from nflverse into the raw layer.

nflverse is a free, open project that publishes NFL data as files on GitHub.
The nflreadpy library downloads them and hands back tables (polars DataFrames),
so there's no API key and no HTTP code to write.

What we pull and why:
  snap_counts   offense snaps and snap % per player per game  (who's on the field)
  player_stats  targets, carries, target share per player per week (who gets the ball)
  injuries      official weekly injury report and practice status
  depth_charts  team depth charts, with a date for each version
  rosters       NFL rosters, including the ID crosswalk: gsis_id <-> sleeper_id <-> pfr_id

These only change after games or when reports post, so once a day is plenty.
Each dataset is the full current season, re-downloaded daily. That's how
nflverse publishes it, and it's small enough that this is the simple choice.

Run:  python -m ingestion.nflverse
"""

import nflreadpy as nfl

from ingestion.common import save_parquet, utc_now

DATASETS = {
    "snap_counts": nfl.load_snap_counts,
    "player_stats": nfl.load_player_stats,
    "injuries": nfl.load_injuries,
    "depth_charts": nfl.load_depth_charts,
    "rosters": nfl.load_rosters,
}


def main(season: int | None = None) -> None:
    ts = utc_now()
    season = season or nfl.get_current_season()
    print(f"nflverse ingestion, season {season}")

    failures = []
    for name, loader in DATASETS.items():
        # One failing dataset shouldn't stop the others from loading.
        # We collect failures and report them all at the end instead.
        try:
            df = loader(seasons=[season])
            save_parquet("nflverse", name, df, ts)
        except Exception as err:
            print(f"  FAILED {name}: {err}")
            failures.append(name)

    if failures:
        # Exiting with an error makes the GitHub Actions run show red,
        # so you find out something broke instead of silently missing data.
        raise SystemExit(f"nflverse datasets failed: {', '.join(failures)}")


if __name__ == "__main__":
    main()

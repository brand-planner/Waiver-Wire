"""The daily lane's ingestion step: everything except X.

GitHub Actions runs this once a day, then runs load_raw.py, then dbt.

Each source runs on its own. If one fails, the others still run, and the
script exits with an error at the end so the GitHub Actions run shows red.
Without this, a Sleeper failure (say, a bad league ID) would stop the
script before nflverse ever ran, losing a day of data that would have
loaded fine.

Run:  python -m ingestion.run_daily
"""

import traceback

from ingestion import nflverse, sleeper

SOURCES = {
    "sleeper": sleeper.main,
    "nflverse": nflverse.main,
}


def main() -> None:
    failures = []
    for name, run in SOURCES.items():
        try:
            run()
        except (Exception, SystemExit) as err:  # nflverse reports its failures with SystemExit
            print(f"FAILED {name}: {err}")
            traceback.print_exc()
            failures.append(name)

    if failures:
        raise SystemExit(f"Ingestion failed for: {', '.join(failures)}")
    print("All sources ingested.")


if __name__ == "__main__":
    main()

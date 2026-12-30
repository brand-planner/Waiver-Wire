"""The daily lane's ingestion step: everything except X.

GitHub Actions will run this once a day, before dbt.
Run:  python -m ingestion.run_daily
"""

from ingestion import nflverse, sleeper

if __name__ == "__main__":
    sleeper.main()
    nflverse.main()

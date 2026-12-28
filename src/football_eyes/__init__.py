import argparse
import duckdb
from football_eyes import bronze, gold, silver, validator


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="football-eyes",
        description="Pipeline Medallion (Bronze -> Silver -> Gold -> Validator) para Football Eyes.",
    )
    parser.add_argument(
        "--with-bronze",
        action="store_true",
        help="Ejecuta primero la ingesta desde Sofascore antes de reconstruir Silver y Gold.",
    )
    args = parser.parse_args()

    if args.with_bronze:
        bronze.main()

    con = duckdb.connect()
    try:
        silver.run(con)
        gold.run(con)
        validator.run(con)
    finally:
        con.close()


if __name__ == "__main__":
    main()

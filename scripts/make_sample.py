"""Create the small committed sample used by CI and the offline demo.

Takes a reproducible random sample of a real monthly TLC file and adds every
row whose pickup falls outside the file's month, so the edge cases the
pipeline handles (late records, negative amounts, ...) are present in CI.

    python scripts/make_sample.py data/landing/yellow_tripdata_2024-01.parquet \
        data/sample/yellow_tripdata_2024-01_sample.parquet --rows 5000
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb


def make_sample(src: Path, dest: Path, rows: int = 5000, seed: int = 42) -> int:
    match = re.search(r"(\d{4})-(\d{2})", src.name)
    if not match:
        raise ValueError(f"cannot infer month from {src.name}")
    year, month = int(match.group(1)), int(match.group(2))
    start = f"{year:04d}-{month:02d}-01"
    dest.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (
                    SELECT * FROM read_parquet('{src}') USING SAMPLE reservoir({rows} ROWS) REPEATABLE ({seed})
                )
                UNION
                SELECT * FROM read_parquet('{src}')
                WHERE tpep_pickup_datetime < DATE '{start}'
                   OR tpep_pickup_datetime >= DATE '{start}' + INTERVAL 1 MONTH
            ) TO '{dest}' (FORMAT parquet, COMPRESSION zstd)
            """
        )
        (count,) = con.execute(f"SELECT count(*) FROM read_parquet('{dest}')").fetchone()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("src", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    count = make_sample(args.src, args.dest, args.rows, args.seed)
    print(f"wrote {count} rows to {args.dest} ({args.dest.stat().st_size / 1024:.0f} KiB)")


if __name__ == "__main__":
    main()

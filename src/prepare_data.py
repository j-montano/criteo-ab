"""
Convert the raw Criteo CSV to at Typed Parquet for more efficient access and aggregations
Create a a deterministic 1% sample of the dataset for quicker tests..
"""

from pathlib import Path
import numpy as np
import pandas as pd
import duckdb

RAW = Path("data/raw/criteo-uplift-v2.1.csv.gz")
OUT = Path("data/processed")
FULL = OUT / "criteo.parquet"
SAMPLE = OUT / "criteo_1pct.parquet"

OUT.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

features = ",\n    ".join(f"f{i}::DOUBLE AS f{i}" for i in range(12))

# 1. CSV -> Typed Parquet 
con.execute(f"""
COPY (
  SELECT
    {features},
    treatment::INTEGER  AS treatment,
    conversion::INTEGER AS conversion,
    visit::INTEGER      AS visit,
    exposure::INTEGER   AS exposure
  FROM '{RAW}'
) TO '{FULL}' 
""")

# 2. Deterministic 1% sample using a pseudo-radom generstor with seed = 42
n = con.execute(f"SELECT COUNT(*) FROM '{FULL}'").fetchall()[0][0]
keep = np.random.default_rng(42).random(n) < 0.01
keep_rows = pd.DataFrame({"pos": np.flatnonzero(keep)})  # positions where keep is True
con.register("keep_rows", keep_rows)

con.execute(f"""
COPY (
  SELECT * EXCLUDE (file_row_number)
  FROM read_parquet('{FULL}', file_row_number = true)
  WHERE file_row_number IN (SELECT pos FROM keep_rows)
) TO '{SAMPLE}'
""")

for p in (FULL, SAMPLE):
    n = con.execute(f"SELECT COUNT(*) FROM '{p}'").fetchall()[0][0]
    print(f"{p}: {n:,} rows, {p.stat().st_size / 1e6:.0f} MB")


  


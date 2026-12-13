"""Spark cannot read .xlsx, so save AUS.xlsx as csv before it goes to the landing folder.

    python tools/xlsx_to_csv.py data/sample/AUS.xlsx data/sample/AUS.csv
"""
import sys

import pandas as pd

src, dst = sys.argv[1], sys.argv[2]
df = pd.read_excel(src, dtype=str).fillna("")
df = df.apply(lambda col: col.str.replace(r"\s00:00:00$", "", regex=True))   # excel dates -> yyyy-mm-dd
df.to_csv(dst, index=False)
print(f"wrote {len(df)} rows to {dst}")

import pathlib, sys
sys.path.append("../src")
from skypoints.config import LANDING, CHECKPOINTS

def run_sql_file(name):
    """Run every statement of a file from ../sql (statements are split on ';')."""
    text = pathlib.Path(f"../sql/{name}").read_text()
    for stmt in [s.strip() for s in text.split(";") if s.strip()]:
        spark.sql(stmt)
    print("ran", name)

for f in ["01_schemas.sql", "02_raw_tables.sql", "03_staging_tables.sql", "04_core_tables.sql"]:
    run_sql_file(f)

# one landing folder per feed
for folder in ["members", "aus", "usa", "ind", "redemptions"]:
    dbutils.fs.mkdirs(f"{LANDING}/{folder}")
dbutils.fs.mkdirs(CHECKPOINTS)
display(dbutils.fs.ls(LANDING))

import shutil, sys
sys.path.append("../src")
from skypoints.config import LANDING
from skypoints import ingest

SAMPLE = "../data/samples"

# AUS.xlsx has to be saved as csv first (python tools/xlsx_to_csv.py), spark cannot read xlsx
copies = {
    "members_20240115.txt": "members",
    "USA.csv": "usa",
    "IND.csv": "ind",
    "AUS.csv": "aus",
    "redemptions_20240115.json": "redemptions",
}
for name, folder in copies.items():
    shutil.copy(f"{SAMPLE}/{name}", f"{LANDING}/{folder}/{name}")
display(dbutils.fs.ls(f"{LANDING}/members"))

# the part that runs on a schedule: pick up whatever is new
ingest.ingest_master(spark)
for code in ["AUS", "USA", "IND"]:
    ingest.ingest_country(spark, code)
ingest.ingest_redemptions(spark)

display(spark.table("skypoints.skypoints_bronze.member_feed_raw"))

# MAGIC # 03 Split into country tables (gold)
# MAGIC Clean rows only. **Latest record wins**: a member who moved is removed from the old country table.
# MAGIC
# MAGIC To see a move: run `01` once, run `02` and this notebook, then drop `members_20240116.txt` into
# MAGIC the landing folder and run `01` (last cell), `02` and this notebook again.

import sys
sys.path.append("../src")
from skypoints import delta_io
delta_io.silver_to_country(spark)

display(spark.sql("""
    SELECT 'AUS' AS country, COUNT(*) AS members FROM skypoints.skypoints_gold.table_australia UNION ALL
    SELECT 'USA', COUNT(*) FROM skypoints.skypoints_gold.table_usa UNION ALL
    SELECT 'IND', COUNT(*) FROM skypoints.skypoints_gold.table_india UNION ALL
    SELECT 'PHL', COUNT(*) FROM skypoints.skypoints_gold.table_philippines UNION ALL
    SELECT 'CAN', COUNT(*) FROM skypoints.skypoints_gold.table_canada
"""))

# the member who moved (after the second file): should be in CAN only
display(spark.sql("SELECT * FROM skypoints.skypoints_gold.v_member_all WHERE member_id = '223458'"))

# MAGIC JSON -> one row per transaction (`explode`) -> validated -> merged by `txn_id`.
# MAGIC Run after notebook 03, because the orphan check looks the member up in the registry.

import sys
sys.path.append("../src")
from skypoints import delta_io

delta_io.redemptions_to_silver(spark)
delta_io.redemptions_to_gold(spark)

display(spark.table("skypoints.skypoints_gold.v_redemption_with_member"))

# what was rejected / warned
display(spark.sql("""
    SELECT txn_id, member_id, miles_redeemed, status, dq_errors, dq_warnings
    FROM workspace.skypoints_staging.stg_redemption
    WHERE dq_errors <> '' OR dq_warnings <> ''
"""))

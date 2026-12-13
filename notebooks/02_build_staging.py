import sys
sys.path.append("../src")
from skypoints import delta_io

# as_of defaults to today. Pass as_of="2024-01-31" to reproduce a past run.
delta_io.bronze_to_silver(spark)

display(spark.sql("""
    SELECT member_key, member_name, country_code, dob, enrollment_date, last_flight_date,
           age, days_since_flight, stale_member, dq_errors, dq_warnings
    FROM workspace.skypoints_staging.stg_member
    ORDER BY source_file, row_id
"""))

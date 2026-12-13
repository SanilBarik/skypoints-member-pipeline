# MAGIC # 05 Data quality report
# MAGIC Runs the queries in `sql/05_data_quality_checks.sql`.

# COMMAND ----------
import pathlib

text = pathlib.Path("../sql/05_data_quality_checks.sql").read_text()
for stmt in [s.strip() for s in text.split(";") if s.strip()]:
    display(spark.sql(stmt))

# SkyPoints member pipeline (Databricks)

Take-home for the Incubyte Data Engineer role. SkyPoints is a global airline loyalty
program. Every day the source system sends two feeds: a flat file of member profiles and a
JSON file of mileage redemptions. The members have to be split into one table per country
and the redemptions have to be flattened so they can be joined back to the members.

Everything runs on Databricks: Delta Lake tables, PySpark for the transformations,
Auto Loader for the file ingestion and Delta `MERGE` for the upserts.

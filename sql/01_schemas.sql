CREATE SCHEMA IF NOT EXISTS skypoints.skypoints_bronze;
CREATE SCHEMA IF NOT EXISTS skypoints.skypoints_silver;
CREATE SCHEMA IF NOT EXISTS skypoints.skypoints_gold;

-- landing: the daily files are dropped here, one folder per feed
CREATE VOLUME IF NOT EXISTS skypoints.skypoints_bronze.landing;
-- Auto Loader and streaming checkpoints
CREATE VOLUME IF NOT EXISTS skypoints.skypoints_bronze.checkpoints;

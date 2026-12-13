CREATE TABLE IF NOT EXISTS skypoints.skypoints_bronze.member_feed_raw (
    value        STRING    COMMENT 'one line of the |H| / |D| file',
    source_file  STRING,
    row_id       BIGINT    COMMENT 'order of the line inside its file',
    ingested_at  TIMESTAMP
) USING DELTA;

-- the three country files, each with its own layout (column names = file header in snake_case)
CREATE TABLE IF NOT EXISTS skypoints.skypoints_bronze.member_aus_raw (
    unique_id STRING, member_name STRING, tier_type STRING,
    date_of_birth STRING, date_of_enrollment STRING, date_of_flight STRING,
    source_file STRING, row_id BIGINT, ingested_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS skypoints.skypoints_bronze.member_usa_raw (
    id STRING, name STRING, tiercode STRING,
    enrollmentdate STRING, flightdate STRING,
    source_file STRING, row_id BIGINT, ingested_at TIMESTAMP
) USING DELTA;

CREATE TABLE IF NOT EXISTS skypoints.skypoints_bronze.member_ind_raw (
    id STRING, name STRING, dob STRING, tiercode STRING,
    enrollmentdate STRING, individual_or_corporate STRING, flight_date STRING,
    source_file STRING, row_id BIGINT, ingested_at TIMESTAMP
) USING DELTA;

-- redemption feed: one row per JSON record = one member with an array of redemptions
CREATE TABLE IF NOT EXISTS skypoints.skypoints_bronze.redemption_feed_raw (
    member_id    STRING,
    feed_date    STRING,
    redemptions  ARRAY<STRUCT<txn_id: STRING, txn_date: STRING, partner: STRING,
                              miles_redeemed: STRING, status: STRING>>,
    source_file  STRING,
    row_id       BIGINT,
    ingested_at  TIMESTAMP
) USING DELTA;

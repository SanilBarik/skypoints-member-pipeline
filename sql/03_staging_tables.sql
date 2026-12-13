CREATE TABLE IF NOT EXISTS skypoints.skypoints_silver.stg_member (
    member_key         STRING   COMMENT 'master feed: member_id, country files: AUS:1, USA:1 ...',
    member_id          STRING,
    member_name        STRING,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country_code       STRING   COMMENT 'after alias mapping (AU -> AUS)',
    dob                DATE,
    enrollment_date    DATE,
    last_flight_date   DATE,
    is_active          STRING,
    member_type        STRING   COMMENT 'I / C, only the IND file has it',

    age                INT      COMMENT 'completed years as of the run date',
    days_since_flight  INT,
    stale_member       BOOLEAN  COMMENT 'days_since_flight > 90, NULL when there is no flight date',

    source_system      STRING   COMMENT 'MASTER / AUS / USA / IND',
    source_file        STRING,
    row_id             BIGINT,
    file_date          DATE,
    ingested_at        TIMESTAMP,

    dq_errors          STRING   COMMENT 'comma separated rule names, empty = clean',
    dq_warnings        STRING
) USING DELTA
CLUSTER BY (member_key);

CREATE TABLE IF NOT EXISTS skypoints.skypoints_silver.stg_redemption (
    txn_id          STRING,
    member_id       STRING,
    feed_date       DATE,
    txn_date        DATE,
    partner         STRING,
    miles_redeemed  BIGINT,
    status          STRING,
    source_file     STRING,
    row_id          BIGINT,
    ingested_at     TIMESTAMP,
    dq_errors       STRING,
    dq_warnings     STRING
) USING DELTA;

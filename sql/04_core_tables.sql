CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.table_india (
    member_key         STRING NOT NULL,
    member_id          STRING,
    member_name        STRING,
    tier_code          STRING,
    agent_name         STRING,
    state              STRING,
    country_code       STRING,
    dob                DATE,
    enrollment_date    DATE,
    last_flight_date   DATE,
    is_active          STRING,
    member_type        STRING,
    age                INT,
    days_since_flight  INT,
    stale_member       BOOLEAN,
    source_system      STRING,
    source_file        STRING,
    row_id             BIGINT,
    file_date          DATE,
    ingested_at        TIMESTAMP
) USING DELTA
CLUSTER BY (member_key);

CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.table_usa         LIKE skypoints.skypoints_gold.table_india;
CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.table_australia   LIKE skypoints.skypoints_gold.table_india;
CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.table_philippines LIKE skypoints.skypoints_gold.table_india;
CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.table_canada      LIKE skypoints.skypoints_gold.table_india;

-- ---------- registry ----------
-- One row per member: which country table holds the current record and how new that record is.
-- It makes "latest record wins" cheap: compare against this narrow table instead of
-- searching every country table.
CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.member_registry (
    member_key    STRING NOT NULL,
    country_code  STRING NOT NULL,
    file_date     DATE,
    source_file   STRING,
    row_id        BIGINT
) USING DELTA
CLUSTER BY (member_key);

-- ---------- redemptions ----------
CREATE TABLE IF NOT EXISTS skypoints.skypoints_gold.redemption (
    txn_id          STRING NOT NULL,
    member_id       STRING,
    feed_date       DATE,
    txn_date        DATE,
    partner         STRING,
    miles_redeemed  BIGINT,
    status          STRING,
    source_file     STRING,
    ingested_at     TIMESTAMP
) USING DELTA
CLUSTER BY (txn_id);

-- ---------- views ----------
CREATE OR REPLACE VIEW skypoints.skypoints_gold.v_member_all AS
    SELECT * FROM skypoints.skypoints_gold.table_australia   UNION ALL
    SELECT * FROM skypoints.skypoints_gold.table_usa         UNION ALL
    SELECT * FROM skypoints.skypoints_gold.table_india       UNION ALL
    SELECT * FROM skypoints.skypoints_gold.table_philippines UNION ALL
    SELECT * FROM skypoints.skypoints_gold.table_canada;

-- redemptions joined back to the profile (member_id = member_key).
-- LEFT JOIN so a redemption for an unknown member is still visible, with NULL profile columns.
CREATE OR REPLACE VIEW skypoints.skypoints_gold.v_redemption_with_member AS
    SELECT r.txn_id, r.txn_date, r.partner, r.miles_redeemed, r.status, r.member_id,
           m.member_name, m.tier_code, m.country_code, m.stale_member
    FROM skypoints.skypoints_gold.redemption r
    LEFT JOIN skypoints.skypoints_gold.v_member_all m
           ON m.member_key = r.member_id;

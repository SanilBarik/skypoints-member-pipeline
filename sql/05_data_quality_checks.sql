-- 05_data_quality_checks.sql
-- Run after the pipeline. The row level rules already live in stg_member.dq_errors / dq_warnings
-- (see src/skypoints/validate.py), these queries summarise them and add table level checks.

-- 1. which rules fired and how often (errors)
SELECT rule, 'ERROR' AS severity, COUNT(*) AS failed_rows
FROM workspace.skypoints_staging.stg_member
LATERAL VIEW explode(split(dq_errors, ',')) e AS rule
WHERE dq_errors <> ''
GROUP BY rule
ORDER BY failed_rows DESC;

-- 2. same for warnings
SELECT rule, 'WARNING' AS severity, COUNT(*) AS failed_rows
FROM workspace.skypoints_staging.stg_member
LATERAL VIEW explode(split(dq_warnings, ',')) e AS rule
WHERE dq_warnings <> ''
GROUP BY rule
ORDER BY failed_rows DESC;

-- 3. the rejected rows themselves
SELECT source_file, row_id, member_key, member_name, dq_errors
FROM workspace.skypoints_staging.stg_member
WHERE dq_errors <> ''
ORDER BY source_file, row_id;

-- 3b. same member_id used for different names across all loaded files
--     (the stream checks only see one batch at a time, so this one is done on the table)
SELECT member_id, COUNT(DISTINCT member_name) AS names, collect_set(source_file) AS files
FROM workspace.skypoints_staging.stg_member
WHERE member_id IS NOT NULL
GROUP BY member_id
HAVING COUNT(DISTINCT member_name) > 1;

-- 4. key uniqueness in the target: a member must be in exactly one country table (expect 0 rows)
SELECT member_key, COUNT(*) AS copies
FROM workspace.skypoints_core.v_member_all
GROUP BY member_key
HAVING COUNT(*) > 1;

-- 5. registry and country tables must agree (expect 0 rows)
SELECT r.member_key, r.country_code AS registry_country, m.country_code AS table_country
FROM workspace.skypoints_core.member_registry r
FULL OUTER JOIN workspace.skypoints_core.v_member_all m ON m.member_key = r.member_key
WHERE r.member_key IS NULL OR m.member_key IS NULL OR r.country_code <> m.country_code;

-- 6. redemptions without a member profile
SELECT r.*
FROM workspace.skypoints_core.redemption r
LEFT ANTI JOIN workspace.skypoints_core.member_registry g ON g.member_key = r.member_id;

-- 7. example: stale members and redeemed miles per country
SELECT country_code,
       COUNT(*)                                  AS members,
       SUM(CASE WHEN stale_member THEN 1 ELSE 0 END) AS stale_members
FROM workspace.skypoints_core.v_member_all
GROUP BY country_code
ORDER BY members DESC;

SELECT country_code, tier_code, SUM(miles_redeemed) AS miles
FROM workspace.skypoints_core.v_redemption_with_member
WHERE status = 'COMPLETED'
GROUP BY country_code, tier_code
ORDER BY miles DESC;

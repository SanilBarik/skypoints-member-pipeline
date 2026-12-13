def _errors(silver, **where):
    cond = " and ".join(f"{k} = '{v}'" for k, v in where.items())
    return [r["dq_errors"] for r in silver.filter(cond).collect()]


def _warnings(silver, **where):
    cond = " and ".join(f"{k} = '{v}'" for k, v in where.items())
    return [r["dq_warnings"] for r in silver.filter(cond).collect()]


def test_bad_enrollment_date_in_aus_file_is_an_error(silver):
    (err,) = _errors(silver, member_name="Jonnathan")
    assert err == "INVALID_ENROLLMENT_DATE"


def test_clean_rows_have_empty_error_string(silver):
    assert _errors(silver, member_name="Cristina") == [""]


def test_missing_dob_is_a_warning_not_an_error(silver):
    assert "MISSING_DOB" in _warnings(silver, member_key="USA:1")[0]
    assert _errors(silver, member_key="USA:1") == [""]


def test_master_feed_rules(silver):
    assert _errors(silver, member_id="223460") == ["MANDATORY_MEMBER_NAME"]
    assert _errors(silver, member_id="223461") == ["INVALID_ENROLLMENT_DATE"]
    assert _errors(silver, member_id="223462") == ["INVALID_TIER"]
    assert "INVALID_ACTIVE_FLAG" in _warnings(silver, member_id="223462")[0]
    assert _errors(silver, member_id="223463") == ["UNKNOWN_COUNTRY"]


def test_short_line_is_reported_as_malformed(silver):
    assert silver.filter("dq_errors = 'MALFORMED_LINE'").count() == 1


def test_ids_reused_across_country_files_are_warned(silver):
    flagged = silver.filter("dq_warnings like '%MEMBER_ID_REUSED%'")
    assert flagged.count() == 9          # ids 1, 2, 3 in AUS + USA + IND


def test_duplicate_key_in_same_file_flags_the_earlier_row(spark, as_of):
    from skypoints.pipeline import build_staging
    schema = ("member_id string, member_name string, tier_code string, agent_name string, state string, "
              "country string, dob string, enrollment_date string, last_flight_date string, "
              "is_active string, member_type string, source_system string, source_file string, "
              "row_id long, ingested_at timestamp, malformed boolean")
    row = lambda i: ("1", "A", "GLD", None, None, "USA", None, "20200101", None, "A", None, "MASTER",
                     "m_20240115.txt", i, None, False)
    df = spark.createDataFrame([row(1), row(2)], schema)
    out = build_staging([df.withColumn("ingested_at", df["ingested_at"])], as_of)
    flagged = [r["row_id"] for r in out.filter("dq_warnings like '%DUPLICATE_KEY_IN_BATCH%'").collect()]
    assert flagged == [1]


def test_future_dates_and_impossible_ages_are_errors(spark, as_of):
    from skypoints.pipeline import build_staging
    schema = ("member_id string, member_name string, tier_code string, agent_name string, state string, "
              "country string, dob string, enrollment_date string, last_flight_date string, "
              "is_active string, member_type string, source_system string, source_file string, "
              "row_id long, ingested_at timestamp, malformed boolean")
    rows = [("1", "A", "GLD", None, None, "USA", "01012030", "20200101", None, "A", None, "MASTER", "m.txt", 1, None, False),
            ("2", "B", "GLD", None, None, "USA", "01011990", "20300101", None, "A", None, "MASTER", "m.txt", 2, None, False)]
    out = build_staging([spark.createDataFrame(rows, schema)], as_of)
    got = {r["member_id"]: r["dq_errors"] for r in out.collect()}
    assert got == {"1": "AGE_OUT_OF_RANGE", "2": "FUTURE_DATE"}

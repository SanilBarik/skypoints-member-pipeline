# SkyPoints member pipeline (Databricks)

Take-home for the Incubyte Data Engineer role. SkyPoints is a global airline loyalty
program. Every day the source system sends two feeds: a flat file of member profiles and a
JSON file of mileage redemptions. The members have to be split into one table per country
and the redemptions have to be flattened so they can be joined back to the members.

Everything runs on Databricks: Delta Lake tables, PySpark for the transformations,
Auto Loader for the file ingestion and Delta `MERGE` for the upserts.

## Flow

```
 members_YYYYMMDD.txt  ─┐
 AUS.csv / USA.csv /    ├─ Auto Loader ─► RAW (bronze) ─► STAGING (silver) ─► CORE (gold)
 IND.csv               ─┘                  strings only    typed, Age,          TABLE_<COUNTRY> x5
                                                            Stale_Member,        MEMBER_REGISTRY
                                                            dq_errors/warnings
 redemptions.json ─ Auto Loader ─► RAW ─► STG_REDEMPTION (explode + dq) ─► CORE.REDEMPTION
                                                                                 │
                              CORE.V_MEMBER_ALL  ◄──── join on member_id ────────┘
```

All three steps are Structured Streaming jobs with `trigger(availableNow=True)`: each run reads
only what is new since the last checkpoint and then stops, so it can be a scheduled job and
a re-run never loads anything twice.

## Layout

```
sql/         DDL for raw, staging and country tables + data quality queries
src/skypoints/
  config.py       table names, code lists, country aliases, the date layout of every source
  readers.py      read files from a path (tests / quick looks)
  transform.py    common layout, date parsing, Age, Stale_Member, latest-record-wins
  validate.py     data quality rules for members
  pipeline.py     raw rows -> staging rows
  redemptions.py  flatten JSON, validate, latest per txn, join to members
  ingest.py       Auto Loader (bronze)           -- Databricks only
  delta_io.py     staging writes, country split, MERGEs  -- Databricks only
notebooks/   00_setup ... 05_quality_report (run in order)
tests/       pytest on a local Spark session
tools/       xlsx_to_csv.py
data/sample/ the three country files + a few master/redemption files I made up
```

## Running on Databricks

1. In the workspace: *Workspace → Create → Git folder* and paste the repo URL.
2. Open `notebooks/00_setup` and run it (needs a catalog called `workspace`, or change
   `CATALOG` in `config.py` and the catalog name in `sql/*.sql`).
3. Run `01_ingest_bronze`, `02_build_staging`, `03_split_to_country`, `04_redemptions`, `05_quality_report`.
4. To see a member move country, copy `data/sample/members_20240116.txt` into
   `/Volumes/workspace/skypoints_raw/landing/members/` and run 01 (last cell), 02 and 03 again.

`AUS.xlsx` is an Excel file and Spark cannot read those, so it is saved as csv first:
`python tools/xlsx_to_csv.py data/sample/AUS.xlsx data/sample/AUS.csv`.

## Running the tests (no Databricks needed)

```
python -m venv .venv && source .venv/bin/activate     # .venv\Scripts\activate on Windows
pip install -r requirements.txt
pytest
```

The tests start a local Spark session and run the real staging logic on the sample files. They
need Java 17 or 21 installed. `ingest.py` and `delta_io.py` need Databricks (Auto Loader and Delta),
so everything that decides *what* gets written (parsing, validation, latest-wins) is kept in
plain DataFrame functions that can be tested without them.

## How the requirements are handled

**DDL** – `sql/01` to `04`: raw tables, staging table, five country tables, registry, redemption tables.

**Staging with Age and Stale_Member** – `transform.add_derived`. Age is completed years as of the run
date (`months_between / 12`, so it only goes up on the birthday). Stale_Member is
`days since last flight > 90`.

**Latest record wins** – "newest" means the highest `(file_date, file name, row_id)`.
`transform.plan_changes` takes the newest clean row per member in the batch and compares it with
`MEMBER_REGISTRY` (one small row per member: which country table holds the current record and how
new it is). It drops rows that are older than what is already loaded and tells us which country the
member was in before. `delta_io` then:
1. upserts the new row into its country table (`MERGE`),
2. deletes the member from the country they left (only when they moved),
3. updates the registry, last.

If a job dies half way, the registry still has the old state, so the next run plans the same
changes again and steps 1 and 2 are safe to repeat. An older file that arrives late is ignored.
`members_20240115.txt` / `members_20240116.txt` show this with Ravi (223458): India → Canada.

**JSON feed** – `redemptions.flatten` explodes the `redemptions` array into one row per transaction.
All fields are read as strings first so a bad value is flagged instead of silently turned into null.
`txn_id` is the key; if a transaction comes again (PENDING, later COMPLETED) the newest feed date
wins. It joins back to the profile on `member_id = member_key` (`V_REDEMPTION_WITH_MEMBER`, built on
`V_MEMBER_ALL`, a union of the country tables). It is a left join so a redemption without a profile
stays visible as an orphan.

**Validations** – row level rules are written to `dq_errors` / `dq_warnings` in staging. Errors keep
the row out of the country tables, warnings load the row but are reported.

| Rule | Severity |
|---|---|
| Line with the wrong number of fields | error |
| Member name / id / enrollment date missing | error |
| Enrollment date that does not parse (`2021-13-13`, `20231301`) | error |
| Last flight date / DOB that do not parse | warning (value becomes NULL) |
| Country that cannot be mapped | error |
| Tier not in PLT / GLD / SLV | error |
| Date in the future, age outside 0–120 | error |
| Value longer than the column in the design doc | error |
| Same key twice in a batch (later row wins) | warning |
| Same member_id used for different names | warning |
| Missing DOB, missing tier, bad Is_Active flag, flight before enrollment | warning |
| Redemptions: missing txn id, bad date, miles ≤ 0 | error |
| Redemptions: unknown status, member not found (orphan), repeated txn id | warning |

The two "same key / same id" checks compare rows inside one micro-batch. `sql/05` repeats the
id-reuse check on the whole table, and also has the table level checks (one country per member,
registry matches the tables, orphan redemptions).

## Things I noticed in the data

* **AUS** – `2021-13-13` is not a date, DOB is the text `NULL` for Mike, and the columns are named
  differently from the other files (`Tier Type`, `Date of Flight` ...).
* **USA** – dates are `MMDDYYYY` with the leading zero lost (`6152022`, `1052022`), so I pad to
  8 digits before parsing. There is no DOB, so Age is NULL for these members.
* **IND** – dates are `M/D/YYYY`, and there is an extra `Individual or Corporate` column.
* IDs 1, 2 and 3 are used in all three files for different people, so they cannot be the global key.
* The master feed uses `AU`, `AUS`, `PHIL` for countries, so I map them to one code.

## Assumptions (and what I would ask the business)

1. The ids in AUS/USA/IND are only unique inside their own file, so their member key is
   `AUS:1`, `USA:1` ... The master feed uses the id as it is. Because of this, a member moving country
   can only be detected in the master feed. If the three files share one id space it is a small change
   in `add_keys_and_country`.
2. The design doc marks *Member Name* as the key column and *Member ID* as not a key. I used Member ID
   as the key because two members can have the same name (there are two Mikes in the sample).
3. DOB in the master feed is `DDMMYYYY`. `03051985` could also be `MMDDYYYY`; the doc does not say.
   It is one line in `config.py` if it is the other way round.
4. In the USA file I treat the numbers as `MMDDYYYY` with the leading zero dropped. Without that rule
   `1052022` could be 10 May or 1 Jan.
5. The field table lists *Post Code* but the sample header does not have it, so I left it out.
6. "Latest" is decided by the file date (taken from the file name), not the last flight date.
   Files without a date in the name (the three country files) get the day they were ingested.
7. A member with no flight date gets `Stale_Member = NULL`, not `false`.
8. Age and Stale_Member are stored as of the load date, so they go out of date. A view that calculates
   them at query time would be the next step.
9. Order of lines inside a file comes from `monotonically_increasing_id()`, which follows the file order
   for normal text files.

## Scaling notes

* Auto Loader keeps track of which files it has seen (file notification mode scales to millions of
  files), and a bad file or value never stops the load because the raw layer is all strings.
* Each layer is a stream with a checkpoint, so every run only touches new data.
* No Python loops over rows: everything is DataFrame functions, window functions (`row_number`) and
  Delta `MERGE`. The country list lives in `config.py`, so a new country is a table plus one line.
* The registry makes latest-wins a join against one narrow table, not a search of five big ones.
* Staging, country tables and registry use liquid clustering on `member_key`.
* Next steps with real volume: look at `MERGE` file pruning, `OPTIMIZE`, and set up a Databricks Job
  with the notebooks as tasks (01 → 02 → 03 → 04) plus alerts on the dq summary.

## How I used AI

The assignment asks for AI-assisted work, so for the record: I used Claude to talk through the design, to
draft the PySpark and SQL and to suggest test cases. I read and ran everything, checked the date rules and
the latest-wins logic against the sample files myself, and changed what did not fit.

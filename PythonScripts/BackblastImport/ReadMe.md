# Backblast Import

**THIS IS NOT FOR PAXMINER DATA.** PAXminer data will automatically be imported to the new F3 database when you migrate. This is for data that you maintained in a spreadsheet or region database.

You have to provide the data in a very specific format in order to get it imported.

It has to be a csv file. There has to be 1 row per PAX per workout. Example: if you had 3 guys at your first workout and 8 guys at your 2nd workout, there should be 11 rows.

## For the PAX building the import spreadsheet

The following table explains the columns required in the `posts_to_import.sample.csv` file for importing backblasts and attendance. Column names have to be exact (case-sensative).

| Column         | Required? | Description                                                      | Source/How to Obtain                    |
|---------------|-----------|------------------------------------------------------------------|------------------------------------------|
| org_id        | **Yes**   | Database ID (integer) of the AO.                                 | https://map.f3nation.com/admin/aos       |
| location_id   | **Yes**   | Database ID (integer) of the Location.                           | https://map.f3nation.com/admin/locations |
| series_id     | No        | Database ID (integer) of the Event (if there is one)             | https://map.f3nation.com/admin/workouts  |
| start_date    | **Yes**   | Date of the event (YYYY-MM-DD)                                   |                                          |
| start_time    | No        | Start time of the event (HHMM, 24hr, e.g., 0530 for 5:30am)      |                                          |
| name          | No        | Name/title of the event (Defaults to Imported Event)                    |                                          |
| description   | No        | Description of the event (You most likely don't have one)        |                                          |
| backblast     | No        | Backblast text (detailed workout notes)                          |                                          |
| user_id       | **Yes**   | Database ID (integer) of the PAX that attended or Q'd            | https://map.f3nation.com/admin/users/all |
| post_type     | No        | Q, Co-Q, or nothing*                                             |                                          |

**Notes:**
 
- If `post_type` is Q (case sensative), it will log that PAX as having Q'd
- If `post_type` is Co-Q (case sensative), it will log that PAX as having Co-Q'd
- If `post_type` has anything other than Q or Co-Q (case sensative), it will log that PAX as a normal post.
- `org_id`, `location_id`, `series_id`, and `user_id` need to be integers that exist in the F3 Nation database (as visualized in the Admin portal). Prior to import, the script will ensure they all exist. If they don't, the import will not run. If you need help finding IDs - or if you need a database export to help you match IDs, talk to a Nation Admin.
- An Event will be determined by a unique combination of `org_id`, `location_id`, `series_id`, `start_date`, `start_time`, `name`, `description`, `backblast`. If any of these fields differ, the rows form separate groups. Conflicting groups for one AO or series on the same date abort the entire file.
- Each PAX may only be on an event once. I.e., do not list them as Q and later with no post_type for the same event. The import will not run if there are any duplicates.
- There must be 1 and only 1 Q per event

## For the Admin doing the import

**The CSV file path is required.**

```bash
# Dry-run mode against staging (validates and shows what would be imported, then rolls back)
python import_backblasts.py --input_csv /path/to/harrisburg_backblasts.csv

# Dry-run mode for production environment with custom CSV
python import_backblasts.py --input_csv harrisburg_backblasts.csv --environment prod

# Commit changes to staging database
python import_backblasts.py --input_csv harrisburg_backblasts.csv --commit

# Commit changes to production database
python import_backblasts.py --input_csv harrisburg_backblasts.csv --environment prod --commit

# Custom log file
python import_backblasts.py --input_csv harrisburg_backblasts.csv --log_file backblast_import.log
```

**Arguments:**
- `--input_csv` (REQUIRED) - Path to CSV file
- `--environment` - `staging` or `prod` (defaults to `staging`)
- `--commit` - Commit changes to database (defaults to dry-run with rollback)
- `--log_file` - Path to log file (defaults to a timestamped log next to the CSV)

By default, the script runs in **dry-run mode** with automatic rollback. Use the `--commit` flag to actually persist changes to the database. This allows you to validate your data and see any errors before making permanent changes.

## Existing workouts and backout

Q, Co-Q and all other posts write actual attendance directly as `q`, `co_q` and
`pax`. The importer only creates new workouts. If the AO or supplied series
already has an instance on the date (including inactive or moved series slots),
it stops for operator review and rolls back the whole file. This includes repeat
imports, planned Qs, existing actual posts and even distinct same-day workouts
at different times or locations. Review the reported IDs; do not change IDs or
dates to bypass a conflict. No scheduled event or planned attendance is edited.

Run during a quiet window: both modes require a table lock that blocks event
instance writes during import and fails immediately if a conflicting lock exists.
The log includes counts and dates. Keep CSVs, logs and backout files private.

Only a committed import produces `<input>_backout_<timestamp>.sql` beside the CSV.
The script stages it as `.sql.pending` before commit. If interrupted, verify the
transaction outcome before considering any pending file. Dry runs roll back;
sequence numbers can still advance.

Review the SQL and use only the original database and the matching file:

```bash
psql -X -v ON_ERROR_STOP=1 -d DATABASE -f PATH_TO_BACKOUT.sql
```

Backout is one atomic statement. It checks inserted IDs, transaction versions
and creation timestamps, and refuses changed or missing rows or new attendance,
tag or event-type links. If it refuses, investigate rather than removing guards.
These checks are not portable across database restores.

## Integration tests

Use Python with the packages in `requirements.txt`, a local Docker engine and a
checkout of the Nation SQL migrations. From this directory:

```bash
python -m pip install -r requirements.txt
DRIZZLE_DIR=/path/to/f3-nation/packages/db/drizzle python -m unittest -v
```

The suite starts and removes its own loopback-only PostgreSQL 17 container,
applies the migrations and runs the CLI with synthetic data and no dotenv file.
It does not need staging or production credentials.

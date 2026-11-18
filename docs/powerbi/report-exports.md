# Export each Power BI report

The ten scripts in [scripts/powerbi_exports](../../scripts/powerbi_exports/)
export precisely the inputs listed in each [report guide](report-layouts.md).
They use the existing explicit PostgreSQL column contracts and Parquet types;
internal loan-book data is outside these exports. The
[implementation contract](../../specs/spec019/README.md) describes failure and
publication behavior.

Report scripts and Dagster report jobs now enforce
[backend readiness checks](backend-validation.md). Use explicit diagnostic mode
to investigate unready data without advancing accepted pointers.

## Configure destinations

Install into the worker environment and run from the repository root:

```bash
python -m pip install -e '.[powerbi-export,dagster]'
export FRED_POSTGRES_SERVICE_DSN='postgresql://<read_only_user>:<password>@<host>:5432/<database>'
export POWERBI_PRIMARY_DIR=/srv/powerbi/primary
export POWERBI_MIRROR_DIR=/srv/powerbi/mirror
```

Supply the real DSN through protected worker settings. Use a read-only role
with SELECT on required `gold`, `audit` and `meta` tables. Export directories
include audit data and must be restricted to intended report users/gateways.
Windows workers can use absolute drive or UNC paths accessible to their service
account; network shares must support exclusive lock creation and atomic rename.

Edit [config/powerbi_exports.yml](../../config/powerbi_exports.yml), or point
`FRED_POWERBI_EXPORT_CONFIG` to a protected server-side config file. For example:

```yaml
version: 1
destinations:
  primary: {path_env: POWERBI_PRIMARY_DIR}
  mirror: {path_env: POWERBI_MIRROR_DIR}
  archive: {path_env: POWERBI_ARCHIVE_DIR}
defaults:
  destination_ids: [primary, mirror]
  batch_size: 50000
  dsn_env: FRED_POSTGRES_SERVICE_DSN
reports:
  05-data-reliability:
    destination_ids: [archive]
    batch_size: 10000
```

Define any number of destinations and select one or more per report. In this
example, also set `POWERBI_ARCHIVE_DIR`. A report override **replaces** a default
list; it does not append to it. Only selected destinations need their environment
variables populated. Paths must be absolute, distinct and non-overlapping.
Unknown keys/IDs, missing paths and invalid batch sizes fail before extraction.
The shipped configuration selects only `primary`; `mirror` is optional.

CLI options override report settings, which override defaults. Repeating
`--output-dir` replaces configured roots. Alternatively, repeat `--destination`
to select configured IDs. Those two options are mutually exclusive:

```bash
python scripts/powerbi_exports/export_daily_desk_brief.py
python scripts/powerbi_exports/export_funding_liquidity.py --destination primary --destination mirror
python scripts/powerbi_exports/export_credit_conditions.py \
  --output-dir /srv/powerbi/desk --output-dir /srv/powerbi/backup \
  --batch-size 10000
```

`--config` selects a CLI config file; `--dsn-env` selects an environment variable
name, never a literal DSN. All options are available through each script's
`--help`. A configuration file is still read when supplying explicit CLI roots.

## Persist paths for the worker

Copy [worker.env.example](../../worker.env.example) to the repository-root
`worker.env`, then edit its absolute paths and read-only connection. For the
dedicated profile used by the example, follow the [identity setup](#dedicated-read-only-export-identity)
to create the local YAML profile and database login before the first export:

```bash
cp -n worker.env.example worker.env
chmod 600 worker.env
# Edit worker.env before loading it. Run from the repository root.
set -a
. ./worker.env
set +a
python scripts/powerbi_exports/export_funding_liquidity.py
```

`worker.env` lives beside `.env` in the repository root and is Git-ignored;
`worker.env.example` is the tracked template. Keep `worker.env` mode 0600.
Output snapshots remain under the ignored `data/` directory.
On a development checkout, a persistent primary can be
`<absolute-project-directory>/data/powerbi_exports/primary`. Use an independent
mounted directory for a backup destination; two folders on the same disk do
not provide storage redundancy. The mirror is optional until explicitly selected.

Plain Python scripts and shell launchers read the values only after you source
`worker.env` as shown above; the filename is not loaded automatically.
Keep any duplicated worker settings in the development `.env` synchronized.

Load this environment in the service/launcher that starts Dagster workers as
well as the CLI. Setting variables in one terminal does not change already
running workers. After changing inherited variables, restart the worker/code
server from the configured environment; reloading definitions inside an existing
process alone does not change its environment. Dagster's development `.env`
loader can also read the checkout's ignored `.env` file. Keep a read-only DSN
in protected worker settings; configuring destinations does not provision a
database account or turn an existing writer account into a read-only identity.
Plain Python export scripts use their inherited environment and do not load
`.env` automatically.

Before first refresh, verify the selected roots can create, rename and remove
files as the actual worker service account, then run one report export and
inspect its manifest and pointer. Primary-only setup leaves all ten report jobs
using the configured primary root. Add further named destinations to the YAML
and set their path variables, then replace default or per-report
`destination_ids` to enable them. Never edit the portable template with a
maintainer's workstation path.

## Dedicated read-only export identity

Use [the bootstrap SQL](../../resources/powerbi-export-readonly.sql) as the
warehouse owner on the intended PostgreSQL database. Confirm `current_database()`
and `current_user` before applying it. The script creates a fresh
`powerbi_export_ro` login, database CONNECT and schema USAGE, and column-level
SELECT grants for the 22 projections needed by these ten reports, including
`calendar_name` for the FEDWIRE filter. It grants no
role membership, persistent writes, schema creation, superuser or role-management
powers. Its database-specific session default is read-only; the exporter also
opens an explicit read-only repeatable-read transaction.

For an operator-managed installation, connect interactively so administrator
and export passwords do not enter shell arguments or SQL files:

```bash
psql -X --host='<host>' --port='<port>' --dbname='<database>' \
  --username='<warehouse-owner>' --password --set=ON_ERROR_STOP=1
```

In that session, from the repository root:

```sql
SELECT current_database(), current_user;
BEGIN;
\i resources/powerbi-export-readonly.sql
\password powerbi_export_ro
COMMIT;
```

The bootstrap intentionally fails if the role already exists; review an existing
identity rather than silently broadening it or replacing its password. Reapply
reviewed grants if report contracts change or source relations are dropped and
recreated. The role covers these report subsets; the legacy 24-table exporter
has two additional sources that are not granted by this template.

Keep export credentials separate from ingestion credentials. Copy
`config/powerbi_exports.yml` to the ignored
`config/powerbi_exports.local.yaml`, set `defaults.dsn_env: POWERBI_POSTGRES_DSN`,
and point `FRED_POWERBI_EXPORT_CONFIG` to that file's absolute path. Save the
new connection string as `POWERBI_POSTGRES_DSN` in the protected worker environment
and development `.env`, with mode 0600. Leave the ingestion DSN variables alone.
Do not commit the generated password, connection string or local profile.

Verify all report projections through the new login, and check that writes and
role escalation are rejected even when the session's read-only default is turned
off. Access control must come from grants as well as the session setting.
Then restart the local deployment from the configured environment:

```bash
set -a
. ./worker.env
set +a
# Stop the matching existing deployment through its supervisor first.
python -m dagster dev -m fred_pipeline.orchestration.definitions -a defs \
  --host 127.0.0.1 --port 3000
```

Use a persistent `DAGSTER_HOME` such as `<absolute-project-directory>/.dagster`
and the [development instance configuration](../../resources/dagster/dagster.yaml).
Confirm webserver health, code-location load, daemon heartbeats, job inventory
and a successful exported materialization through an actual launched worker.
The example limits pools to one and total runs to four. Existing ECB schedules
remain stopped until separately enabled. This local development process does
not install a login/reboot service; use a supervisor for unattended hosting.

## Scripts and Dagster jobs

Each script below lives in `scripts/powerbi_exports/`. Job definitions bind the
report ID, so launch input cannot switch the report or supply arbitrary paths.
Every job has a matching flat YAML in
[resources/dagster/jobs](../../resources/dagster/jobs/).

| Report guide | Script | Dagster job |
| --- | --- | --- |
| [Daily desk brief](reports/01-daily-desk-brief.md) | `export_daily_desk_brief.py` | `powerbi_daily_desk_brief_export_job` |
| [Funding liquidity](reports/02-funding-liquidity.md) | `export_funding_liquidity.py` | `powerbi_funding_liquidity_export_job` |
| [Credit conditions](reports/03-credit-conditions.md) | `export_credit_conditions.py` | `powerbi_credit_conditions_export_job` |
| [Equity collateral volatility](reports/04-equity-collateral-volatility.md) | `export_equity_collateral_volatility.py` | `powerbi_equity_collateral_volatility_export_job` |
| [Data reliability](reports/05-data-reliability.md) | `export_data_reliability.py` | `powerbi_data_reliability_export_job` |
| [Prime financing basis](reports/06-prime-financing-basis.md) | `export_prime_financing_basis.py` | `powerbi_prime_financing_basis_export_job` |
| [ETF collateral lookthrough](reports/07-etf-collateral-lookthrough.md) | `export_etf_collateral_lookthrough.py` | `powerbi_etf_collateral_lookthrough_export_job` |
| [Prime factor residual](reports/08-prime-factor-residual.md) | `export_prime_factor_residual.py` | `powerbi_prime_factor_residual_export_job` |
| [Prime market stress](reports/09-prime-market-stress.md) | `export_prime_market_stress.py` | `powerbi_prime_market_stress_export_job` |
| [Prime signal research](reports/10-prime-signal-research.md) | `export_prime_signal_research.py` | `powerbi_prime_signal_research_export_job` |

After installing the extra, reload the Dagster code location. Launch one job:

```bash
python -m dagster job execute -m fred_pipeline.orchestration.definitions -a defs \
  -j powerbi_daily_desk_brief_export_job \
  -c resources/dagster/jobs/powerbi_daily_desk_brief_export_job.yaml
```

Launchpad YAML can select configured destinations and optionally set batch size:

```yaml
destination_ids: [primary, mirror]
batch_size: 50000
```

Omit fields to use server-side settings; `destination_ids: []` also selects the
report defaults. Jobs share the `powerbi_export` pool (one at a time with the
example Dagster instance). Per-report filesystem locks also exclude concurrent
CLI and Dagster exports to overlapping selected destinations. The backend
readiness slice adds two explicitly activated Gold/readiness sensors;
it does not trigger Power BI Service refresh.

## Run order and consume the output

1. Complete macro ingestion with FOMC refresh and Gold, or a standalone Gold
   rebuild. Confirm Gold succeeded and check freshness/required visual inputs.
2. Run the needed report export jobs/scripts against that PostgreSQL warehouse.
   These current reports have no ECB security-level input and do not wait for
   ECB polling. The data reliability export can run separately to diagnose a
   failed ingestion; exporting data does not certify it as fresh.
3. Require export success at **every** selected destination. Read the report's
   `latest.json` once and pin Power BI's `pExportRunDir` to that version for the
   entire refresh, following [Power Query setup](postgres-parquet-export.md#3-bind-power-bi-to-the-files).
4. Refresh Power BI, validate the report, and keep older snapshots until a newer
   refresh succeeds. Remove obsolete versions through your retention procedure.

The [backend sensor chain](backend-validation.md#dagster-chain) enforces verified
Gold → full-suite readiness → checked exports when activated. Manual report
launches check that report directly. Registering jobs alone does not activate
the sensors; a fixed-time assumption is not proof that Gold finished.

For example, each selected destination contains:

```text
<root>/01-daily-desk-brief/
  latest.json
  <run-id>/
    DimDate.parquet
    FactFundingTape.parquet
    ...
    manifest.json
```

Every destination receives the same run ID and byte-identical snapshot from
one read-only repeatable-read PostgreSQL transaction. The manifest records row
counts, columns and SHA-256 per file. Empty tables retain their types but can
still fail desk readiness. Different report jobs take independent snapshots;
show export run IDs/timestamps and use the
[legacy all-model export](postgres-parquet-export.md) for cross-report reviews
that require all reports to share a single database snapshot.

## Failure and recovery

A missing source/column, conversion error, failed copy or checksum mismatch
fails the job. All copies are staged before any pointer advances, so these
failures retain previous pointers. A report-specific materialization is emitted
only after all destinations publish successfully. The CLI exits nonzero on
failure; Dagster records a failed run and safe destination states indexed in
configured selection order (`0`, `1`, ...), plus failure phase and exception
class. Provider error text is suppressed to protect credentials.

Publication cannot be atomic across multiple filesystems. If a pointer update
fails after another destination advanced, some destinations may have a newer
complete version. Inspect the reported states (`pending`, `staged`,
`version_ready`, `published`) and each destination's manifest/pointer. Stop the
Power BI refresh workflow, restore destination access, and rerun the export to
publish one fresh snapshot to all destinations. A rerun has a new run ID; it
is not a replay. Complete versions are retained; no automated pointer rollback
or retention deletion occurs.

The `.export.lock` file records PID and run ID. Normal success/failure removes
owned locks and partial directories. After a terminated process, verify on the
export host that it is no longer running before manually removing its lock and
orphan `.partial` directory. Never remove a live owner's lock. Ensure sufficient
temporary disk for one extracted report plus destination disk for each new
version and all retained versions. Run the export in a controlled window if
warehouse writers rebuild Gold tables through multiple transactions: database
snapshot consistency does not prove the build had completed.

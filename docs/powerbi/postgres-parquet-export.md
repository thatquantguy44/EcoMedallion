# PostgreSQL to Parquet export job

The [export script](../../scripts/export_powerbi_parquet.py) reads the PostgreSQL warehouse and writes the twenty-four typed Parquet tables specified in [source and schema](source-and-schema.md). Each [report guide](report-layouts.md) lists the exact PostgreSQL projection for the files it imports. The script is the ingestion path for these Securities Finance Power BI reports. It does not export proposed internal stock loan data.

For report-specific table subsets, multiple output directories, and ten matching
Dagster jobs, use [per-report exports](report-exports.md). This page describes the
compatible single-destination full-model exporter and shared Power Query setup.

## 1. Install and configure

```bash
python -m pip install -e '.[powerbi-export]'
export FRED_POSTGRES_SERVICE_DSN='postgresql://<read_only_user>:<password>@<host>:5432/<database>'
```

Use a database role with `CONNECT` and `SELECT` on the selected `gold`, `meta`, and `audit` tables. Do not use the local Docker superuser in a scheduled job. Supply the DSN through a protected environment file or secrets manager; avoid putting it in command arguments, source control, or logs. The script only reads PostgreSQL and starts a repeatable read, read only transaction. All tables in one run come from the same database snapshot.

The export host must have enough disk for a full snapshot plus the previous published run. Restrict the output directory to the Power BI gateway and intended report authors. This directory can include detailed audit errors; it must not be publicly served.

## 2. Run after Gold finishes

```bash
python scripts/export_powerbi_parquet.py \
  --output-dir /srv/powerbi/ecomedallion \
  --batch-size 50000
```

The job writes one Parquet file per model table into a new UTC stamped directory, plus `manifest.json` with row counts and column names. After every table succeeds, it updates `/srv/powerbi/ecomedallion/latest.json` to point at that directory. A missing source table or column, a type conversion error, or a database failure exits nonzero and leaves `latest.json` on the previous complete export. Each table is fetched in bounded batches; Parquet is compressed with Zstandard. A snapshot directory is immutable once published.

Run it as a downstream step of the PostgreSQL Gold build, before the Power BI dataset refresh. A scheduler example:

```cron
# Fixed-time example; an orchestrator dependency is preferable.
30 6 * * 1-5 /path/to/python /path/to/EcoMedallion/scripts/export_powerbi_parquet.py --output-dir /srv/powerbi/ecomedallion >> /var/log/powerbi-export.log 2>&1
```

The cron line alone does not guarantee Gold completion. In Dagster or another orchestrator, make this command depend on the successful Gold asset/job. After the export succeeds, read `latest.json`, update the dataset's `pExportRunDir` parameter to that **single published directory**, then trigger the Power BI refresh. Keep prior version directories until a newer Power BI refresh has succeeded, then remove them according to retention policy.

## 3. Bind Power BI to the files

Set a Power Query text parameter `pExportRunDir` to the **published version directory** visible to the gateway (for example `C:\PowerBI\EcoMedallion\20261117T063000Z-1234abcd`). The gateway host must see that same path. Keep the parameter fixed for the entire dataset refresh. The following function reads one table; call it with names from the export manifest, such as `FactFundingTape` or `DimDate`:

```powerquery
// fnParquet: parameter pExportRunDir contains one published snapshot path.
(tableName as text) as table =>
let
    Allowed = {
        "DimDate", "DimSeries", "FactFundingTape", "FactFundingStress",
        "FactCredit", "FactCurveSpread", "FactBenchmark", "FactMoneyMarket",
        "FactMacroSnapshot", "FactEquityVol", "FactEquityReturns",
        "FactETFConstituents", "FactEquityFactors", "FactFactorImplied",
        "FactVolGap", "FactRegime", "FactRecessionProb", "FactSeriesCorrelation",
        "FactCrossSeriesRevised", "FactCrossSeriesPIT", "DimFedwire",
        "SeriesStaleness", "AuditRun", "SeriesRun"
    },
    Checked = if List.Contains(Allowed, tableName) then tableName else error "Unknown export table",
    Data = Parquet.Document(File.Contents(pExportRunDir & "\" & Checked & ".parquet"))
in
    Data
```

Create each model query as `= fnParquet("FactFundingTape")`, etc. The scheduler uses `latest.json` to find the newly published directory; Power BI reads only the pinned `pExportRunDir`. This prevents a pointer update during refresh from mixing tables from different runs. Power BI Service can restrict parameterized file paths in scheduled refresh. Test the exact Service and gateway combination before relying on unattended refresh. If it cannot certify this query as refreshable, stage the approved snapshot at a stable gateway path during a controlled refresh window.

To show the export timestamp in the report, add a one row `ExportManifest` query from the **same** pinned directory:

```powerquery
let
    M = Json.Document(File.Contents(pExportRunDir & "\manifest.json")),
    Result = #table(
        {"run_id", "exported_at_utc"},
        {{Text.From(M[run_id]), DateTimeZone.From(M[exported_at_utc])}}
    )
in
    Result
```

Parquet carries dates and booleans as actual logical types even when the PostgreSQL mirror stores them as text or integers. Inspect Power Query's detected types once, then apply the relationships and DAX in [semantic model and measures](semantic-model-and-measures.md). Never combine files from different run directories into one model refresh.

## 4. Inspect the export

```bash
cat /srv/powerbi/ecomedallion/latest.json
python - <<'PY'
import json
from pathlib import Path
root = Path('/srv/powerbi/ecomedallion')
pointer = json.loads((root / 'latest.json').read_text())
manifest = json.loads((root / pointer['directory'] / 'manifest.json').read_text())
for name, info in manifest['tables'].items():
    print(name, info['rows'], info['file'])
PY
```

Check that `FactFundingTape`, `FactFundingStress`, `FactCredit`, and `DimDate` contain expected rows before refreshing Power BI. Zero rows are allowed in the file format but should fail the desk readiness gate for a required visual. Reconcile the exported counts and latest observation dates with PostgreSQL using [validation and release](validation-and-release.md). The Parquet snapshot is a delivery format; it does not change the underlying Gold methodology or point in time availability.

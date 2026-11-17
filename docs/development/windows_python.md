# Windows Python environments and native imports

Use a fresh Windows Python 3.12 virtual environment for local development. A
virtual environment created on Linux, WSL, or another Python installation is
not portable to Windows. The Dagster constraints in
[`requirements-dagster.lock.txt`](../../requirements-dagster.lock.txt) were
resolved on Linux; do not use them as a Windows lock file. Windows CI installs
the optional extras separately to check their native imports.

From the repository root in PowerShell:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev,local]"
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m fred_pipeline --help
```

For PostgreSQL, Power BI Parquet export, or Dagster development, install the
corresponding extras (`postgres`, `powerbi-export`, or `dagster`) with the same
`.venv\Scripts\python.exe`. Select that interpreter in the editor as well.

## When a DLL import fails

Run the failing import directly with the venv interpreter and record its full
traceback:

```powershell
.\.venv\Scripts\python.exe -c "import sys, platform; print(sys.executable); print(sys.version); print(platform.architecture())"
.\.venv\Scripts\python.exe -c "import polars"
```

Replace `polars` with the failing module. `pip check` checks package metadata;
it does not prove that a native DLL can load. An `ImportError: DLL load failed`
or `OSError` can mean a missing dependent DLL, an incompatible wheel, or a
32-bit/64-bit mismatch. Check the Python path and architecture first. If those
are correct, reinstall the affected extra in a new environment. If the
traceback identifies a missing Microsoft C++ runtime, install the matching
Microsoft Visual C++ Redistributable and rerun the import check. Do not copy
DLLs into `.venv` or add unrelated system directories to `PATH`.

## Gold computation fallback

The local SQLite Gold builder uses Polars for speed when it loads. With the
default `FRED_GOLD_ENGINE=auto`, a Polars import failure is logged and the
builder uses its parity-tested pure-Python implementation. To bypass Polars
while repairing the environment:

```powershell
$env:FRED_GOLD_ENGINE = "python"
.\.venv\Scripts\python.exe -c "from fred_pipeline.io.local_store import _gold_feature_impls; print(_gold_feature_impls()[0])"
```

Set `FRED_GOLD_ENGINE=polars` to require the accelerator and fail immediately
if it cannot load. The Python path may be slower on large Gold rebuilds.

This fallback applies only to the optional Gold accelerator. PostgreSQL,
Parquet export, and Dagster require their own dependencies when selected. A
warehouse backend failure follows the configured durable backend chain and
stops the run if none succeeds. Check the selected backend before running in
production: the current production configuration includes a local SQLite
fallback, which writes to a different destination from Databricks. Use an
explicit `--dry-run` for a run without persistence.

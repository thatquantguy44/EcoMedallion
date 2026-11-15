"""Small transactional dependency records for expensive Gold consumers.

Silver change tracking remains authoritative. Out-of-band edits/restores require
Gold --full, just as the core checkpoint contract does.
"""

import hashlib
import json
import uuid

from fred_pipeline.io.gold_core import batches
from fred_pipeline.performance import span

NAMESPACE = "gold_dependencies"
TRI_CONFIG_HASH = hashlib.sha256(
    b"equity_total_return_index:v1:close+divCash+splitFactor:act365-trailing-dividend"
).hexdigest()


def fingerprint(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()


class DependencyCache:
    def __init__(self, warehouse, *, full):
        self.warehouse = warehouse
        self.records = {} if full else warehouse._load_checkpoints(NAMESPACE)

    def get(self, name, key, tables):
        record = self.records.get(name, {})
        state = record.get("state")
        if (
            record.get("config_hash") != key
            or not isinstance(state, dict)
            or not isinstance(state.get("generation"), str)
            or not isinstance(state.get("nonempty"), list)
        ):
            return None
        if any(
            not isinstance(table, str) or table not in tables
            for table in state["nonempty"]
        ):
            return None
        # Detect wholly missing restored outputs without COUNT-scanning large tables.
        if any(
            not self.warehouse.conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone()
            for table in state["nonempty"]
        ):
            return None
        return state

    def put(self, name, key, tables, **state):
        state.update(
            generation=uuid.uuid4().hex,
            nonempty=[
                table
                for table in tables
                if self.warehouse.conn.execute(
                    f"SELECT 1 FROM {table} LIMIT 1"
                ).fetchone()
            ],
        )
        self.warehouse._write_checkpoints_batch(NAMESPACE, [(name, "", state, key)])
        return state

    def clear(self, name):
        self.warehouse.conn.execute(
            "DELETE FROM gold_incremental_checkpoint WHERE table_name=? AND entity_key=?",
            (NAMESPACE, name),
        )


def changed_sources(warehouse, touched):
    """Indexed existence checks for changed IDs, without reading raw histories."""
    result = {source: set() for source in ("stooq", "tiingo", "ishares")}
    for batch in batches(sorted(touched)):
        values = " UNION ALL ".join("SELECT ? AS series_id" for _ in batch)
        for source, ids in result.items():
            rows = warehouse.conn.execute(
                f"SELECT changed.series_id FROM ({values}) changed WHERE EXISTS ("
                "SELECT 1 FROM silver_fred_observation s WHERE s.source=? AND s.series_id=changed.series_id)",
                (*batch, source),
            ).fetchall()
            ids.update(row["series_id"] for row in rows)
    return result


def unchanged(name):
    with span("gold." + name, cache_hit=True) as measurement:
        measurement.outcome("unchanged")

-- Spec023: narrow immutable-history access path for the reviewed economic catalog.
-- Run outside a transaction. CONCURRENTLY permits ongoing source writes, but scans
-- the retained history table; schedule with the warehouse owner before execution.
CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_economic_history_series_date
ON silver.fred_observation_history (series_id, observation_date)
WHERE source = 'fred' AND series_id IN (
    'SOFR', 'OBFR', 'SOFR30DAYAVG', 'SOFR90DAYAVG', 'SOFR180DAYAVG',
    'BAMLC0A0CM', 'BAMLC0A3CA', 'BAMLC0A4CBBB', 'BAMLH0A0HYM2',
    'T10Y2Y', 'T10Y3M', 'DCPF3M', 'DTB3'
);

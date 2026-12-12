-- Times are INTEGER unix nanoseconds (UTC). JSON columns are text.
CREATE TABLE IF NOT EXISTS rules (
    rule_id    TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    symbols    TEXT NOT NULL,
    condition  TEXT NOT NULL,
    kind       TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_user ON rules (user_id, created_at);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id     TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL,
    rule_id      TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    triggered_at INTEGER NOT NULL,
    detected_at  INTEGER NOT NULL,
    vals         TEXT NOT NULL,
    news         TEXT,
    UNIQUE (rule_id, symbol, triggered_at)
);
CREATE INDEX IF NOT EXISTS alerts_user_detected ON alerts (user_id, detected_at);

CREATE TABLE IF NOT EXISTS rule_state (
    rule_id TEXT NOT NULL,
    symbol  TEXT NOT NULL,
    state   TEXT NOT NULL,
    PRIMARY KEY (rule_id, symbol)
);

CREATE TABLE IF NOT EXISTS symbol_state (
    symbol TEXT PRIMARY KEY,
    data   TEXT NOT NULL
);

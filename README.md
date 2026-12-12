# Alert engine

A Go alert engine on Twelve Data. Traders (and AI agents) describe events as rules; the engine
watches the live stream and daily data and records each firing exactly once, including across
`kill -9`.

- UI: `GET /` · machine-readable API: `GET /openapi.json` · health: `GET /healthz`

## Run

```bash
export TWELVEDATA_API_KEY=...   # live stream, warm-up, daily data
# POST /eval/ticks is public: no token needed
go run . serve                  # :8080, database in data/alerts.db
```

Flags / env: `--addr` (`ADDR` or `PORT`), `--db` (`DB_PATH`), `--credits` (`TWELVEDATA_CREDITS_PER_MINUTE`, default 610),
`--shards` (default one per CPU), `--log-level` (`LOG_LEVEL`). Docker: `docker build -t alertengine . && docker run -p 8080:8080 -v $PWD/data:/data -e TWELVEDATA_API_KEY alertengine`.

Checks: `go test -race ./...`, `gofmt -l .`, `golangci-lint run`, public evals:
`python3 evals/run_evals.py --url http://localhost:8080`.

## Levels

<!-- filled in at the end of the day -->

## Layout

```
main.go                 calls cmd.Execute(), nothing else
cmd/                    cobra run modes: serve (wiring, router, middleware)
app/condition/          rule language: parse + validate (400 reasons), operand/operator registries, Step()
app/rules/              controller, service (validate, notify engines), repository
app/alerts/             controller, repository (group-commit writer: alerts + rule state + symbol state)
app/stream/             service (sharded tick engine), worker (WebSocket feed), controller (/eval/ticks)
app/daily/              service (backtest, live daily rules), worker, controller (backtest)
app/indicators/         incremental sma, ema, rsi, macd, bbands, roc
app/twelvedata/         REST client (credit limiter, cache, single-flight) and WebSocket client
app/ui/                 trader UI and OpenAPI document
platform/               sqlite, httpx
```

Adding things: a new **operator** is one entry in `app/condition/operators.go`; a new **operand** is one
parser + type in `app/condition/operands.go` (plus an `Env` method if it needs a new kind of data);
a new **indicator** is one file in `app/indicators`.

## How rules are found for a tick

Every rule is compiled once, at creation, into a tree of Go structs (`condition.Parse`). Rules are
either *stream* rules (price and intraday indicators) or *daily* rules (1day indicators and
fundamentals fields).

Stream: the symbol is hashed to one of N shards (one goroutine per CPU). A shard exclusively owns its
symbols: last price, candles per interval, indicators and the list of rules on that symbol. A tick
therefore touches only the rules of its own symbol, with no locks and no I/O. Indicators are shared:
1,000 rules on `rsi(14, 5min)` for EUR/USD use one RSI. Live ticks (WebSocket) and `POST /eval/ticks`
go through the same shard code.

Daily: the daily worker keeps the set of symbols with daily rules and evaluates each one when a new
daily candle has closed.

## How duplicate alerts are prevented

- Each (rule, symbol) has a state: `fired` plus the previous operand values. A rule alerts only on the
  evaluation where the condition turns true, and re-arms only after it is false.
- The alert and the state that records it are written in the **same SQLite transaction** (group commit),
  so a crash can never save one without the other. After `kill -9`, states are reloaded and the
  first tick sees `fired = true`.
- A deleted rule cannot get new alerts: the insert takes the user from the rule row. There is deliberately no
  unique key on (rule, symbol, triggered_at), since a rule can fire, re-arm and fire again on ticks with the
  same timestamp.
- Live rules with indicators are not evaluated until their first `/time_series` warm-up lands, so a restart
  cannot reset `fired` through not-yet-available indicators and alert again.
- Live ticks older than the last processed tick of the symbol are dropped (reconnect replays).

## How credits are spent

All REST calls go through one limiter: 610 credits per wall-clock minute for the whole process. When
the minute is used up, or on `429`, the client waits for the next minute instead of retrying. Responses
are cached and de-duplicated by request (single-flight), so many users watching the same symbol cost one
call. Daily data is fetched once per symbol per new closed candle; fundamentals at most every 6 h;
intraday warm-up once per (symbol, interval).

# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Users

Two audiences, weighted equally (confirmed 2026-12-12):

- Twelve Data hackathon organisers and judges watching a live demo: a rule is built, it fires on the live stream, a daily rule is backtested. The first glance must read on a shared screen.
- Traders (and AI agents through the API) who keep the UI open to manage many rules and watch the alert feed during a session.

## Product Purpose

A Go alert engine on Twelve Data. Traders describe market events as rules (price, intraday indicators, daily indicators, fundamentals fields); the engine watches the live WebSocket stream and daily data and records each firing exactly once, including across `kill -9`. Success: a rule goes from idea to armed in seconds, and every alert is trustworthy (fired once, with the values that triggered it).

## Positioning

Exactly-once alerts: the alert and the rule state that records it commit in one SQLite transaction, so restarts never duplicate or drop a firing. Rules compile once and are evaluated per symbol on sharded tick engines; shared indicators cost one computation for many rules.

## Operating Context

- Served by the Go app at `GET /` from `app/ui/static/index.html`; API described at `/openapi.json`; health at `/healthz`.
- Per-trader namespace (`/users/{user}/...`), switched by a free-text trader name stored in localStorage.
- Alerts polled every 2 s; rules refreshed every 15 s (rules can also be created by API/agents).
- Demo happens live against Twelve Data's real stream before the 2026-12-12 19:12 deadline.

## Capabilities and Constraints

Must keep every current feature (confirmed): quick-start templates; visual rule builder with nested ALL/ANY groups and comparisons (value, price, indicator sma/ema/rsi/roc/macd/bbands with interval, period and output, fundamentals field path); JSON mode round-trip; symbol chips; plain-English preview with stream/daily kind; create with client validation and server error display; active rules list; Backtest 30d for rules without intraday indicators; two-step delete; live alert feed with triggered/detected times and trigger values; trader switch; live/offline status.

Terminology: rule, condition, symbol, stream rule (checked every tick), daily rule (checked once per daily candle), alert, triggered at, detected at, backtest.

Technical: no build step; the Go app serves static files from `app/ui/static`.

## Evidence on Hand

Real alerts and rules come from the running engine; no customer quotes, benchmarks, or claims beyond `docs/PERFORMANCE.md` measurements may be shown in the UI.

## Product Principles

1. Trust is the product: every alert shows what fired, when, and on what values.
2. Idea to armed rule in seconds; templates first, power (groups, JSON) one step away.
3. Same truth for humans and agents: the UI never hides what the API does.

## Brand Commitments

Must not read as neon crypto/terminal cosplay (black screen, glowing green text).

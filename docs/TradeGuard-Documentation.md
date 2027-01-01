# TradeGuard: project documentation

**Status: design.** Nothing in this document is a measured result. Items marked **[confirm]** are assumptions to check in the feasibility test or the PR that uses them.

## 1. Summary

TradeGuard captures a live market trade feed, stores each trade exactly once, and proves it the next day by comparing its ledger with the exchange's own published records.

The same pattern is used wherever a real-time ledger must agree with an official record, such as matching card transactions to a settlement file.

It reads public market data only. It places no orders and needs no account or API key.

### Goals
1. Lose no trades when any single part crashes or disconnects.
2. Store no trade twice, even when data is sent again.
3. Detect every gap, repair it, and keep a record of it.
4. Compare each full day with the official file, trade by trade.
5. Measure speed, delay and correctness in a way others can repeat.

### Not goals
- Trading, price prediction or investment signals
- High availability: this is a single-machine system with one Kafka broker
- Sub-millisecond latency

## 2. Data

The project uses **aggregate trades**. One aggregate trade combines fills from the same order at the same price.

| Source | Used for | Address |
|---|---|---|
| Live WebSocket | Main input | `wss://data-stream.binance.vision/ws/btcusdt@aggTrade` |
| REST | Filling gaps | `https://data-api.binance.vision/api/v3/aggTrades?symbol=BTCUSDT&fromId={id}&limit=1000` |
| Daily file | Official record | `https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{YYYY-MM-DD}.zip` |

Start with BTCUSDT. Add ETHUSDT once the pipeline works.

### Why aggregate trades and not raw trades?
If the producer goes down, Kafka cannot replay trades it never received. They must be fetched again. Binance's keyless API lists `aggTrades` but not `historicalTrades`, so only aggregate trades can be refetched from an older ID without a key.

### Field mapping
| Ledger column | Live feed | Daily file column |
|---|---|---|
| symbol | `s` | from the file name |
| agg_id | `a` | 1 |
| price | `p` | 2 |
| quantity | `q` | 3 |
| first_trade_id | `f` | 4 |
| last_trade_id | `l` | 5 |
| trade_time | `T` | 6 |
| is_buyer_maker | `m` | 7 |

### Known traps
- **Time units:** daily files have used microseconds since 1 January 2025. The live feed and REST use milliseconds. Convert both to UTC and compare to the millisecond.
- **Decimals:** prices arrive as text. Use `DECIMAL(20,8)`, never floating point.
- **Day boundaries:** daily files follow UTC days. India is 5 hours 30 minutes ahead, so never split days by local time.
- **Connection limit:** Binance is known to close a WebSocket connection after 24 hours **[confirm]**. Treat reconnecting as normal, not as an error.
- **Availability:** each daily file is published the following day, with a `.CHECKSUM` file beside it.

## 3. Architecture

```
 Binance WebSocket ---> Producer ---> Kafka: trades.raw ---> Spark Structured Streaming
 Binance REST -------->  (gap fill)                             |            |
                            |                                   v            v
                            v                            Delta: trades   Kafka: trades.dlq
                     PostgreSQL: state, gaps                    |
                                                                v
 Binance daily file ---> Airflow: verify, load, compare --------+
                            |
                            v
                     PostgreSQL: results ---> Grafana <--- Prometheus <--- all services
```

| Part | Responsibility | Why this tool |
|---|---|---|
| Producer (Python, asyncio) | Read the feed, find and fill gaps, publish | Small and easy to test |
| Kafka (KRaft, no ZooKeeper) | Keep trades safe until they are processed | Replay after a crash |
| Spark Structured Streaming | Validate, dedupe, write in small batches | Checkpoints, common in data teams |
| Delta Lake | Ledger table | Atomic commits and MERGE |
| PostgreSQL | Producer state, gap log, reconciliation results | Small transactional data |
| Airflow | Daily reconciliation | Schedule, retries, backfill |
| Prometheus and Grafana | Live health | Standard monitoring pair |

## 4. How correctness works

"Exactly once" describes the **result in the ledger**. Kafka may still deliver a message more than once.

### 4.1 No lost trades
- The producer uses `acks=all` and idempotent sending.
- It saves `last_contiguous_id` per symbol to PostgreSQL. This is the highest ID for which every earlier trade is confirmed by Kafka. It is saved only **after** that confirmation.
- On start or reconnect, it compares the first live ID with `last_contiguous_id + 1`. If they differ, it fetches the missing range by REST before moving the saved ID forward.
- While live, any jump in IDs triggers the same repair. Live trades keep flowing during it.
- The saved ID is written about once a second. If it is a little old after a crash, some trades are sent again, which is harmless.
- A repair is retried until it succeeds. The gap stays `open`, and the saved ID stays behind it, until Kafka has every missing trade.
- If REST returns an invalid trade, it goes to `trades.dlq` and its ID counts as handled, because there is nowhere else to get it.
- The very first run has no saved ID, so the ledger starts at the first live trade.
- Kafka keeps messages for 7 days, so Spark can be down for a while without losing anything.

### 4.2 No duplicate trades
Duplicates are expected: the producer may resend after a crash, and Spark may rerun a batch. Two steps remove them:
1. Drop repeats inside the batch, by `(symbol, agg_id)`.
2. `MERGE` into the ledger and insert only when the key isn't already there.

```sql
MERGE INTO trades t
USING batch b
ON  t.trade_date = b.trade_date
AND t.symbol = b.symbol
AND t.agg_id = b.agg_id
AND t.agg_id BETWEEN <lowest ID in batch> AND <highest ID in batch>
WHEN NOT MATCHED THEN INSERT *
```

`trade_date` is in the condition so Delta can skip other days. The ID range lets it skip older files within the day, so merges don't slow down as the day's data grows.

### 4.3 Nothing disappears quietly
For every batch: `read = inserted + duplicate + rejected`. `inserted` comes from Delta's own merge result and `duplicate` from a separate count, so the check is a real one. If it doesn't hold, the batch fails. Rejected messages go to `trades.dlq` with a reason.

The producer applies the same rules first. An event it can't turn into a valid trade goes to `trades.dlq` unchanged, with the reason in a `reason` header.

### 4.4 What each failure does
| Failure | What happens | Why it is safe |
|---|---|---|
| Spark dies before the merge | The batch reruns from its checkpoint | Nothing was written |
| Spark dies after the merge, before the checkpoint | The batch reruns | MERGE inserts nothing new. A rejected message may reach `trades.dlq` twice |
| Producer dies | Trades are missed for a while | Gap fill starts from the saved ID |
| WebSocket drops | Same as above | Same as above |
| Kafka restarts | The producer retries and Spark waits | Data is on a Docker volume |
| REST is unavailable | The gap stays `open` | The saved ID doesn't move past it |
| PostgreSQL is down | The saved ID goes stale. Spark retries for about 30 seconds, then restarts | Resending and rerunning are harmless |

## 5. Data model

### Kafka topics
| Topic | Key | Partitions | Retention |
|---|---|---|---|
| `trades.raw` | `symbol:agg_id` | 6 | 7 days |
| `trades.dlq` | original key | 1 | 14 days |
| `trades.bench` | `symbol:agg_id` | 6 | 1 day |

Keying by symbol alone would send all BTCUSDT trades to one partition. Order across partitions isn't needed, because gaps are found by ID and the merge doesn't depend on order.

### Message format (JSON)
```json
{
  "schema_version": 1,
  "symbol": "BTCUSDT",
  "agg_id": 123456789,
  "price": "65000.10000000",
  "quantity": "0.00150000",
  "first_trade_id": 987654321,
  "last_trade_id": 987654323,
  "trade_time_ms": 1767225600123,
  "is_buyer_maker": true,
  "source": "live",
  "received_at_us": 1767225600187123
}
```
`source` is `live`, `repair` or `replay`. Values above are examples.

### Delta table: `trades`
One row per aggregate trade. Partitioned by `trade_date` (UTC).

| Column | Type | Notes |
|---|---|---|
| trade_date | DATE | From `trade_time`, UTC |
| symbol, agg_id | STRING, BIGINT | Unique together |
| price, quantity | DECIMAL(20,8) | |
| first_trade_id, last_trade_id | BIGINT | |
| trade_time | TIMESTAMP | UTC |
| is_buyer_maker | BOOLEAN | |
| source | STRING | Shows which rows were repaired |
| received_at | TIMESTAMP | Set by the producer |
| run_id, batch_id | STRING, BIGINT | Link to `batches` |

### PostgreSQL tables
| Table | One row is | Main columns |
|---|---|---|
| producer_state | a symbol | last_contiguous_id, updated_at |
| gaps | a missing ID range | symbol, from_id, to_id, reason (`startup`, `disconnect`, `skipped`), status, detected_at, repaired_at |
| batches | one attempt at a Spark batch | run_id (new at each start), batch_id, read, inserted, duplicate, rejected, committed_at |
| recon_daily | a symbol and day | official, matched, missing, extra, mismatched, match_rate_pct, full_day |
| recon_exceptions | a trade that didn't match | symbol, trade_date, agg_id, type, details |

### Validation rules
| Reason | Rule |
|---|---|
| invalid_json | Must parse |
| unsupported_version | schema_version is 1 |
| missing_field | Every required field is present, with the right type |
| invalid_price / invalid_quantity | Greater than zero, and fits DECIMAL(20,8) |
| invalid_id_range | first_trade_id is not above last_trade_id |
| invalid_time | Not more than 5 minutes in the future |

## 6. Daily reconciliation

Airflow DAG `reconcile_trades`, one run per UTC day. Airflow is UTC throughout.

1. **wait_for_file:** check until the file is published.
2. **download_and_verify:** compare with the published checksum. Stop if it differs.
3. **reconcile:** full outer join with the ledger on `(symbol, agg_id)`.
4. **publish:** replace that day's results in PostgreSQL, so reruns are safe.
5. **compact:** run `OPTIMIZE` on that closed day only, so it never clashes with live writes.

| Result | Meaning |
|---|---|
| matched | In both, and every compared field agrees |
| missing | In the official file only |
| extra | In the ledger only |
| mismatched | In both, but a field differs |

Compared fields: price, quantity, first and last trade ID, time to the millisecond, and buyer-maker flag.

**Match rate = matched / rows in the official file.** Report it only for days marked `full_day`, when capture ran from 00:00 to 24:00 UTC (05:30 to 05:30 IST). The PC must stay awake throughout.

Never copy missing trades from the official file into the ledger before calculating the match rate. That would make the comparison meaningless.

## 7. Monitoring

| Metric | Type | Shows |
|---|---|---|
| tradeguard_messages_produced_total | counter | Throughput by source |
| tradeguard_reconnects_total | counter | Feed stability |
| tradeguard_open_gaps | gauge | Unrepaired gaps |
| tradeguard_last_message_age_seconds | gauge | A silent feed |
| tradeguard_batch_rows | gauge | Inserted, duplicate, rejected |
| tradeguard_batch_duration_seconds | histogram | Processing time |
| tradeguard_commit_latency_seconds | histogram | Producer to ledger delay |
| tradeguard_consumer_lag | gauge | Kafka backlog |

**Alerts:** no message for 60 seconds, a gap open for 10 minutes, backlog rising for 10 minutes, or a match rate below its target.

Set the match rate target after seeing a few real days.

## 8. Measurement plan

### Rules
- Record the machine, Docker memory, trigger interval and data used.
- Repeat each test and report the median, with all raw results saved in `results/`.
- Benchmarks use `trades.bench` and a separate Delta table, never the real ledger.
- Publish whatever is measured, including gaps that can't be explained.

### Tests
| Result | Method |
|---|---|
| Highest steady speed | Replay a daily file at rising speeds, 5 minutes each. The result is the fastest speed at which Kafka's backlog stays flat. |
| p95 latency | `batches.committed_at - received_at` over at least 100,000 trades, at a stated speed. Report live and replay separately. |
| Crash safety | Run the five crashes below, then count missing and duplicate IDs. |
| Match rate | Reconciliation for at least one full UTC day. |
| Gap repair time | `repaired_at - detected_at` from the `gaps` table. |

Latency starts when the producer receives a trade, so differences between Binance's clock and ours don't affect it. The trigger interval sets a floor on it, so test 1, 5 and 10 seconds.

### Crash tests
| # | Action | During |
|---|---|---|
| 1 | Kill Spark | Normal load |
| 2 | Kill Spark | Highest steady load |
| 3 | Kill the producer for 2 minutes | Live feed |
| 4 | Restart Kafka | Normal load |
| 5 | Cut the producer's network for 2 minutes | Live feed |

**Pass:** zero missing IDs between the first and last captured, zero duplicate `(symbol, agg_id)` keys, and no open gaps.

```sql
-- both numbers must be 0
SELECT count(*) - count(DISTINCT agg_id)                     AS duplicates,
       max(agg_id) - min(agg_id) + 1 - count(DISTINCT agg_id) AS missing
FROM trades WHERE symbol = 'BTCUSDT';
```

## 9. Project structure

```
TradeGuard/
  src/tradeguard/
    config.py           settings from environment variables
    cli.py              tradeguard <command>
    models.py           message format and validation
    producer/           websocket, gap detection, REST repair, Kafka publisher
    streaming/          Spark session, transforms, Delta writer, job
    reconciliation/     official file, compare, publish
    storage/            PostgreSQL access and migrations
    monitoring/         Prometheus metrics
    benchmark/          replay, load test, crash checks
  dags/                 reconcile_trades.py
  docker/               Dockerfiles, Prometheus and Grafana config
  tests/                unit, integration, fixtures
  docs/                 this document, decisions, runbook
  results/              measured outputs
  .github/workflows/    ci.yml
  docker-compose.yml
  pyproject.toml
```

### Commands
| Command | Does |
|---|---|
| `tradeguard migrate` | Create or update the PostgreSQL tables |
| `tradeguard produce` | Start live capture |
| `tradeguard stream` | Start the Spark job |
| `tradeguard reconcile --date 2027-01-02` | Compare one day |
| `tradeguard check` | Count missing and duplicate IDs in the ledger |
| `tradeguard replay --date 2027-01-02 --rate 2000` | Replay a file for load tests |

### Settings
| Variable | Default |
|---|---|
| SYMBOLS | BTCUSDT |
| KAFKA_BOOTSTRAP | kafka:9092 |
| TRIGGER_SECONDS | 5 |
| MAX_OFFSETS_PER_TRIGGER | 50000 |
| DATA_DIR | /data |
| POSTGRES_DSN | none, from `.env`, never committed |

## 10. Running on 8 GB of Docker memory

| Docker Compose profile | Services | Planned limit |
|---|---|---|
| core | Kafka, PostgreSQL, producer | 1.7 GB |
| stream | Spark | 3 GB |
| monitor | Prometheus, Grafana | 0.7 GB |
| batch | Airflow, including the comparison job | 3.5 GB |

Run `core + stream + monitor` day to day (about 5.4 GB). For reconciliation, stop `stream` and `monitor`, then start `batch` (about 5.2 GB). Capture continues, Kafka holds the backlog, and Spark catches up afterwards.

Keep Delta, Kafka and PostgreSQL on Docker volumes, not Windows folders. It is faster and avoids file permission problems.

## 11. Testing

| Level | Covers |
|---|---|
| Unit | Message parsing, validation, gap ranges, time conversion, saved ID logic |
| Spark, local | Dedupe, repeated batches, row accounting, comparison results |
| Integration | Producer to Kafka to Delta using a fake WebSocket and REST server |
| Failure | The five crash tests, run by hand and recorded |

CI never connects to Binance. It uses small recorded or made-up samples, so it is fast and repeatable.

**Tests that matter most:**
- Processing the same batch twice changes nothing.
- The saved ID never moves past an unrepaired gap.
- A changed price in the official file is reported as `mismatched`.
- Milliseconds and microseconds for the same trade compare as equal.

## 12. Build plan

### Step 0: feasibility test
| Check | Pass |
|---|---|
| Live feed works on this network | Trades arrive |
| 10-minute capture | IDs have no gaps |
| REST from a saved ID | Returns that ID first |
| Next-day file | Captured trades are present and equal |

If live IDs have gaps, check whether REST returns them before changing the design. If REST can't start from an ID, repair short gaps from recent trades and longer ones from the daily file, and mark those trades clearly.

### Pull requests
| PR | Adds | Done when |
|---|---|---|
| 1 | Skeleton, settings, CI, Kafka and PostgreSQL in Docker | CI passes, and a test message goes through Kafka |
| 2 | Message format, live producer | Valid trades arrive in `trades.raw` |
| 3 | Saved ID, gap detection, REST repair | A forced disconnect leaves no missing IDs |
| 4 | Spark job, Delta ledger, rejected messages | Replaying data adds no rows |
| 5 | Official file, comparison, Airflow | One full day is compared |
| 6 | Metrics, dashboards, alerts | Speed, delay and backlog are visible live |
| 7 | Replay, load test, crash tests, README | Every result is measured and saved |

Keep each PR small, with several focused commits and passing CI. Merge with a merge commit.

## 13. Main decisions

| Decision | Alternative | Reason |
|---|---|---|
| Aggregate trades | Raw trades | Can be refetched by ID without a key |
| MERGE by ID | Spark's streaming dedupe | Works however late a repeat arrives, with no growing state |
| JSON messages | Avro with a schema registry | Less memory and setup. Avro is a later step |
| One Kafka broker | Three brokers | Fits in 8 GB. Doesn't survive losing the disk |
| Saved ID in PostgreSQL | Reading it back from Kafka | Simple and easy to inspect |
| Spark local mode | A cluster | The volume fits on one machine |

## 14. Risks and limits

| Risk | Response |
|---|---|
| MERGE slows as a day's data grows | Watch batch time, tune file sizes, compact closed days |
| PC sleeps or restarts | Turn off sleep. Mark the day as not full if capture was interrupted for long |
| Rate limits during repair | Respect HTTP 429 and wait before retrying |
| Official file disagrees with the live feed | Record it as an exception and investigate |
| Disk fills | Kafka retention, and clean benchmark data after each run |

**Limits to state openly:** one machine, one broker, one or two symbols. The official file comes from the same exchange, so a match proves complete and accurate capture, not that the exchange's data is right.

## 15. Possible extensions
- Avro with a schema registry
- More symbols
- Kinesis or MSK with S3 on AWS, with measured cost
- Flink version, compared on latency

## 16. Glossary
| Term | Meaning |
|---|---|
| Aggregate trade | Fills from one order at one price, combined |
| Checkpoint | Spark's record of what it has processed |
| Consumer lag | Messages waiting in Kafka |
| Dead-letter queue (DLQ) | Where rejected messages go |
| Idempotent | Safe to repeat without changing the result |
| p95 latency | 95% of trades are faster than this |
| Reconciliation | Comparing two records of the same events |

## 17. References
- [Market data only URLs](https://developers.binance.com/en/docs/products/spot/faqs/market_data_only)
- [Binance public data files](https://github.com/binance/binance-public-data/)
- [WebSocket streams](https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams)

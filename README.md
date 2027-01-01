# TradeGuard

Captures a live market trade feed, stores each trade exactly once, and checks the
result the next day against the exchange's own published records. It reads public
data only and never places orders.

**Status:** early build. The design is in [docs/TradeGuard-Documentation.md](docs/TradeGuard-Documentation.md).

## Local setup

Needs Python 3.11+ and Docker with Compose. In PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
Copy-Item .env.example .env   # then set the password in both places

docker compose --profile core --profile stream up -d --build
```

This starts Kafka and PostgreSQL, creates the topics and tables, captures live trades, and
stores them in the Delta ledger with Spark. The first build downloads Spark, so it takes
several minutes. Spark is limited to 3 GB of memory.

## See it working

```powershell
docker compose logs -f producer   # a running count every 30 seconds
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic trades.raw --max-messages 5
```

To count the trades in the ledger, and any duplicate or missing ones:

```powershell
docker compose --profile core --profile stream run --rm --no-deps stream check
```

Trades missed while the producer is down or disconnected are fetched again over REST.
To see the saved position and every gap found so far:

```powershell
docker compose exec postgres psql -U tradeguard -c "SELECT * FROM producer_state" -c "SELECT * FROM gaps ORDER BY gap_id DESC LIMIT 10"
```

## Checks

```powershell
ruff check .; ruff format --check .; mypy
pytest -m "not integration"   # no services needed
pytest -m integration         # needs the services above
```

Spark needs Java, so its tests run in a container and `pytest` skips them elsewhere:

```powershell
docker compose --profile test build stream-test
docker compose --profile test run --rm stream-test
```

Stop the services with `docker compose --profile core --profile stream down`. Data stays in Docker
volumes; adding `-v` deletes it.

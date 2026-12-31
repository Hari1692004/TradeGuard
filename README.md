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

docker compose --profile core up -d --wait kafka postgres
docker compose --profile core run --rm kafka-topics
```

## Checks

```powershell
ruff check .; ruff format --check .; mypy
pytest -m "not integration"   # no services needed
pytest -m integration         # needs the services above
```

Stop the services with `docker compose --profile core down`. Data stays in Docker
volumes; adding `-v` deletes it.

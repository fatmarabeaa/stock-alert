# Stock Alert System

    cp .env.example .env
    docker compose up -d                          # SQL Server + Redis
    ./setup.sh                                    # once, then commit
    docker compose --profile app up -d --build    # all services

## Benchmarks
| Test | Before | After |
|---|---|---|
| p99 latency, 100k alerts on one symbol | | |
| Engine CPU | | |

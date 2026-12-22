# Examples

Runnable examples demonstrating Arrow Flight client usage.

## Prerequisites

Examples require a running Arrow Flight or Flight SQL server. Their defaults fit the one the
integration tests use, a [sagitta](https://github.com/qualithm/sagitta-rs) server with its test
fixtures:

```bash
docker compose -f docker-compose.test.yaml up -d
```

An example exits 1 when any of its calls fails.

## Environment Variables

| Variable              | Default     | Description                         |
| --------------------- | ----------- | ----------------------------------- |
| `FLIGHT_HOST`         | `localhost` | Server host                         |
| `FLIGHT_PORT`         | `50051`     | Server port                         |
| `FLIGHT_TLS`          | `false`     | Enable TLS                          |
| `FLIGHT_BEARER_TOKEN` | —           | Bearer token to sign in with        |
| `FLIGHT_USERNAME`     | `admin`     | User to sign in as, without a token |
| `FLIGHT_PASSWORD`     | `admin123`  | That user's password                |

## Running Examples

```bash
bun run examples/flight-client.ts
bun run examples/flight-sql-client.ts
```

## Example Files

| File                                         | Description                                      |
| -------------------------------------------- | ------------------------------------------------ |
| [flight-client.ts](flight-client.ts)         | FlightClient: list flights, doGet, doPut         |
| [flight-sql-client.ts](flight-sql-client.ts) | FlightSqlClient: queries, transactions, metadata |

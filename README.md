# Findline

<p align="center">
  <img src="logo.jpeg" alt="Findline" width="256">
</p>

Findline ingests and searches audit and operational events in Elasticsearch (`findline-events-<logical_index_id>`). PostgreSQL (`findline_auth`) stores ACL grants only, never event bodies.

Every `/v1` and `/api/v1` request authenticates `X-Findline-Subject-ID` against PostgreSQL before touching Elasticsearch. Search intersects active grants into `bool.filter`; PostgreSQL failures fail closed with `503`.

## Run

Requires Go 1.27.5 (`GOEXPERIMENT=runtimesecret`), PostgreSQL 16+, and Elasticsearch 9.5+.

```bash
export FINDLINE_PG_DSN="postgres://localhost:5432/findline?sslmode=disable"
export FINDLINE_ES_URL="http://localhost:9200"
export FINDLINE_CURSOR_HMAC_SECRET="$(openssl rand -hex 32)"

GOEXPERIMENT=runtimesecret go build -trimpath -o findline-server ./cmd/findline-server
./findline-server
```

Listens on `:10079`. Container build and local `kind` deployment:

```bash
docker build -t findline-api:local -f deploy/Dockerfile .
./scripts/kind-deploy.sh --recreate
```

## Verify

Run the full local quality gate (`deps:check`, `fmt:check`, `vet`, `lint`, `deadcode`, `vuln`, and `test` with `GOEXPERIMENT=runtimesecret`):

```bash
task check
```

## HTTP API

| Method   | Path               | Purpose                                                      |
| -------- | ------------------ | ------------------------------------------------------------ |
| `POST`   | `/v1/events`       | Index one event (`201`)                                      |
| `POST`   | `/v1/events/batch` | Index NDJSON or JSON array batch (`200`)                     |
| `POST`   | `/v1/search`       | Search events, facets, timeline, signed cursor (`200`)       |
| `DELETE` | `/v1/search/pit`   | Close PIT via `?cursor_token=<token>` (`200`)                |
| `GET`    | `/readyz`          | PostgreSQL and Elasticsearch readiness check (`200` / `503`) |

```http
POST /v1/search
X-Findline-Subject-ID: sub-audit-reader
Content-Type: application/json

{
  "query": "permission denied",
  "facets": ["service", "severity"],
  "pagination": { "size": 25 }
}
```

Contract: [`api/openapi.yaml`](api/openapi.yaml).

## Flow

```mermaid
flowchart LR
  Client["Client / Gateway"] -->|"HTTP + X-Findline-Subject-ID"| API["findline-server :10079"]
  API -->|"ACL / ingest check"| PG[("PostgreSQL")]
  API -->|"bulk / bool.filter + PIT"| ES[("Elasticsearch")]
```

## License

[MIT](LICENSE)

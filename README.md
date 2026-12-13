# QualityLink Data Aggregator

A data integration platform that discovers, transforms, and indexes data on learning opportunities (courses, programmes, micro-credentials) from European higher education institutions. The registry of providers is seeded from DEQAR; each provider's data sources are discovered via DNS TXT records and `.well-known` manifest URLs, then fetched and projected into an RDF triplestore (Jena Fuseki) and a search index (Meilisearch).

This software implements the [technical specifications](https://quality-link.eu/technical-specs/) developed as part of the [QualityLink project](https://quality-link.eu/) as a pilot version and technology demonstrator.

The aggregator supports the [.well-known](https://specs.quality-link.eu/discovery.html#discovery-well-known) and the [DNS TXT record](https://specs.quality-link.eu/discovery.html#discovery-dns) discovery methods.

The following data sources are supported:

| Data source type | Supported versions |
|:-----------------|:-------------------|
| [ELM](https://europa.eu/europass/elm-browser/index.html) | v3 |
| [OOAPI](https://openonderwijsapi.nl/#/) | v5 & v6 |
| [Edu-API](https://www.1edtech.org/standards/edu-api) | v1 |
| [OCCAPI](https://occapi.uni-foundation.eu/specification/v2) | *work in progress* |
| [MOOChub](https://github.com/MOOChub/schema) | v3 & v4 |

The aggregator currently supports the following access control methods:

| Method  | Status | Notes |
|:--------|:-------|:------|
| [IP address](https://specs.quality-link.eu/data_exchange.html#access-control-ip) | supported | aggregator runs on IP 63.179.152.42 |
| [HTTP request header](https://specs.quality-link.eu/data_exchange.html#access-control-header) | supported | encrypted secret in manifest file |
| [OAuth 2.0](https://specs.quality-link.eu/data_exchange.html#access-control-oauth) | supported | client secret: out of band or encrypted in manifest file |
| [HTTP Signature](https://specs.quality-link.eu/data_exchange.html#access-control-http-sig) | on hold | |

The deployment of the pilot version for the project can be found at:

- Aggregator dashboard: <https://dashboard.app.quality-link.eu/>
- Course catalogue: <https://courses.app.quality-link.eu/> (repository see [Knowledge-Innovation-Centre/course-catalogue](https://github.com/Knowledge-Innovation-Centre/course-catalogue))

Funded by the European Union. Views and opinions expressed are however those of the authors only and do not necessarily reflect those of the European Union or Erasmus+ National Agency for Higher Education (German Academic Exchange Service). Neither the European Union nor the granting authority can be held responsible for them.

![Co-founded by the European Union](eu-co-funded.png)

## Table of Contents
- [Overview](#overview)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Services](#services)
- [API Reference](#api-reference)
- [Admin CLI](#admin-cli)
- [Data Pipeline](#data-pipeline)
- [Development](#development)
- [License](#license)

## Overview

QL-Pipeline provides:
- **Provider registry** seeded from the DEQAR API and stored in PostgreSQL
- **Discovery of data source** manifests via DNS TXT records and `.well-known` URLs
- **ETL pipeline** (bronze → silver → gold) running in-process in the backend, with optional AI enrichment in silver (Skilldata `analyze_course` API) to back-fill learning outcomes, ESCO skill matches, ISCED-F and language
- **RDF storage** in Jena Fuseki with four named graphs (courses, reference, vocabulary, stats)
- **EHESO indicators** — student-to-staff ratios per institution and per ISCED-F broad field, resolved onto each course in gold
- **Full-text search** via Meilisearch
- **Data lake** in RustFS (S3-compatible) for raw source snapshots
- **Signing keypair** served publicly so providers can verify QL-signed payloads

## Architecture

Five Docker services orchestrated via `docker-compose.yml`, designed for [Coolify](https://coolify.io/) deployment (no ports exposed by default). Meilisearch is expected to run externally in production; use `docker-compose.override.yml` to run it localliy (see [Development](#development) below).

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Frontend (React + Vite)                     │
│                              Dashboard UI                           │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────┐
│                      Backend (FastAPI + Typer CLI)                  │
│              REST API + in-process ETL (bronze → silver → gold)     │
└─────────────────────────────────────────────────────────────────────┘
        │                 │                │                 │
        ▼                 ▼                ▼                 ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│  PostgreSQL  │  │    RustFS    │  │ Jena Fuseki  │  │ Meilisearch  │
│   Registry   │  │  Data Lake   │  │  Triplestore │  │   (external) │
│  + advisory  │  │  (raw files) │  │  3 named     │  │  full-text   │
│    locks     │  │              │  │  graphs      │  │  index       │
└──────────────┘  └──────────────┘  └──────────────┘  └──────────────┘
```

The ETL runs as a FastAPI `BackgroundTask` (or synchronously via the CLI) — there is no separate worker service currently. For periodic runs in production (discover manifests, refetch data sources, etc.), a suitable scheduler will be added.

### Directory Structure

```
quality-link-infra/
├── 02_backend/             # FastAPI app + Typer admin CLI
│   ├── docker-entrypoint.sh  # Runs DB migrations, then the app
│   ├── app/
│   │   ├── alembic.ini
│   │   ├── migrations/     # Alembic DB migrations (versions/NNNN_*.py)
│   │   ├── main.py         # App factory, mounts routers + /api/v1 sub-app
│   │   ├── cli.py          # Typer entry point; assembles groups from cli/
│   │   ├── cli/            # Per-group command modules (provider, vocabulary, course)
│   │   ├── config.py
│   │   ├── database.py
│   │   ├── dependencies.py
│   │   ├── routers/        # HTTP adapters (thin)
│   │   ├── services/       # Business logic
│   │   │   └── course_fetch/
│   │   │       ├── bronze.py       # Raw → RustFS
│   │   │       ├── silver.py       # RustFS → RDF → Fuseki
│   │   │       ├── gold.py         # Fuseki → JSON-LD → Meilisearch
│   │   │       └── source_types/   # elm, ooapi, eduapi, moochub adapters
│   │   └── schema/frame.json       # JSON-LD frame
│   ├── requirements.in     # Source dependencies
│   └── requirements.txt    # Pinned (compiled from .in)
├── 03_frontend/            # React 18 + TypeScript + Vite + Tailwind
├── docker-compose.yml
├── docker-compose.override.yml   # Local dev overrides (ports, Meili)
├── .example.env
├── CLAUDE.md
└── README.md
```

## Quick Start

1. **Clone the repository**
   ```bash
   git clone https://github.com/Knowledge-Innovation-Centre/quality-link-infra.git
   cd quality-link-infra
   ```

2. **Create environment file**
   ```bash
   cp .example.env .env
   ```

3. **Configure credentials** — at minimum set `POSTGRES_PASSWORD`, `MINIO_ROOT_PASSWORD`, `FUSEKI_ADMIN_PASSWORD`, `MEILISEARCH_URL`, `MEILISEARCH_API_KEY`, `VITE_API_URL`, `VITE_RECAPTCHA_SITE_KEY`. See [Configuration](#configuration).

4. **Start the stack**
   ```bash
   docker-compose up -d
   ```

5. **Verify**
   ```bash
   docker-compose ps
   docker-compose logs -f backend
   ```

Ports are not exposed by default. For local development with exposed ports and a local Meilisearch, see [Development](#development).

## Configuration

All configuration flows via environment variables. See `.example.env` for the full template and `02_backend/app/config.py` for optional overrides.

**Required**
```bash
POSTGRES_PASSWORD=<secure_password>
MINIO_ROOT_PASSWORD=<secure_password>
FUSEKI_ADMIN_PASSWORD=<secure_password>
MEILISEARCH_URL=<meilisearch URL>
MEILISEARCH_API_KEY=<meilisearch master/admin key>
VITE_API_URL=<backend external URL>
VITE_RECAPTCHA_SITE_KEY=<reCAPTCHA site key> # either
VITE_RECAPTCHA_ENABLED=false # or
```

**Optional** (defaults shown)
```bash
MINIO_BUCKET_NAME=quality-link-storage
FUSEKI_DATASET_NAME=qualitylink
MEILISEARCH_INDEX=ql_courses
DEQAR_API_URL=https://backend.testzone.eqar.eu/connectapi/v1/providers/

# Skilldata API (silver-stage AI enrichment) — disabled unless SKILLDATA_API_URL is set
SKILLDATA_API_URL=
SKILLDATA_API_KEY=                 # optional; sent as the Kic-Api-Header when present
SKILLDATA_API_TIMEOUT=60
SKILLDATA_SKILL_LIMIT=5
SKILLDATA_MAX_DISTANCE=0.3
```

The backend also accepts overrides for the three Fuseki graph IRIs and the default controlled-vocabulary scheme URIs; see `02_backend/app/config.py`.

### Database Schema

The schema is managed with [Alembic](https://alembic.sqlalchemy.org/) migrations in `02_backend/app/migrations/versions/`. The backend container runs `alembic upgrade head` on every start, before the API comes up, so deploys migrate the database automatically. The upgrade runs in a single transaction: if a migration fails, nothing is applied and the backend container exits (and stays unhealthy) instead of serving on a half-migrated schema.

**Upgrading a deployment created with the old `00_postgres/*.sql` files:** nothing to do by hand. The first migration (`0001_baseline`) is idempotent and brings such a database to the current schema — including any of the old `0N_*.sql` files that were never applied — and then records it in `alembic_version`.

**Adding a migration:**
```bash
cd 02_backend/app
alembic revision -m "add foo column" --rev-id 0002   # sequential ids
# edit migrations/versions/0002_add_foo_column.py: op.execute("ALTER TABLE ...")
alembic upgrade head                                 # against your local DB
```
Migrations are raw SQL (the backend uses no ORM models, so there is no autogenerate). Never edit a migration that has been deployed — add a new one.

Tables:

- `provider` — institution registry (DEQAR / ETER / SCHAC identifiers; manifest probe log in `manifest_json`)
- `source_version` — a dated snapshot of a provider's manifest (`version_date` + `version_id`)
- `source` — individual data source within a version (type, path, last fetch state)
- `transaction` — processing log, unique per (provider, version, date)
- `ql_cred` — QL signing keypair; the active entry is served by `/api/v1/public-key`
- `provider_oauth_cred` — out-of-band OAuth 2.0 client credentials per provider + token endpoint
- `provider_manifest_location` — locally configured manifest locations (domains / URLs), probed before DEQAR-derived ones

## Services

### Backend (FastAPI)
Hosts both the REST API and the in-process ETL pipeline. Key modules:
- `routers/` — thin HTTP adapters (`health`, `providers`, `manifest`, `datalake`, `credentials`, `search`)
- `services/` — business logic (`manifest`, `providers`, `deqar`, `datalake`, `course_fetch/*`, `fuseki`, `keys`, `locks`, `vocabulary`, `search`)
- `cli.py` — Typer admin CLI (see [Admin CLI](#admin-cli))

A separate public sub-app is mounted at `/api/v1` with wildcard CORS, hosting the routes that are meant to be reachable from any origin: the public key (fetched by provider domains) and the read-only Meilisearch search proxy. The main app's CORS middleware (`ScopedCORSMiddleware`) deliberately skips `/api/v1/*` so those preflights are answered by the sub-app's wildcard policy instead of being rejected as foreign origins.

### PostgreSQL
Operational database, using the stock `postgres:18-alpine` image; the schema is applied by the backend's migrations (see [Database Schema](#database-schema)). Concurrency control (e.g. preventing overlapping manifest pulls for the same provider) uses session-scoped advisory locks via `pg_try_advisory_lock(ns, hashtext(key))`.

### RustFS
S3-compatible object store holding the data lake (it replaced MinIO, whose community edition is no longer maintained). The backend talks to it through the `minio` Python SDK over plain S3, so the connection settings keep their `MINIO_*` names. The web console listens on port 9001 at `/rustfs/console/`.

Raw source snapshots are organised as:

```
{bucket}/
└── courses/
    └── {provider_uuid}/
        └── {source_version_uuid}/
            └── {source_uuid}/
                └── {YYYY-MM-DD}/
                    ├── {timestamp}.{ext}        # raw source snapshot
                    └── {timestamp}_log.txt      # run log for that snapshot
```

Per-run metadata (status, bronze file path, log file path, error message, …) lives in the `transaction` table; the data-lake layout no longer duplicates a `source_manifest.json`.

**Upgrading an existing deployment that still has its data in MinIO?** Follow [docs/migrating-from-minio.md](docs/migrating-from-minio.md). Until that's done, the `minio` service and `minio_data` volume stay in `docker-compose.yml`.

### Apache Jena Fuseki
Triplestore with TDB2 backend, using four named graphs:
- **courses** — provider-ingested course data
- **reference** — DEQAR-sourced provider registry
- **vocabulary** — EU controlled vocabularies (ISCED-F, EQF levels, languages, …)
- **stats** — externally-sourced indicators about institutions, currently EHESO/ETER
  student-to-staff ratios. Kept out of `reference` so registry refreshes and
  indicator refreshes cannot overwrite one another.

### EHESO indicators

Indicators are retrieved from the European Higher Education Sector Observatory (EHESO, previously ETER),
a public Europe-wide data source that includes [institution-level micro-data](https://national-policies.eacea.ec.europa.eu/eheso/micro-data-access).

`python cli.py eter fetch --year YYYY` pulls student and academic-staff counts
from the [EHESO micro-data API](https://eter-project.com/data/technical-documentation/general-api-information/)
(open data, no credentials), caches the raw payload in RustFS, derives
student-to-staff ratios, and writes them to the stats graph. It is **manual** —
nothing schedules it — and each run covers one reference year, with later years
winning at resolve time.

There is deliberately no database table: the RustFS cache holds the untransformed
payload (so a re-derive after a formula change never re-hits the API) and Fuseki
holds the derived ratios (so what you can query is exactly what serves the
pipeline). Use `eter show <provider>` to inspect what is stored.

Ratios reach Meilisearch through the gold stage, which picks the closest match
per course — the ISCED-F broad-field ratio when the course has one EHESO covers
(averaged across fields when the course spans several), otherwise the
institution-wide figure. So after a fetch, run `course reindex --all` (or pass
`--reindex`) to push the new values into the index.

Note that EHESO allocates students by programme field but staff by the staff
member's own field, so the two breakdowns disagree wherever one department
teaches another's students. Field-level ratios are therefore dropped when an
institution's staff breakdown covers less than 80% of its academic headcount, or
when a field ratio departs from that institution's overall ratio by more than a
factor of 5. `eter fetch` reports both counts. Institution-wide ratios are never
filtered — they are a faithful division of two reported totals, and the extremes
are real (a mega open university genuinely runs at four figures per staff
member).

### Meilisearch
Full-text search index over the framed JSON-LD course documents. Expected to run externally in production; run it locally via `docker-compose.override.yml`.

The Meilisearch index is used by the public-facing [course catalogue](https://github.com/Knowledge-Innovation-Centre/course-catalogue).

## API Reference

### Health
```
GET  /
GET  /health/database
```

### Providers
```
GET  /get_all_providers?search_provider=…&with_data=false&page=1&page_size=10
GET  /get_provider?provider_uuid={uuid}
```

### Manifest discovery
```
POST /pull_manifest_v2?provider_uuid={uuid}
```
Runs DNS TXT + `.well-known` probes, validates the JSON/YAML manifest, and upserts `source_version` + `source` rows. Returns 423 if another pull is in-flight for the same provider.

### Data lake
```
GET  /list_datalake_dates?provider_uuid=…&source_version_uuid=…&source_uuid=…
GET  /list_datalake_files_v2?provider_uuid=…&source_version_uuid=…&source_uuid=…&date=YYYY-MM-DD
GET  /download_datalake_file?file_path=…&preview=false
POST /queue_provider_data?provider_uuid=…&source_version_uuid=…&source_uuid=…
```
`queue_provider_data` validates the request and schedules the bronze → silver → gold pipeline as a FastAPI `BackgroundTask`. Returns 423 if a manifest pull is in-flight, or 410 if the caller is holding an outdated `source_version_uuid`.

### Credentials (public sub-app at `/api/v1`)
```
GET  /api/v1/public-key        # JSON with PEM + timestamps
GET  /api/v1/public-key/pem    # PEM as text/plain
```
Wildcard CORS — any provider domain can fetch the active signing key.

### Search (public sub-app at `/api/v1`)
```
POST /api/v1/search            # Meilisearch search body, e.g. {"q": "data science", "limit": 20}
GET  /api/v1/search?q=…        # same, using Meilisearch's query-string form
```
A read-only proxy to the search endpoint of the configured index (`MEILISEARCH_INDEX`). Meilisearch
exposes no ports in production, so this is how public clients — such as the
[course catalogue](https://github.com/Knowledge-Innovation-Centre/course-catalogue) — reach the
index. Request parameters and Meilisearch's response (including its error bodies) are passed
through, except that `limit` / `hitsPerPage` are capped at `SEARCH_MAX_LIMIT` (default 100).

The proxy authenticates with `MEILISEARCH_SEARCH_KEY`, which must be a **search-only** key scoped
to the index (see `.example.env` for the `curl` that mints one). It never falls back to the master
key `MEILISEARCH_API_KEY`: while the search key is unset the endpoint returns 503. There is no
rate limiting in the app — apply it at the reverse proxy.

## Admin CLI

The Typer CLI is the preferred way to drive provider operations manually (runs in-process, so no HTTP/BackgroundTask round-trip).

### Vocabularies

```bash
docker-compose run --rm backend python cli.py vocabulary fetch                           # fetch DEFAULT_VOCABULARIES from EU controlled vocabularies
```

### Providers

```bash
docker-compose run --rm backend python cli.py provider refresh				 # pull registry from DEQAR
docker-compose run --rm backend python cli.py provider list [SEARCH] [--with-data]       # list/search providers
docker-compose run --rm backend python cli.py provider manifest <UUID|ETER_ID|DEQAR_ID>  # run DNS + .well-known manifest discovery
docker-compose run --rm backend python cli.py provider sources  <UUID|ETER_ID|DEQAR_ID>  # show manifest and latest version's sources
docker-compose run --rm backend python cli.py provider fetch    <UUID|ETER_ID|DEQAR_ID>  # trigger data source ftech (bronze→silver→gold)
docker-compose run --rm backend python cli.py provider location add    <UUID|ETER_ID|DEQAR_ID> <DOMAIN|URL> [--note TEXT] [--pull]
docker-compose run --rm backend python cli.py provider location list   [<UUID|ETER_ID|DEQAR_ID>]
docker-compose run --rm backend python cli.py provider location remove <UUID|ETER_ID|DEQAR_ID> <DOMAIN|URL>
```

Manifest discovery normally probes the SCHAC code and website from DEQAR. `provider location`
keeps extra manifest locations locally (table `provider_manifest_location`). They are probed
**before** the DEQAR-derived ones and are not touched by `provider refresh`. A location is a
bare domain (probed via DNS TXT + `.well-known`) or a full `http(s)://` manifest URL (fetched
directly). Discovery stops at the first hit, so a working override wins. If the override fails,
discovery falls back to the DEQAR probes. `--pull` runs discovery straight after adding.

### Courses

```bash
python cli.py course list  <UUID|ETER_ID|DEQAR_ID>                                       # list courses from Fuseki
python cli.py course frame <URI|UUID>                                                    # get framed JSON-LD for a single course
python cli.py course purge [<URI|UUID>] [--provider <UUID|ETER_ID|DEQAR_ID>] [--all]     # delete courses from Fuseki + Meilisearch
```

`course purge` deletes each course's triples (the specification, its learning
opportunity instances, their blank nodes and the `urn:uuid:` alias) from the Fuseki
courses graph and the framed documents from the Meilisearch index. Bronze files in
RustFS and the Postgres source/transaction state are left alone, so `course silver`
re-creates the courses from the last download. Use `--dry-run` to list the targets
first; `--all` drops the whole courses graph and empties the index.

Provider identifiers accept a UUID, ETER id, or DEQAR id — they're resolved via `services.providers.resolve_provider_uuid`.

## Data Pipeline

`run_course_fetch(provider, version, source, path)` is called by both the HTTP `queue_provider_data` endpoint (via a `BackgroundTask`) and the `provider fetch` CLI command. It opens its own `SessionLocal` and runs three stages:

1. **Bronze** — fetch raw data from the provider source, convert to RDF (ELM), write to RustFS at `courses/{provider_uuid}/{source_version_uuid}/{source_uuid}/{YYYY-MM-DD}/...`
2. **Silver** — validate and enrich RDF data, upload to Fuseki's courses graph
3. **Gold** — SPARQL → JSON-LD frame (`schema/frame.json`) → flat docs → Meilisearch index

Per-source-type adapters live in `services/course_fetch/source_types/` (`elm`, `ooapi`, `eduapi`, `moochub`). Each run is logged in the `transaction` table (unique per provider+version+date).

### Manifest Discovery Flow

```
                 Provider metadata (DEQAR)
                            │
                            ▼
          Extract SCHAC identifier + website_link
                            │
                            ▼
          Build probe list (up to 6, tried in order):
            · SCHAC domain           × {DNS, .well-known}
            · website domain         × {DNS, .well-known}
            · website w/o "www."     × {DNS, .well-known}
                            │
              For each (domain, type) probe:
            ┌───────────────┴────────────────┐
            ▼                                ▼
   ┌──────────────────┐        ┌──────────────────────────────┐
   │ DNS TXT lookup   │        │ Try in order:                │
   │ for m=<URL>      │        │  /.well-known/               │
   │                  │        │    quality-link-manifest     │
   │ → URL from the   │        │    …-manifest.json           │
   │   TXT record     │        │    …-manifest.yaml           │
   └──────────────────┘        └──────────────────────────────┘
            │                                │
            └───────────────┬────────────────┘
                            ▼
               Fetch + parse as JSON / YAML
         Stop at first manifest containing "sources"
                            │
                            ▼
         If sources differ from latest source_version:
          insert new source_version + source rows
                            │
                            ▼
    Record every probe outcome in provider.manifest_json;
           update provider.last_manifest_pull
```

## Development

### Local Docker (with exposed ports and a local Meilisearch)

Create a `docker-compose.override.yml` alongside `docker-compose.yml`:

```yaml
services:

  # production setup has no Meilisearch service, as it runs separately
  meili:
    image: getmeili/meilisearch:v1.29
    ports:
      - "7700:7700"
    volumes:
      - meili_data:/meili_data
    environment:
      MEILI_MASTER_KEY: ${MEILISEARCH_API_KEY}

  frontend:
    ports:
      - "3000:3000"

  postgres:
    ports:
      - "5432:5432"

  rustfs:
    ports:
      - "9001:9001"   # console at http://localhost:9001/rustfs/console/

  backend:
    volumes:
      - ./02_backend/app:/app:ro
    command: ["uvicorn", "main:app", "--reload", "--host", "0.0.0.0", "--port", "8000"]
    ports:
      - "8000:8000"
    depends_on:
      - meili

  fuseki:
    ports:
      - "3030:3030"

volumes:
  meili_data:
```

### Backend (no containers)
```bash
cd 02_backend
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
(cd app && alembic upgrade head)   # apply DB migrations
uvicorn app.main:app --reload
```

`requirements.txt` is compiled from `requirements.in` — edit the `.in` file and re-pin when changing dependencies.

### Frontend
```bash
cd 03_frontend
npm install
npm run dev     # Vite dev server; proxies /api to VITE_API_URL
npm run build   # tsc && vite build
npm run lint
```

### Adding Python dependencies
Edit `02_backend/requirements.in`, re-pin to `requirements.txt`, then:
```bash
docker-compose build backend && docker-compose up -d backend
```

### Logs
```bash
docker-compose logs -f              # all services
docker-compose logs -f backend      # specific service
```

## Volumes

| Volume          | Purpose                   |
|-----------------|---------------------------|
| postgres_data   | PostgreSQL database files |
| rustfs_data     | Object storage data       |
| minio_data      | Legacy MinIO data (remove after migration) |
| fuseki_data     | Fuseki triplestore        |
| meili_data      | Meilisearch (local dev)   |

## Stopping Services

```bash
docker-compose down        # stop all services
docker-compose down -v     # stop and remove volumes (WARNING: deletes all data)
```

## Troubleshooting

### Port conflicts (local dev)
```bash
lsof -i :5432   # PostgreSQL
lsof -i :8000   # Backend
lsof -i :3030   # Fuseki
lsof -i :7700   # Meilisearch
```

### Database not ready
Wait for `database system is ready to accept connections` in:
```bash
docker-compose logs postgres
```

### Object store access denied
Verify the backend's credentials work against RustFS:
```bash
docker-compose exec rustfs sh -c 'rc alias set local http://localhost:9000 admin "$RUSTFS_SECRET_KEY" && rc bucket list local'
```

### Stuck provider lock
Advisory locks are session-scoped, so connection death releases them automatically. If the backend dies mid-pull, the lock is already gone. If you need to inspect held locks:
```sql
SELECT * FROM pg_locks WHERE locktype='advisory';
```

## Security Considerations

- Change all default passwords in `.env` before deployment.
- The main app's CORS is restricted to the configured frontend origin; the `/api/v1` sub-app uses wildcard CORS — only intentionally public, unauthenticated, read-only routes belong there.
- Place services behind a reverse proxy (Caddy, nginx, Coolify) for TLS termination, and rate-limit `/api/v1/search` there — the app itself does not.
- Do not expose the RustFS console publicly in production.
- Keep the Meilisearch keys separate: `MEILISEARCH_SEARCH_KEY` (search action only, index-scoped) is what the public proxy sends; `MEILISEARCH_API_KEY` needs index/write permissions and must stay server-side.

## Branching

- `main` — production (PR target)
- `development` — active development

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/new-feature`)
3. Commit changes
4. Push to branch and open a Pull Request against `main`

## License

Licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for details.

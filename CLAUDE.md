# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Quality Link Pipeline (QL-Pipeline) — a data integration platform that discovers, transforms, and indexes data on learning opportunities (courses, programmes, micro-credentials) from European higher education institutions.

The registry of providers is seeded from DEQAR. Each provider's data sources are discovered via DNS TXT records and `.well-known` manifest URLs, then fetched and projected into RDF (Jena Fuseki) and a search index (Meilisearch).

## Architecture

Five Docker services orchestrated via `docker-compose.yml`, designed for Coolify deployment (no ports exposed by default):

- **Frontend** (`03_frontend/`) — React 18 + TypeScript + Vite + Tailwind dashboard
- **Backend** (`02_backend/`) — FastAPI REST API + Typer admin CLI; hosts the ETL pipeline in-process
- **PostgreSQL** — operational database (stock `postgres:18-alpine` image); schema managed by Alembic migrations in `02_backend/app/migrations/`, applied by the backend on start
- **RustFS** — S3-compatible data lake. It replaced MinIO, but the backend still talks to it via the `minio` Python SDK, and the connection env vars keep their `MINIO_*` names. A legacy `minio` service and `minio_data` volume remain in compose only until the bucket has been mirrored over (`docs/migrating-from-minio.md`); then delete both.
- **Jena Fuseki** — RDF triplestore (four named graphs: courses, reference, vocabulary, stats)

Meilisearch is expected to run externally in production; add it via `docker-compose.override.yml` for local dev (see README). There is no longer a separate MageAI or Dragonfly/Redis service — ETL runs in-process in the backend, and per-provider concurrency is guarded by Postgres advisory locks.

### Backend structure (`02_backend/app/`)

The backend is modular, not a single-file app. Layout:

- `main.py` — FastAPI app factory. Mounts `routers/` and a separate public sub-app at `/api/v1` with wildcard CORS for the `credentials` router (so provider domains can fetch the QL public key), the `search` router (public read-only Meilisearch proxy) and the `edc` router (EDC issuer upload templates).
- `cli.py` — Typer CLI entry point; assembles the groups defined under `cli/` (`provider`, `vocabulary`, `course`).
- `cli/` — per-group command modules: `providers.py` (list / manifest / sources / refresh / oauth / location), `vocabulary.py` (fetch), `courses.py` (list / frame / fetch / silver / reindex / purge / edc — the course-pipeline ops), `eter.py` (fetch / show — ETER indicators).
- `config.py` — env-var loading (DB, S3 object store, Fuseki, Meilisearch, DEQAR, default vocabularies, graph IRIs).
- `database.py` — SQLAlchemy engine + `SessionLocal`. Use `get_db` (FastAPI dep) in routers; open `SessionLocal()` directly in CLI commands and background tasks.
- `routers/` — HTTP adapters only; delegate to services.
- `services/` — business logic:
  - `manifest.py` — DNS/`.well-known` discovery (plus local overrides from `provider_manifest_location`), validates manifest JSON/YAML, upserts `source_version` + `source` rows.
  - `providers.py` — provider list/detail + `resolve_provider_uuid` (accepts UUID, ETER id, DEQAR id).
  - `deqar.py` — refresh provider registry from DEQAR and push to the Fuseki reference graph.
  - `datalake.py` — `queue_provider_data`: validates a fetch request (lock state, version freshness) and schedules `run_course_fetch` via `BackgroundTasks`.
  - `course_fetch/` — the ETL pipeline: `bronze.py` downloads raw source data to RustFS, `silver.py` enriches to RDF and writes to Fuseki, `gold.py` frames JSON-LD and indexes into Meilisearch. Per-source-type adapters live in `course_fetch/source_types/` (`elm`, `ooapi`, `edu-api`, `moochub`). The `moochub` adapter handles MOOChub v3 and v4: manifest `version` must be `3`, `4` or empty; a `moochub-version` in the response `Content-Type` overrides it (warning on mismatch); with neither, the version is detected per item from its shape.
  - `eter.py` — ETER API client, RustFS raw-payload cache, student-to-staff ratio derivation, and the push into the Fuseki stats graph. **No Postgres table by design** — RustFS holds the raw payload and Fuseki the derived ratios; don't "fix" the missing table.
  - `course_fetch/ratio.py` — gold-time resolution of the closest-matching ratio for a framed course.
  - `search.py` — read-only proxy to the Meilisearch `search` endpoint of `MEILISEARCH_INDEX`, using the search-only `MEILISEARCH_SEARCH_KEY` (never the master key; 503 if unset). Backs `GET|POST /api/v1/search`.
  - `edc.py` — builds an upload file for the web-based EDC issuer ("Upload JSON") from one framed course: `{"credential": …, "deliveryDetails": {"deliveryAddress": […]}}`, the course as `specifiedBy` (Qualification or LearningAchievementSpecification) of a LearningAchievement awarded by the publisher, optionally with one instance as `learningOpportunity`. Validated against the vendored EDC generic schema (`schema/edc/`, kept byte-identical to upstream) with `@context` and `issuer` relaxed **at load time in code** — don't edit the vendored schema files. `edc_image.py` renders the required display image (Pillow, DejaVu font from the image's `fonts-dejavu-core`, logo in `assets/`). Backs `GET /api/v1/courses/{uuid}/edc-template` (404 unknown course/instance, 422 with the schema errors when the course data can't yield a valid credential).
  - `fuseki.py`, `keys.py`, `locks.py`, `vocabulary.py` — Fuseki client, `ql_cred` keypair management, advisory-lock helpers, EU controlled-vocabulary fetcher.
- `schema/frame.json` — JSON-LD frame used by the gold stage (and reused by `services/edc.py`).
- `schema/edc/` — vendored EDC generic + VC 1.1 JSON schemas, and the `edc-upload.schema.json` wrapper for the upload file.

### Locking model

Concurrency control uses **Postgres advisory locks** (`services/locks.py`), not Redis. Locks are session-scoped (`pg_try_advisory_lock(ns, hashtext(key))`), so the manifest pull can commit mid-flight without releasing its lock. Namespaces today: `NS_PULL_MANIFEST` (1), `NS_COURSE_FETCH` (2), `NS_MIGRATIONS` (3, transaction-scoped, taken by `migrations/env.py`); add new ones as stable, never-renumbered integer constants. Always `release()` explicitly; connection death is the fallback.

### ETL flow (bronze → silver → gold)

`run_course_fetch(provider, version, source, path)` opens its own `SessionLocal` (it runs in a `BackgroundTask` after the HTTP response is sent, so it must not reuse the request session):

1. **Bronze** — fetch raw data from the provider source, write to RustFS at `{bucket}/courses/{provider_uuid}/{source_version_uuid}/{source_uuid}/{YYYY-MM-DD}/...`.
2. **Silver** — parse into an RDF graph, enrich against the reference graph, and (when `SKILLDATA_API_URL` is set) call the Skilldata `analyze_course` API per course to fill missing learning outcomes / ESCO skills / ISCED-F / language; AI-populated predicates are recorded as `ql:aiEnrichedField`. Upload to Fuseki's courses graph.
3. **Gold** — SPARQL → JSON-LD frame (`schema/frame.json`) → flat docs → Meilisearch index. Also resolves the closest-matching ETER student-to-staff ratio from the stats graph (ISCED-F broad field if covered, else institution-wide) into `studentStaffRatio` on each doc.
4. Log a row in `transaction` (unique per provider+version+date).

### Database schema

Managed by **Alembic** (`02_backend/app/alembic.ini`, `02_backend/app/migrations/`). The backend image's entrypoint (`02_backend/docker-entrypoint.sh`) runs `alembic upgrade head` before uvicorn, so every deploy migrates automatically; a failing migration rolls back the whole upgrade (one transaction, transactional DDL) and the container exits instead of serving. Concurrent runners are serialised by an advisory xact lock in `env.py`. `docker compose exec backend …` bypasses the entrypoint.

- `0001_baseline` is the schema of the former `00_postgres/*.sql` files, written idempotently so it also upgrades databases initialised from those files (any subset of the old manual migrations). Don't change it.
- New migration: `cd 02_backend/app && alembic revision -m "add foo" --rev-id 000N` (sequential ids), raw SQL via `op.execute(...)` — no ORM models, so no autogenerate. Never edit a migration once deployed; add a new one. Write `downgrade()` where it's cheap.
- Local, non-container backend: run `alembic upgrade head` from `02_backend/app` yourself.

Tables:

- `provider` — institution registry (DEQAR / ETER / SCHAC ids, manifest probe log in `manifest_json`).
- `source_version` — a dated snapshot of a provider's manifest (`version_date` + `version_id`).
- `source` — individual data source within a version (type, path, last fetch state).
- `transaction` — processing log, unique per (provider, version, date).
- `ql_cred` — QL signing keypair; the active one is served by `/api/v1/public-key`.
- `provider_oauth_cred` — out-of-band OAuth 2.0 client credentials per (provider, token endpoint).
- `provider_manifest_location` — locally maintained manifest locations per provider (bare domain → DNS TXT + `.well-known`; `http(s)://` URL → fetched directly, probe type `URL`). `prepare_test_combinations` puts them first, tagged `"override": true`; they live outside `provider.metadata` so a DEQAR refresh never overwrites them.

## Common Commands

### Docker (full stack)
```bash
docker-compose up -d
docker-compose logs -f backend
docker-compose build backend && docker-compose up -d backend  # after requirements change
```

For local port access and a local Meilisearch, create `docker-compose.override.yml` (see README's Development section for a template).

### Frontend
```bash
cd 03_frontend
npm install
npm run dev          # Vite dev server, proxies /api to VITE_API_URL
npm run build        # tsc && vite build
npm run lint
```

### Backend — local (no containers)
```bash
cd 02_backend
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
(cd app && alembic upgrade head)   # apply DB migrations
uvicorn app.main:app --reload
```

`requirements.txt` is compiled from `requirements.in` — edit the `.in` file and re-pin when changing dependencies.

### Backend — admin CLI

The Typer CLI is the preferred way to drive provider operations manually (running it in-process avoids HTTP/BackgroundTask round-trips):

```bash
cd 02_backend && source venv/bin/activate
cd app  # the CLI imports top-level modules (config, database, services/...)

python cli.py course list     <UUID|ETER_ID|DEQAR_ID> [--limit N] [--offset N]  # list courses from Fuseki
python cli.py course frame    <URI|UUID>                  # get framed JSON-LD for a single course
python cli.py course fetch    <UUID|ETER_ID|DEQAR_ID> [--source SOURCE_UUID]    # bronze→silver→gold
python cli.py course silver   [<UUID|ETER_ID|DEQAR_ID>] [--source SOURCE_UUID] [--all]  # re-run silver from latest bronze
python cli.py course reindex  [<URI|UUID>] [--provider <UUID|ETER_ID|DEQAR_ID>] [--all]  # re-run gold / Meilisearch
python cli.py course purge    [<URI|UUID>] [--provider <UUID|ETER_ID|DEQAR_ID>] [--all] [--dry-run]  # delete from Fuseki + Meilisearch
python cli.py course edc      <URI|UUID> [--to ADDR ...] [--given-name X] [--family-name Y] [--instance URI] [-o FILE]  # EDC upload template + validation
python cli.py provider list   [SEARCH] [--with-data] [--page N] [--page-size N]
python cli.py provider manifest <UUID|ETER_ID|DEQAR_ID>   # DNS + .well-known discovery
python cli.py provider sources  <UUID|ETER_ID|DEQAR_ID>   # show probes + latest version's sources
python cli.py provider refresh  [--limit N] [--offset N]  # pull registry from DEQAR
python cli.py provider oauth set    <UUID|ETER_ID|DEQAR_ID> --endpoint URL --client-id ID [--client-secret SECRET] [--scope SCOPE]
python cli.py provider oauth list   <UUID|ETER_ID|DEQAR_ID>                  # show stored OAuth creds (secret masked)
python cli.py provider oauth delete <UUID|ETER_ID|DEQAR_ID> --endpoint URL
python cli.py provider location add    <UUID|ETER_ID|DEQAR_ID> <DOMAIN|URL> [--note TEXT] [--pull]  # local manifest override
python cli.py provider location list   [<UUID|ETER_ID|DEQAR_ID>]                # omit provider → all overrides
python cli.py provider location remove <UUID|ETER_ID|DEQAR_ID> <DOMAIN|URL>
python cli.py vocabulary fetch  [SCHEME_URI ...]          # defaults to DEFAULT_VOCABULARIES

python cli.py eter fetch --year YYYY [--country CC] [--from-cache] [--dry-run] [--reindex]
python cli.py eter show  <UUID|ETER_ID|DEQAR_ID>          # stored ratios, all years and scopes
```

`eter fetch` is manual and covers one reference year per run; ratios only reach
Meilisearch on the next `course reindex`.

`course purge` removes courses from the Fuseki courses graph and the Meilisearch
index only — RustFS bronze files and the Postgres `source`/`transaction` state are
untouched, so `course silver` re-creates what was purged. `--provider` matches on
`dcterms:publisher`, so a course whose publisher was never set is only reachable via
`--all` (which drops the graph and empties the index outright).

Or run inside the container: `docker-compose exec backend python cli.py ...`.

## Code Conventions

### Backend
- **Routers are thin**; business logic lives in `services/`. New HTTP endpoints should call into (or extend) a service function, not inline SQL.
- **Database access** uses SQLAlchemy with raw `text()` SQL — no ORM models. Parameterize everything.
- **Sessions**: HTTP handlers use `Depends(get_db)`; CLI commands and background tasks open their own `SessionLocal()` via `with` blocks.
- **Provider identifiers**: services that take a provider accept a UUID; the CLI resolves UUID / ETER id / DEQAR id via `services.providers.resolve_provider_uuid`.
- **CORS**: the main app allows the configured frontend origin; the `/api/v1` sub-app uses wildcard CORS (no credentials) — only intentionally public, unauthenticated, read-only routes belong there (today: public key, search proxy, EDC templates). The main app wraps `ScopedCORSMiddleware` (`main.py`), which passes `/api/v1/*` through untouched — stock `CORSMiddleware` answers every preflight itself and would 400 foreign origins before the sub-app ever sees them.

### Frontend
- Path alias `@/` → `src/`. Pages in `src/pages/`, feature components in `src/components/features/`, reusable UI in `src/components/ui/`, API clients in `src/api/`, hooks in `src/hooks/`, types in `src/types/`.

## Environment

Copy `.example.env` to `.env`. Required: `POSTGRES_PASSWORD`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `FUSEKI_ADMIN_PASSWORD`, `MEILISEARCH_URL`, `MEILISEARCH_API_KEY`, `VITE_API_URL`, `VITE_RECAPTCHA_SITE_KEY`. Optional overrides (graph names, dataset name, DEQAR API URL, default vocabulary scheme URIs) are in `02_backend/app/config.py`.

## Branching

- `main` — production branch (PR target)
- `development` — active development branch

## Reference data (`reference/`)

This directory is not commited to the repository, but holds local copies of key external reference data:

- `qualitylink-profile.ttl`: the QualityLink application profile as SHACL constraints
- `LOQ-constraints.rdf` and `LOQ-constraints-mdr.rdf`: the ELM application profile Learning Opportunities and Qualifications (LOQ)
- `edu-api-v1.json`: the Edu-API 1.0 spec
- `ooapi-v6.yaml`: the OOAPI v6 spec


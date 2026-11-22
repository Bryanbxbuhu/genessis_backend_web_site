# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Project Does

A travel intelligence backend that ingests multi-source data (news, weather, travel advisories, local infrastructure), stores it in a self-hosted Postgres (see Database Hosting), and generates AI-enhanced city safety/intelligence reports. The system supports 22 cities across Americas, Europe, and Asia with daily regional scheduling.

## Commands

### Setup
```bash
pip install -r requirements.txt
playwright install chromium          # Required for Playwright-based scrapers
python -m pre_commit install         # Install secret-scanning pre-commit hook
python -m pre_commit install --hook-type pre-push
```

Copy `.env.example` to `.env.local` and populate secrets. The app loads from `.env.local` (not `.env`).

### Data Sync
```bash
python scripts/reset_and_sync.py                          # Recommended: daily reset + sync
python scripts/sync_supabase.py --all --reset --force     # Full hard reset and sync
python scripts/sync_supabase.py --city miami              # Single city sync
python scripts/reset_runtime_news.py -y                   # Clear runtime news only (preserves city context cache)
python scripts/sync_travel_advisories.py                  # Sync travel warnings only
# City infrastructure (hospitals, pharmacies, stores from OpenStreetMap), run locally about monthly:
OVERPASS_CAPACITY_RETRIES=3 OVERPASS_READ_TIMEOUT=90 python scripts/sync_supabase.py --all --context-only --force
```

### Report Generation
```bash
python run_report.py miami                                 # Single city report
python run_report.py --all --skip-pdf                     # All cities, DB-first, skip PDF
python run_report.py --list-cities                        # List available city keys
python run_report.py miami --with-driving --needs-idp     # With driving/IDP context
```

### Validation & Security
```bash
python scripts/validate_important_services_links.py --strict --no-network
python scripts/check_staged_secrets.py                    # Manual pre-commit secret scan
python scripts/scan_repo_secret_history.py               # Scan git history for secrets
```

### Testing
```bash
python -m unittest discover -s tests
```
Freshness, feed-ingestion, and renderer security regression tests live in
`tests/`. Use the validation scripts for integration checks. On this project's
Windows setup run Python from `.venv` (`.venv/Scripts/python.exe`).

## Architecture

### Data Flow

```
Sources (RSS/JSON/API/Playwright) → sync_supabase.py → Postgres (via PostgREST)
                                                           ↓
run_report.py → travel_agent.py → Load city context + feed items from Supabase
                                → OpenAI gpt-6-luna: reason over structured data
                                → report_renderer.py: HTML/PDF output
                                → Upsert JSON into city_reports table
```

### Core Modules

| File | Role |
|---|---|
| `travel_agent.py` | Main orchestration engine (~155 KB). Handles data loading, LLM prompting, insight generation. |
| `run_report.py` | CLI entry point. Parses city args and delegates to `travel_agent.py`. |
| `report_schema.py` | Pydantic models that define and validate the report payload structure. |
| `report_data_contract.py` | Canonical definition of the `report_data` dict passed to the LLM and renderer. |
| `report_renderer.py` | Jinja2-based HTML rendering and PDF export via PyMuPDF. |
| `city_context.py` | Fetches real location data (hospitals, transit, geocoding) via Nominatim + OpenStreetMap Overpass. Prevents LLM hallucinations about local infrastructure. |
| `config.py` | Central env/API config loader. Reads `.env.local`. Defines partner affiliate URLs. |
| `config_registry.py` | Pydantic models (CityModel, SourceModel) that load and validate JSON registries. |
| `news_relevance.py` | Travel keyword scoring + optional semantic similarity filtering for feed items. |
| `storage/base.py` | Abstract DataStore interface. |
| `storage/supabase_store.py` | Supabase implementation of DataStore. |

### Configuration Registry

Cities and sources are **code-free JSON config** — adding a city requires no Python changes:

- `config_data/cities/*.json` — One file per city: coordinates, timezone, airports, transit systems, emergency numbers, important services, `enabled` flag.
- `config_data/sources/*.json` — Data source definitions per city. Source types: `rss`, `json`, `api`, `playwright`.
- `config_data/sources/global.json` — Sources that apply to all cities (GDELT, weather APIs, travel advisories).
- Country-wide alert feeds (Meteoalarm Atom) take an `area_filter` list: only entries whose title or CAP area names one of those places are kept, and of those only orange/red warnings bypass the keyword filter. A Meteoalarm source without `area_filter` fails the registry tests.
- A city's `language` selects the keyword pack used to score its feeds. Packs for `fr`, `pt`, `es`, `de` are built into `news_relevance.py`; others live in `EXTRA_LOCALE_KEYWORDS` in `config.py`. A language without a pack scores local-language feeds with English keywords only (they yield nothing), so the registry tests reject it.
- `config_data/curated_places_seed_websites.json` — Authoritative seed data for pharmacies, supermarkets, hospitals, rental cars (upserted on sync).

### Database Hosting

Since 2026-11-22 the database is self-hosted, not on Supabase (the Supabase
project was restricted for exceeding its egress quota). It runs as the
`genessis-data` Docker project on the VPS `srv1697359.hstgr.cloud`
(187.77.208.121): Postgres 17 plus PostgREST v16, published by the server's
Traefik at `https://srv1697359.hstgr.cloud/rest/v1`. Postgres itself is not
reachable from outside the server.

- The code still uses supabase-py and the `SUPABASE_URL` /
  `SUPABASE_SERVICE_ROLE_KEY` names; only the values point at the VPS. The
  keys are HS256 JWTs (`role: service_role` for the pipeline, `role: anon`
  for the website) signed with the project's `JWT_SECRET`.
- Deployment files are in `deploy/vps/`. After changing `docker-compose.yml`,
  an init script, or the schema it inlines, run
  `python deploy/vps/render_compose.py` and commit `compose.rendered.yml`.
  Hostinger's Docker API deploys it by raw GitHub URL at a commit SHA,
  because inline compose content is capped at 8192 characters.
- Init scripts run only on an empty data volume. Schema changes to a live
  database need a migration, not an edited init script.
- City context (hospitals, pharmacies, stores) comes from the public Overpass
  servers, which are often at capacity. Fill it from a local machine with the
  patient settings shown under Data Sync (about 7 minutes per city), after a
  database rebuild and about monthly. Scheduled CI syncs skip it. A lookup that
  finds nothing never overwrites a stored snapshot.
- `.env.local` overrides OS environment variables, so a stale machine-wide
  `SUPABASE_URL` cannot point local runs at the old Supabase project.
- There is no `exec_sql` RPC on this server; reset paths fall back to deletes.

### Database Schema (PostgreSQL)

Key tables:
- `cities` — City metadata registry
- `sources` — Data source registry (linked to cities)
- `feed_items` — Deduplicated news/advisory items; dedup by `(source_key, guid)` or `(source_key, url)` partial unique index
- `feed_item_cities` — Many-to-many join: feed items ↔ cities
- `weather_forecasts` — Weather snapshots per city
- `city_context_snapshots` — Cached location data (refreshed monthly)
- `curated_places` — Pharmacies, supermarkets, hospitals, rental cars
- `city_reports` — Final AI-generated report JSON (upserted per city, preserved across resets)

Schema migrations are in `db/` (v2 and v3 SQL files).

### Travel Relevance Filtering

Feed items are scored for travel relevance at ingest time. Two modes controlled by `TRAVEL_RELEVANCE_MODE` env var:
- `keyword` (default) — Fast scoring via keyword lists in `news_relevance.py`
- `semantic_multilingual` — Uses `sentence-transformers` for multilingual semantic similarity (requires optional dep)

### CI/CD Scheduling

GitHub Actions runs report generation on a regional schedule:
- **Americas** (US/Mex): 12:00 UTC daily
- **Europe**: 06:00 UTC daily
- **Asia**: 23:00 UTC daily

Workflows: `check-forbidden-files.yml`, `validate-important-services.yml`, `daily-update.yml`, `scheduled-sync.yml`.

## Key Conventions

### Secrets & Security
- Secrets go in `.env.local` only — never `.env`, never committed.
- Pre-commit hook blocks staged secrets (gitleaks). Pre-push hook scans git history.
- `.gitleaks.toml` contains allowlist for `source_key` identifiers in config JSON that resemble but are not secrets.
- CI (`check-forbidden-files.yml`) blocks `.env`, `.venv`, and hardcoded API keys in `config.py` from reaching `main`.

### Adding a New City
1. Create `config_data/cities/<city_key>.json` with required fields (name, lat/lon, timezone, etc.)
2. Create `config_data/sources/<city_key>.json` with at least one source entry
3. Set `"enabled": true` in the city JSON
4. Run `python scripts/sync_supabase.py --city <city_key> --reset` to initialize

### LLM Integration
- Model: `gpt-6-luna` by default; `OPENAI_MODEL` can override it. Report generation and optional website disambiguation share this setting.
- LLM is called in `travel_agent.py` with structured `report_data` context to generate risk badges, travel cues, opsec notes, and top recommended actions.
- `city_context.py` grounds the LLM with real OSM data to prevent hallucinations about hospitals, transit, etc.

### Report Rendering
- Templates live in `templates/` (Jinja2 HTML) with partials in `templates/partials/`.
- Design constants (colors, fonts, spacing) are centralized in `design_tokens.py`.
- PDF export uses PyMuPDF/pypdf.

### Affiliate Links
- SpotHero parking affiliate links are hardcoded in `config.py` (not DB-driven) to preserve referral URL integrity.
- eSIM card affiliate links follow the same pattern.

### Windows Compatibility
- Console encoding patches for non-ASCII city names (e.g., "Dubrovnik", "México City") exist in entry point scripts.

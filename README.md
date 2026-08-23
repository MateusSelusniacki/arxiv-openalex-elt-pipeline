# arXiv → OpenAlex ELT Pipeline

Orchestrated batch ELT pipeline that extracts academic paper metadata from
the arXiv API, enriches it with citation/author/venue data from OpenAlex,
and models it into a dimensional warehouse with Apache Airflow (orchestration)
and dbt (transformation + data quality tests).

This is the data engineering layer that was missing next to `paperlens`
(a production RAG system for scientific papers that today falls back to
heuristics for paper metadata) and `higgs-twitter-graph-analysis` in the
same author's portfolio: a real ELT pipeline, not a notebook, doing the
ingestion and modeling `paperlens` needs.

## What it does

1. **Extract** — pulls paper metadata from the [arXiv API](https://info.arxiv.org/help/api/user-manual.html)
   for a configurable set of categories and date range, then enriches the
   same papers via the [OpenAlex Works API](https://docs.openalex.org)
   (citation counts, authors/affiliations, venue).
2. **Load** — lands both API responses as JSON files on disk (audit trail)
   and upserts them into a `raw` Postgres schema, keyed by arXiv ID.
3. **Transform** — dbt models the `raw` layer through
   `staging → intermediate → marts`, ending in a small star schema
   (`dim_paper`, `dim_author`, `dim_venue`, `fact_paper_snapshot`,
   `fact_paper_citations_yearly`).
4. **Test & document** — 77 dbt tests across every layer, plus
   `dbt docs generate` for browsable model documentation.
5. **Orchestrate** — a single Airflow DAG ties extraction → load → `dbt run`
   → `dbt test` → `dbt docs generate` together, with retries and failure
   logging at every step.

## Architecture

```mermaid
flowchart TB
    subgraph apis[External APIs]
        A1[arXiv API]
        A2[OpenAlex API]
    end

    subgraph airflow[Airflow DAG: arxiv_openalex_elt]
        T1[resolve_window]
        T2[extract_and_load_arxiv]
        T3[update_arxiv_watermark]
        T4[extract_and_load_openalex]
        T5[dbt_deps]
        T6[dbt_run]
        T7[dbt_test]
        T8[dbt_docs_generate]
        T1 --> T2 --> T3
        T2 --> T4
        T3 --> T5
        T4 --> T5
        T5 --> T6 --> T7 --> T8
    end

    subgraph landing[Landing zone]
        L1[("JSONL files<br/>data/raw/")]
    end

    subgraph warehouse[Warehouse Postgres]
        R1[("raw.arxiv_papers<br/>raw.openalex_works<br/>raw.etl_watermark")]
        S1[(staging)]
        I1[(intermediate)]
        M1[("marts (dim_*, fact_*)")]
    end

    A1 -->|Atom XML| T2
    A2 -->|JSON, DOI batch lookup| T4
    T2 --> L1
    T4 --> L1
    T2 --> R1
    T4 --> R1
    R1 -->|dbt run| S1 --> I1 --> M1
```

Airflow's own metadata database (`postgres-airflow`) is a **separate**
Postgres instance from the analytics warehouse (`postgres-warehouse`) — see
[Design decisions](#design-decisions--trade-offs) for why.

## Tech stack

- **Orchestration:** Apache Airflow 3.3.1, `LocalExecutor`, running via Docker Compose.
- **Transformation:** dbt-core 1.12 / dbt-postgres 1.11, installed in an isolated venv inside the Airflow image.
- **Warehouse:** PostgreSQL 16 (separate instance from Airflow's metadata DB).
- **Extraction:** plain Python 3.12 (`requests` + `psycopg2`), no extraction framework — the logic is simple enough (paginate, parse, rate-limit) that a framework would be net-negative complexity for this scope.
- **Tests:** pytest (unit + integration, host-side) and dbt tests (data quality, warehouse-side).

## Data scope

**Categories:** `cs.CL`, `cs.AI`, `cs.LG`, `cs.IR` — the four arXiv categories
most relevant to NLP/AI work, matching the domain `paperlens` operates in.

**Window:** the initial historical load covers **2026-02-01 through
2026-08-22** (~6.7 months). This wasn't an arbitrary choice — before writing
any extraction code, I queried the arXiv API directly to measure real
volume: these four categories combined produce **~7,500–8,000 unique papers
per month** (arXiv itself deduplicates cross-listed papers within a single
combined `OR` query). A single-year window would have produced ~90k+ papers
— comfortably "a real pipeline's worth of data," but a slower demo run and a
heavier repo for no real benefit at portfolio scale. ~6.7 months landed at
**62,209 real papers** (see [Real run results](#real-run-results)) — solidly
in the tens of thousands the brief asked for, without being wasteful.

Two arXiv API constraints shaped the extractor directly:
- A single `search_query` cannot be paginated past 30,000 total results
  (`start + max_results ≤ 30000`). The extractor chunks any date range into
  **one-month windows** and issues one combined
  `(cat:A OR cat:B OR ...) AND submittedDate:[...]` query per window, which
  keeps every single query far under that documented cap regardless of how
  wide a window is requested.
- The docs ask API consumers to leave a ~3 second gap between repeated
  calls; the extractor enforces that unconditionally rather than trusting
  every call site to remember it.
- **Undocumented, found by actually running the historical backfill:**
  arXiv's search backend returns a deterministic HTTP 500 once `start` gets
  near ~10,000 on a broad combined-category query — confirmed by hand with
  `curl` (`start=9000` succeeds, `start=10000` fails every time, even with
  `max_results=1`). No retry policy fixes a deterministic failure. The May
  2026 window alone had 12,717 results, so a plain one-month chunk wasn't
  always safe on its own. `arxiv_client.safe_windows` probes each month's
  result count first and recursively bisects the date range by half
  whenever it exceeds a safe threshold (5,000, configurable via
  `ARXIV_SAFE_MAX_RESULTS_PER_WINDOW`), so no query's pagination ever
  reaches the depth where arXiv's backend breaks.

**Incremental design:** the same code path handles both the historical
backfill and steady-state daily runs. `raw.etl_watermark` stores the last
successfully processed date; each run extends that forward to today. The
initial backfill was triggered once with an explicit date-range override
(`dag_run.conf`); every run since is a small incremental window driven by
the watermark. See [How to run locally](#how-to-run-locally-from-scratch)
for the exact command used.

**OpenAlex matching:** arXiv mints a DOI of the form
`10.48550/arXiv.<id>` for every paper (confirmed to resolve for papers as
far back as 2019, well before this project's window) via its DataCite DOI
program. The enrichment client constructs this DOI directly and looks
papers up by it — deterministic, no fuzzy title/author matching — and uses
OpenAlex's `filter=doi:A|B|C` batch syntax to resolve up to 50 papers per
request instead of one request each.

**Also found by actually running the backfill:** OpenAlex's keyless access
is rate-limited harder in practice than the docs suggest — response
headers showed a **~1,000-credit budget per ~6 hour window**, not the
"100,000/day" figure quoted for authenticated accounts, and a sustained
`429` doesn't clear on retry (confirmed: immediate retries just get 429
again). `fetch_batch` now raises a dedicated `OpenAlexRateLimitExceeded`
that isn't retried, and `fetch_all` treats it as expected, not fatal: it
stops enriching for this run and returns whatever it already matched.
This works because `extract_and_load_openalex` re-sweeps *every* paper
still missing enrichment on every run — a paper that misses this run's
budget simply gets picked up by the next one.

## Repository structure

```
.
├── dags/
│   └── arxiv_openalex_elt.py       # the one DAG: extract → load → dbt run/test/docs
├── src/elt/                        # extraction/loading package, imported by the DAG
│   ├── config.py                   # env-driven config (arXiv, OpenAlex, warehouse)
│   ├── arxiv_client.py             # arXiv API client (pagination, rate limiting, XML parsing)
│   ├── openalex_client.py          # OpenAlex API client (DOI construction, batch matching)
│   ├── window.py                   # incremental window resolution (watermark or lookback)
│   ├── raw_storage.py              # JSONL landing-zone writer
│   └── db.py                       # raw.* upserts + watermark read/write
├── dbt/arxiv_dw/                   # dbt project
│   ├── models/staging/             # 1:1 JSON-to-typed-columns over raw.*
│   ├── models/intermediate/        # arXiv+OpenAlex join, author resolution, citation unnesting
│   ├── models/marts/               # dim_paper, dim_author, dim_venue, bridge_*, fact_*
│   └── tests/                      # singular (cross-model) data tests
├── sql/001_init_raw_schema.sql     # creates the `raw` schema + tables on first Postgres boot
├── tests/
│   ├── unit/                       # pure-logic tests, run on host (no Docker needed)
│   ├── integration/                # tests/db.py against a live warehouse Postgres
│   └── dag/                        # DAG-structure tests, run inside the Airflow container
├── docker-compose.yml
├── docker/airflow/Dockerfile
└── .env.example
```

## How to run locally from scratch

**Prerequisites:** Docker Desktop, ~10GB free disk.

```bash
# 1. Configure environment
cp .env.example .env
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"  # -> AIRFLOW__CORE__FERNET_KEY
python -c "import secrets; print(secrets.token_hex(32))"                                  # -> AIRFLOW__API_AUTH__JWT_SECRET
# paste both into .env, and set OPENALEX_MAILTO to your own email (optional but recommended)

# 2. Build and start everything
docker compose build
docker compose up -d postgres-airflow postgres-warehouse
docker compose up -d airflow-init          # runs once: db migrate + creates the admin user
docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor

# 3. Open the UI
# http://localhost:8080  (user/pass from .env, default airflow/airflow)
```

At this point the DAG `arxiv_openalex_elt` is visible but paused (new DAGs
start paused by design). Two ways to run it:

**Via the UI:** unpause it and trigger a run — this uses the incremental
watermark logic (first run falls back to `ARXIV_BACKFILL_LOOKBACK_MONTHS`,
6 months by default).

**Via the CLI, with an explicit historical window** (this is exactly how
this repository's own data was produced):

```bash
docker compose exec airflow-scheduler airflow dags test arxiv_openalex_elt \
  -c '{"start_date": "2026-02-01", "end_date": "2026-08-22"}'
```

To inspect the warehouse directly (e.g. with a local `psql` or a GUI
client), it's published on `localhost:5433` (see `WAREHOUSE_PG_HOST_PORT`
in `.env`).

To run dbt by hand instead of through Airflow:

```bash
docker compose exec airflow-scheduler bash -c \
  "cd /opt/airflow/dbt/arxiv_dw && dbt deps && dbt run && dbt test && dbt docs generate"
```

### Running the test suite

```bash
# Unit tests (pure logic, no Docker required beyond having Python 3.12+)
# Windows: use .venv\Scripts\pip / .venv\Scripts\python instead of .venv/bin/*
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest tests/unit -v

# Integration tests (need the warehouse Postgres up)
docker compose up -d postgres-warehouse
.venv/bin/python -m pytest tests/integration -v

# DAG-structure tests (need a real Airflow runtime -> run inside the container)
docker compose exec airflow-scheduler pytest tests/dag -v
```

## Design decisions & trade-offs

- **LocalExecutor, not CeleryExecutor.** This is one DAG with eight tasks
  and no need for distributed task throughput. Airflow's own reference
  `docker-compose.yaml` defaults to Celery+Redis; running that here would
  be infrastructure for a workload that doesn't exist. LocalExecutor still
  needed adapting for Airflow 3's split `api-server`/`scheduler`/
  `dag-processor` architecture (a real change from Airflow 2, not just a
  config flag) — see `docker-compose.yml`.
- **Two separate Postgres instances.** Airflow's metadata database
  (task history, connections, XCom) and the analytics warehouse are
  different databases on different containers. Mixing them means a bad
  analytical query or a huge `raw` table backup can affect the scheduler's
  own operational database, and vice versa — a bad idea even at this scale,
  and outright wrong in production.
- **dbt in an isolated virtualenv, not Airflow's own environment.**
  dbt-postgres pulls in transitive dependencies (`isodate`, `pathspec`,
  `jinja2`, ...) that conflict with Airflow's own pinned versions —
  confirmed the hard way while building the image (`pip`'s resolver simply
  fails). Installing dbt into `/opt/dbt_venv` and calling its `dbt` binary
  from `BashOperator` sidesteps the conflict entirely; this is the pattern
  dbt Labs/Astronomer recommend for exactly this reason.
- **Raw landing = JSONL files *and* Postgres JSONB, not `dbt seed` or an
  external table.** `dbt seed` is for small, static reference data, not a
  growing API-sourced dataset. Landing parsed JSON to disk first (before
  touching Postgres) gives an immutable audit trail and a replay path if
  the warehouse needs to be rebuilt without re-hitting either API; loading
  the same data into `raw.*` as JSONB lets every downstream transformation
  stay in SQL, which is where dbt is actually good.
- **Watermark stored in the warehouse (`raw.etl_watermark`), not an Airflow
  Variable.** The watermark is pipeline state, not orchestration
  configuration — it belongs versioned next to the data it describes, and
  it means the incremental logic doesn't depend on Airflow's metadata DB
  being ever restored correctly if the warehouse is rebuilt from the JSONL
  landing zone.
- **Star schema with two fact tables, not one.** `fact_paper_snapshot` is a
  current-state fact (full-refresh, one row per paper) for point-in-time
  metrics like `cited_by_count`. `fact_paper_citations_yearly` is a
  genuinely additive fact (`citations_in_year`, safe to sum across papers
  or years) unnested from OpenAlex's `counts_by_year`. Collapsing these
  into one table would have made the additive one non-additive.
- **Custom `generate_schema_name` macro.** dbt's default behavior
  concatenates the target schema with a model's custom schema
  (`staging_marts`), which doesn't give the clean
  `staging`/`intermediate`/`marts` schema separation this project's
  layering is built around. Overriding the macro (dbt's own documented
  escape hatch for this) fixes it.
- **`profiles.yml` is committed.** It contains only `env_var()` references,
  no secrets — committing it means anyone cloning the repo sees exactly how
  dbt connects without guessing.

## Known limitations

- **OpenAlex enrichment completes progressively, not necessarily in one
  run.** As covered above, keyless OpenAlex access is capped at roughly
  1,000 credits per ~6 hour window in practice. During this project's own
  backfill, that meant one run stopped partway through and left 14,012
  papers pending; a second run picked those back up and finished all but
  1,019 of them (98.4% enriched overall — see Real run results below). In
  production this would be solved by paying for an OpenAlex API key
  instead of relying on the free keyless tier.
- **Author identity resolution is incomplete.** When OpenAlex has no
  authorship data for a paper (not yet enriched, or an incomplete match),
  `int_paper_authors` falls back to arXiv's plain author-name strings with
  no stable ID. `dim_author`'s natural key for these rows is a
  normalized-name hash, which cannot distinguish two different people who
  happen to share a name. This only affects the un-enriched slice of the
  data; OpenAlex-sourced authorship uses OpenAlex's own stable author ID.
- **`dim_venue` only reflects each paper's `primary_location`.** For an
  arXiv-sourced corpus, that's very often arXiv itself
  ("arXiv (Cornell University)", type `repository`) rather than a paper's
  eventual conference/journal, because OpenAlex's `primary_location` for a
  preprint doesn't always point at the published version even when one
  exists elsewhere in the `locations` array. Picking the "best" venue per
  paper would need real business-logic decisions (which location counts as
  "the" venue when a paper has several) that felt out of scope here.
- **`fact_paper_snapshot` is current-state, not truly historized.** It's a
  full `table` rebuild every dbt run, not an append-only snapshot — trend
  analysis on citation counts should use `fact_paper_citations_yearly`
  instead, which is a real time series. Adding SCD2-style history to
  `fact_paper_snapshot` would be the natural next step if this needed to
  answer "how has this paper's citation count changed over time" rather
  than "how many citations did it get in year Y."
- **No true multi-run backfill orchestration.** The DAG supports an
  arbitrarily wide window in one run via `dag_run.conf`, and does — but
  that's one long-running task, not Airflow's native `dags backfill`
  chunked-by-schedule-interval mechanism. That was a deliberate scope call:
  building proper backfill-by-schedule-interval semantics on top of a
  watermark-based incremental design would have doubled the DAG's
  complexity for a one-time historical load this project only needed to do
  once.
- **arXiv's own `<arxiv:doi>` field is ignored.** Enrichment always
  constructs `10.48550/arXiv.<id>` rather than trusting the field arXiv
  sometimes populates itself; this is simpler and was empirically more
  reliable, but it means a paper whose *canonical* DOI genuinely differs
  from arXiv's auto-minted one (rare, but possible for some published
  versions) won't be matched by that alternate DOI.
- **No alerting beyond structured logs.** `on_failure_callback` guarantees
  every task failure is logged with full context, but nothing pages anyone
  — there's no Slack/email integration. Fine for a portfolio project;
  not fine for production.
- **A retried extraction task can leave duplicate JSONL landing files.**
  `extract_and_load_arxiv`/`extract_and_load_openalex` land files to disk
  incrementally as they run; if the task fails partway and Airflow retries
  it, the files from the aborted attempt are simply left behind alongside
  the successful retry's. Harmless for correctness (the warehouse load is
  an idempotent upsert either way -- confirmed in practice: this happened
  for real during the backfill below and re-running never produced
  duplicate or inconsistent rows), just slightly wasteful of disk in the
  landing zone.

## Real run results

From the actual historical backfill (`start_date=2026-02-01`,
`end_date=2026-08-22`, run via `airflow dags test` as shown above — full
logs available in this repo's development history):

**Extraction:**
| | |
|---|---|
| arXiv papers extracted | **62,209** |
| Date range actually covered | 2026-02-01 → 2026-08-20 |
| OpenAlex-enriched papers | **61,190 (98.4%)** |
| Still unenriched (pending a future run) | 1,019 (1.6%) |

Top primary categories: `cs.LG` 18,294 · `cs.CL` 10,239 · `cs.AI` 10,148 ·
`cs.CV` 6,002 (cross-listed into one of the four target categories) ·
`cs.IR` 1,912 — 129 distinct primary categories appear in total, since a
paper's *primary* category can be outside the four targeted ones as long
as it's cross-listed into at least one of them.

**Marts (row counts):**
| Table | Rows |
|---|---|
| `dim_paper` | 62,209 |
| `dim_author` | 258,331 |
| `dim_venue` | 136 |
| `bridge_paper_author` | 309,179 |
| `fact_paper_snapshot` | 62,209 |
| `fact_paper_citations_yearly` | 671 |

(`fact_paper_citations_yearly` is small relative to the corpus because
most of these papers are 0–6 months old — OpenAlex's `counts_by_year` is
naturally sparse for citations that mostly haven't accumulated yet.)

**dbt run:**
```
Finished running 6 table models, 6 view models in 0 hours 0 minutes and 17.27 seconds (17.27s).
Done. PASS=12 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=12
```

**dbt test:**
```
Finished running 77 data tests in 0 hours 0 minutes and 15.53 seconds (15.53s).
Done. PASS=76 WARN=1 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=77
```
The one warning is expected and by design: `1 of 77 WARN 125
accepted_values_stg_arxiv__papers_primary_category...` — 125 papers have a
primary category outside the four targets (cross-listed in, e.g., primarily
`cs.CV` or `stat.ML`), which is exactly the case that test's `severity: warn`
config exists to tolerate rather than fail on.

**pytest:** 30/30 passing on the host (`tests/unit` + `tests/integration`
against a live warehouse), 9/9 passing inside the Airflow container
(`tests/dag`) — 39 automated Python tests in total, alongside the 77 dbt tests.

**What actually happened getting here, briefly:** the first backfill
attempt failed outright on a deterministic arXiv HTTP 500 at deep
pagination offsets (not documented, found by hand); the second attempt got
arXiv extraction right but then hit OpenAlex's real keyless rate limit
hard enough to fail the whole DAG. Both are now handled as first-class,
expected conditions rather than crashes — see [Data
scope](#data-scope) and [Known limitations](#known-limitations) for the
specifics. That's the real value of actually running a pipeline against
live external APIs instead of stopping at "the code looks right."

## What I'd do differently with more time/budget

- **Author entity resolution.** Even a lightweight blocking + string-similarity
  pass (or just paying for OpenAlex's premium tier, which unlocks better
  author disambiguation endpoints) would close the biggest known gap in the
  author dimension.
- **A real venue dimension.** Walk every paper's `locations` array and pick
  the first non-repository source as `primary_venue`, falling back to arXiv
  only when nothing else exists — this is a well-defined rule I simply
  didn't have a strong enough opinion on to commit to without seeing more
  of the data first.
- **SCD2 history on `fact_paper_snapshot`** (or an incremental dbt model
  keyed by a run timestamp) so citation-count trends could be queried
  without relying solely on OpenAlex's `counts_by_year`.
- **CI.** A GitHub Actions workflow running `pytest tests/unit` and a
  `dbt build` against an ephemeral Postgres service container on every PR
  — skipped here since this is a local-only portfolio project, but it's
  the obvious next step before this pipeline touched a shared environment.
- **Proper secrets management.** `.env` is fine for a laptop; anything
  beyond that needs real secret storage (even just Docker secrets, let
  alone a vault) instead of environment variables sourced from a file.

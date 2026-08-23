-- Executed automatically by the postgres-warehouse container on first boot
-- (mounted at /docker-entrypoint-initdb.d/). Creates the landing zone that
-- the Python extraction tasks write into and that dbt's sources.yml reads
-- from. dbt owns staging/intermediate/marts schemas itself (the Postgres
-- adapter creates them on first `dbt run` if missing) -- this script only
-- owns the raw layer, which is out of dbt's remit by design.

CREATE SCHEMA IF NOT EXISTS raw;

-- One row per arXiv paper. `payload` is the full API response for that
-- entry, kept verbatim so staging models (and any future reprocessing) never
-- lose information the extractor didn't bother to project out.
CREATE TABLE IF NOT EXISTS raw.arxiv_papers (
    arxiv_id        text PRIMARY KEY,
    submitted_date  date NOT NULL,
    payload         jsonb NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_arxiv_papers_submitted_date
    ON raw.arxiv_papers (submitted_date);

-- One row per successfully matched OpenAlex work, keyed by the same arXiv ID
-- so staging can join 1:1 without a separate crosswalk table. Papers with no
-- OpenAlex match (too new to be indexed yet, etc.) simply have no row here --
-- see stg_openalex__works.sql / int_papers_enriched.sql for how that's handled.
CREATE TABLE IF NOT EXISTS raw.openalex_works (
    arxiv_id        text PRIMARY KEY REFERENCES raw.arxiv_papers (arxiv_id),
    openalex_id     text,
    payload         jsonb NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now()
);

-- Incremental extraction bookmark. One row per source, e.g. ('arxiv', '2026-08-01').
CREATE TABLE IF NOT EXISTS raw.etl_watermark (
    source          text PRIMARY KEY,
    last_value      text NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

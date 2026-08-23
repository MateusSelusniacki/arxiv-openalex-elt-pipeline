-- Grain: one row per (paper, year), unnested from OpenAlex's counts_by_year.
-- This is the source for the additive yearly-citations fact -- a paper's
-- lifetime cited_by_count (on int_papers_enriched / dim_paper) is a
-- point-in-time snapshot, not something you can sum across papers
-- meaningfully over time; this model is.
with works as (

    select arxiv_id, counts_by_year
    from {{ ref('stg_openalex__works') }}
    where counts_by_year is not null

),

unnested as (

    select
        works.arxiv_id,
        cby.value as year_entry
    from works
    cross join lateral jsonb_array_elements(works.counts_by_year) as cby (value)

)

select
    arxiv_id,
    (year_entry ->> 'year')::int as citation_year,
    (year_entry ->> 'cited_by_count')::int as citations_in_year
from unnested

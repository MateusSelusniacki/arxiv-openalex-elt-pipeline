-- Grain: one row per (paper, year). Additive fact -- unlike
-- fact_paper_snapshot's point-in-time cited_by_count, citations_in_year can
-- be validly summed/trended across papers and across years.
with citations as (

    select * from {{ ref('int_paper_citations_yearly') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['arxiv_id']) }} as paper_sk,
    citation_year,
    citations_in_year
from citations

-- Grain: one row per paper, as of the most recent dbt run. This is a
-- current-state fact, not a true historized snapshot -- it fully rebuilds
-- (table materialization) every run rather than appending, so trend
-- analysis on citation counts should use fact_paper_citations_yearly
-- instead. See README "Limitações conhecidas".
with papers as (

    select * from {{ ref('int_papers_enriched') }}

),

author_counts as (

    select arxiv_id, count(*) as author_count
    from {{ ref('int_paper_authors') }}
    group by arxiv_id

)

select
    {{ dbt_utils.generate_surrogate_key(['papers.arxiv_id']) }} as paper_sk,
    case
        when papers.primary_venue_openalex_id is not null
            then {{ dbt_utils.generate_surrogate_key(['papers.primary_venue_openalex_id']) }}
    end as venue_sk,
    coalesce(papers.cited_by_count, 0) as cited_by_count,
    papers.referenced_works_count,
    papers.fwci,
    coalesce(papers.is_retracted, false) as is_retracted,
    coalesce(author_counts.author_count, 0) as author_count,
    current_date as as_of_date
from papers
left join author_counts on papers.arxiv_id = author_counts.arxiv_id

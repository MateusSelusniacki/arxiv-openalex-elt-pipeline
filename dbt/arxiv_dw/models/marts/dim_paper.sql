-- Grain: one row per arXiv paper. Deliberately holds only descriptive/
-- categorical attributes -- the numeric measures (citation counts, author
-- count, retraction flag) live on fact_paper_snapshot instead, so this
-- dimension doesn't churn every time OpenAlex's citation counts move.
with papers as (

    select * from {{ ref('int_papers_enriched') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['arxiv_id']) }} as paper_sk,
    arxiv_id,
    title,
    abstract,
    submitted_date,
    updated_date,
    primary_category,
    categories,
    arxiv_doi,
    journal_ref,
    abs_url,
    pdf_url,
    is_enriched,
    openalex_id,
    case
        when primary_venue_openalex_id is not null
            then {{ dbt_utils.generate_surrogate_key(['primary_venue_openalex_id']) }}
    end as venue_sk,
    publication_year,
    work_type,
    language,
    is_open_access,
    primary_topic_name,
    primary_topic_field,
    primary_topic_domain
from papers

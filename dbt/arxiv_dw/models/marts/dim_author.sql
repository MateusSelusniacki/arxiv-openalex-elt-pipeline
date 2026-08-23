-- Grain: one row per distinct author (author_natural_key -- OpenAlex author
-- ID when known, a normalized-name fallback otherwise; see
-- int_paper_authors.sql for the known limitation this implies for
-- unenriched papers). An author appearing on multiple papers collapses to
-- one row here; where attributes differ across their papers (e.g. a
-- different affiliation string per paper), we arbitrarily but
-- deterministically keep the value from the row with the highest arxiv_id.
with authors as (

    select * from {{ ref('int_paper_authors') }}

),

deduped as (

    select
        author_natural_key,
        min(author_openalex_id) as author_openalex_id,
        (array_agg(author_display_name order by arxiv_id desc))[1] as author_display_name,
        (array_agg(orcid order by arxiv_id desc) filter (where orcid is not null))[1] as orcid,
        (array_agg(primary_institution_name order by arxiv_id desc)
            filter (where primary_institution_name is not null))[1] as primary_institution_name,
        (array_agg(primary_institution_country order by arxiv_id desc)
            filter (where primary_institution_country is not null))[1] as primary_institution_country,
        count(distinct arxiv_id) as paper_count
    from authors
    group by author_natural_key

)

select
    {{ dbt_utils.generate_surrogate_key(['author_natural_key']) }} as author_sk,
    author_natural_key,
    author_openalex_id,
    author_display_name,
    orcid,
    primary_institution_name,
    primary_institution_country,
    paper_count
from deduped

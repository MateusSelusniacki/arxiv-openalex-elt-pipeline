-- Grain: one row per (paper, author). Prefers OpenAlex's authorship rows
-- (richer: stable author ID, ORCID, institution) and falls back to arXiv's
-- plain author-name list only for papers with no OpenAlex authorship data
-- at all (not yet enriched, or enriched with an incomplete authorships
-- array). Known limitation: the arXiv-only fallback has no stable author
-- ID, so `author_natural_key` falls back to a normalized-name key that
-- cannot distinguish two different people who happen to share a name --
-- see README "Limitações conhecidas".
with openalex_authors as (

    select
        arxiv_id,
        author_order,
        author_openalex_id,
        author_display_name,
        is_corresponding,
        orcid,
        primary_institution_name,
        primary_institution_country
    from {{ ref('stg_openalex__authorships') }}

),

arxiv_papers as (

    select arxiv_id, author_names
    from {{ ref('stg_arxiv__papers') }}

),

papers_with_openalex_authors as (

    select distinct arxiv_id from openalex_authors

),

arxiv_only_authors as (

    select
        arxiv_papers.arxiv_id,
        t.ordinality::int as author_order,
        cast(null as text) as author_openalex_id,
        t.name_element as author_display_name,
        cast(null as boolean) as is_corresponding,
        cast(null as text) as orcid,
        cast(null as text) as primary_institution_name,
        cast(null as text) as primary_institution_country
    from arxiv_papers
    left join papers_with_openalex_authors on arxiv_papers.arxiv_id = papers_with_openalex_authors.arxiv_id
    cross join lateral unnest(arxiv_papers.author_names) with ordinality as t (name_element, ordinality)
    where papers_with_openalex_authors.arxiv_id is null

),

combined as (

    select * from openalex_authors
    union all
    select * from arxiv_only_authors

)

select
    arxiv_id,
    author_order,
    coalesce(author_openalex_id, 'name:' || lower(trim(author_display_name))) as author_natural_key,
    author_openalex_id,
    author_display_name,
    is_corresponding,
    orcid,
    primary_institution_name,
    primary_institution_country
from combined

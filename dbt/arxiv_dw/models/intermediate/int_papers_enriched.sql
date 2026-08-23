-- Grain: one row per arXiv paper. Left join so papers that arXiv has
-- surfaced but OpenAlex hasn't indexed yet (very recent submissions, or a
-- match that simply failed) still show up, with is_enriched = false and
-- every OpenAlex-sourced column null.
with papers as (

    select * from {{ ref('stg_arxiv__papers') }}

),

works as (

    select * from {{ ref('stg_openalex__works') }}

)

select
    papers.arxiv_id,
    papers.title,
    papers.abstract,
    papers.submitted_date,
    papers.updated_date,
    papers.primary_category,
    papers.categories,
    papers.author_names as arxiv_author_names,
    papers.arxiv_doi,
    papers.journal_ref,
    papers.abs_url,
    papers.pdf_url,
    works.openalex_id,
    works.publication_date as openalex_publication_date,
    works.publication_year,
    works.work_type,
    works.cited_by_count,
    works.is_retracted,
    works.referenced_works_count,
    works.fwci,
    works.language,
    works.is_open_access,
    works.primary_topic_name,
    works.primary_topic_field,
    works.primary_topic_domain,
    works.primary_venue_openalex_id,
    works.primary_venue_name,
    works.primary_venue_type,
    works.primary_venue_host_org,
    (works.arxiv_id is not null) as is_enriched
from papers
left join works on papers.arxiv_id = works.arxiv_id

-- Grain: one row per distinct OpenAlex source (venue). Known limitation:
-- this uses each paper's `primary_location.source` only. For an arXiv
-- corpus that mostly means the venue is arXiv itself (type "repository")
-- unless OpenAlex has also linked the paper to a published venue -- see
-- README "Limitações conhecidas" for why we didn't chase every location in
-- the `locations` array to find a "better" venue.
with papers as (

    select *
    from {{ ref('int_papers_enriched') }}
    where primary_venue_openalex_id is not null

),

deduped as (

    select
        primary_venue_openalex_id as venue_natural_key,
        (array_agg(primary_venue_name order by arxiv_id desc))[1] as venue_name,
        (array_agg(primary_venue_type order by arxiv_id desc))[1] as venue_type,
        (array_agg(primary_venue_host_org order by arxiv_id desc)
            filter (where primary_venue_host_org is not null))[1] as host_organization_name,
        count(distinct arxiv_id) as paper_count
    from papers
    group by primary_venue_openalex_id

)

select
    {{ dbt_utils.generate_surrogate_key(['venue_natural_key']) }} as venue_sk,
    venue_natural_key,
    venue_name,
    venue_type,
    host_organization_name,
    paper_count
from deduped

-- Light cleaning/typing over raw.openalex_works. `locations`,
-- `authorships` and `counts_by_year` are kept as raw JSON here and unnested
-- downstream (stg_openalex__authorships, int_paper_citations_yearly,
-- int_papers_enriched) -- unnesting is exactly the kind of transformation
-- staging is meant to stay light on.
--
-- No dedup step here: elt.openalex_client already collapses duplicate
-- OpenAlex records for the same arXiv ID before loading (keeping the
-- highest cited_by_count), and raw.openalex_works.arxiv_id is a primary
-- key, so at most one row per paper can exist in the source table.
with source as (

    select *
    from {{ source('raw', 'openalex_works') }}

),

renamed as (

    select
        arxiv_id,
        openalex_id,
        payload ->> 'doi' as openalex_doi,
        payload ->> 'title' as openalex_title,
        (payload ->> 'publication_date')::date as publication_date,
        (payload ->> 'publication_year')::int as publication_year,
        payload ->> 'type' as work_type,
        (payload ->> 'cited_by_count')::int as cited_by_count,
        (payload ->> 'is_retracted')::boolean as is_retracted,
        (payload ->> 'referenced_works_count')::int as referenced_works_count,
        nullif(payload ->> 'fwci', '')::numeric as fwci,
        payload ->> 'language' as language,
        (payload -> 'open_access' ->> 'is_oa')::boolean as is_open_access,
        payload -> 'primary_topic' ->> 'display_name' as primary_topic_name,
        payload -> 'primary_topic' -> 'field' ->> 'display_name' as primary_topic_field,
        payload -> 'primary_topic' -> 'domain' ->> 'display_name' as primary_topic_domain,
        payload -> 'primary_location' -> 'source' ->> 'id' as primary_venue_openalex_id,
        payload -> 'primary_location' -> 'source' ->> 'display_name' as primary_venue_name,
        payload -> 'primary_location' -> 'source' ->> 'type' as primary_venue_type,
        payload -> 'primary_location' -> 'source' ->> 'host_organization_name' as primary_venue_host_org,
        payload -> 'locations' as locations,
        payload -> 'authorships' as authorships,
        payload -> 'counts_by_year' as counts_by_year,
        ingested_at
    from source

)

select * from renamed

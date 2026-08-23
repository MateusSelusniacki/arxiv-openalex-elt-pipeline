-- Light cleaning/typing over raw.arxiv_papers: unpack the JSON payload into
-- typed columns, nothing more. Business logic (joining to OpenAlex,
-- deciding "is this paper enriched") lives in intermediate/, not here.
with source as (

    select *
    from {{ source('raw', 'arxiv_papers') }}

),

renamed as (

    select
        arxiv_id,
        submitted_date,
        (payload ->> 'title')::text as title,
        (payload ->> 'abstract')::text as abstract,
        (payload ->> 'updated_date')::date as updated_date,
        (payload ->> 'primary_category')::text as primary_category,
        array(select jsonb_array_elements_text(payload -> 'categories')) as categories,
        array(select jsonb_array_elements_text(payload -> 'authors')) as author_names,
        -- arXiv's own <arxiv:doi> field, present only for a subset of papers
        -- (usually ones later published elsewhere). Not used for OpenAlex
        -- matching -- see arxiv_doi below.
        nullif(payload ->> 'doi', '') as arxiv_stated_doi,
        -- Deterministic DOI arXiv mints for every paper
        -- (10.48550/arXiv.<id>); this is what int_papers_enriched joins to
        -- OpenAlex on. See src/elt/openalex_client.py for why.
        lower('10.48550/arxiv.' || arxiv_id) as arxiv_doi,
        nullif(payload ->> 'journal_ref', '') as journal_ref,
        payload ->> 'abs_url' as abs_url,
        payload ->> 'pdf_url' as pdf_url,
        ingested_at
    from source

)

select * from renamed

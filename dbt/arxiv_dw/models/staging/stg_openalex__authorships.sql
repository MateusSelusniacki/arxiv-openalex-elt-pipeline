-- One row per (paper, author) pair, unnested from OpenAlex's authorships
-- array. `author_position` in the OpenAlex payload is a preserved-order
-- array, so we recompute an explicit 1-based order (author_order) via
-- WITH ORDINALITY -- the intermediate/marts layers need an actual sortable
-- position, not just OpenAlex's coarse "first"/"middle"/"last" label.
with source as (

    select arxiv_id, payload
    from {{ source('raw', 'openalex_works') }}

),

unnested as (

    select
        source.arxiv_id,
        au.value as authorship,
        au.ordinality as author_order
    from source,
        lateral jsonb_array_elements(source.payload -> 'authorships') with ordinality as au (value, ordinality)

)

select
    arxiv_id,
    author_order::int as author_order,
    authorship -> 'author' ->> 'id' as author_openalex_id,
    coalesce(
        nullif(authorship -> 'author' ->> 'display_name', ''),
        nullif(authorship ->> 'raw_author_name', '')
    ) as author_display_name,
    authorship ->> 'author_position' as author_position_label,
    (authorship ->> 'is_corresponding')::boolean as is_corresponding,
    nullif(authorship -> 'author' ->> 'orcid', '') as orcid,
    authorship -> 'institutions' -> 0 ->> 'display_name' as primary_institution_name,
    authorship -> 'institutions' -> 0 ->> 'country_code' as primary_institution_country
from unnested

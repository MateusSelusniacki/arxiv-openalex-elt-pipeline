-- Grain: one row per (paper, author) pair -- resolves the paper<->author
-- many-to-many relationship between dim_paper and dim_author.
with authors as (

    select * from {{ ref('int_paper_authors') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['arxiv_id']) }} as paper_sk,
    {{ dbt_utils.generate_surrogate_key(['author_natural_key']) }} as author_sk,
    author_order,
    is_corresponding
from authors

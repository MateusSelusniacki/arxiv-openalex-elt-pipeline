-- Singular data test spanning two fact tables: OpenAlex's counts_by_year is
-- a rolling recent-years window, so summing it for a paper can legitimately
-- fall short of that paper's lifetime cited_by_count (older citations,
-- outside the window) -- but it should never exceed it. A generic
-- column-level test can't express a cross-fact-table invariant like this.
-- Passes when it returns zero rows.
with yearly_totals as (

    select paper_sk, sum(citations_in_year) as citations_in_window
    from {{ ref('fact_paper_citations_yearly') }}
    group by paper_sk

)

select
    yearly_totals.paper_sk,
    yearly_totals.citations_in_window,
    snapshot.cited_by_count
from yearly_totals
inner join {{ ref('fact_paper_snapshot') }} as snapshot using (paper_sk)
where yearly_totals.citations_in_window > snapshot.cited_by_count

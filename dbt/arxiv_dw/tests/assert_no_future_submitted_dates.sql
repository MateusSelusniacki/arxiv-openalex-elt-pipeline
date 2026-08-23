-- Singular data test: a paper can't have been submitted to arXiv in the
-- future. Column-level generic tests (not_null, accepted_range, ...) can't
-- express this cross-check against the current date, hence a standalone
-- singular test. Passes when it returns zero rows.
select arxiv_id, submitted_date
from {{ ref('dim_paper') }}
where submitted_date > current_date

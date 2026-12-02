-- One row per open grant opportunity, newest load wins.
with ranked as (
    select
        *,
        row_number() over (partition by opportunity_number order by loaded_at desc) as recency
    from {{ ref('stg_specstream_grants') }}
    where opportunity_number is not null
)
select
    opportunity_number,
    title,
    agency,
    eligible_applicants,
    posted_on,
    closes_on,
    award_ceiling,
    total_funding,
    source_url
from ranked
where recency = 1

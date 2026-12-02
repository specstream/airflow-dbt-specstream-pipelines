-- Open and forecast federal grant opportunities from https://specstream.ai/data/grants
select
    row_id,
    {{ json_text('payload', 'Opportunity number') }} as opportunity_number,
    {{ json_text('payload', 'Title') }} as title,
    {{ json_text('payload', 'Status') }} as status,
    {{ json_text('payload', 'Agency') }} as agency,
    {{ json_text('payload', 'Eligible applicants') }} as eligible_applicants,
    {{ safe_date(json_text('payload', 'Posted')) }} as posted_on,
    {{ safe_date(json_text('payload', 'Closes')) }} as closes_on,
    {{ safe_number(json_text('payload', 'Award ceiling')) }} as award_ceiling,
    {{ safe_number(json_text('payload', 'Total funding')) }} as total_funding,
    {{ json_text('payload', 'Source') }} as source_url,
    loaded_at
from {{ source('raw', 'specstream_rows') }}
where page like '/data/grants%'

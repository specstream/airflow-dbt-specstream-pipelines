-- Private foundations and their grants, from each one's latest Form 990-PF: https://specstream.ai/data/funders
select
    row_id,
    {{ json_text('payload', 'EIN') }} as ein,
    {{ json_text('payload', 'Foundation') }} as foundation,
    {{ json_text('payload', 'City') }} as city,
    {{ json_text('payload', 'State') }} as state,
    {{ safe_number(json_text('payload', 'Assets')) }} as assets,
    {{ safe_number(json_text('payload', 'Grants paid in latest year')) }} as grants_paid,
    {{ safe_number(json_text('payload', 'Typical grant')) }} as typical_grant,
    {{ json_text('payload', 'Causes funded') }} as causes_funded,
    {{ json_text('payload', 'Tax year') }} as tax_year,
    {{ json_text('payload', 'Source') }} as source_url,
    loaded_at
from {{ source('raw', 'specstream_rows') }}
where page like '/data/funders%'

-- US nonprofits from the IRS Exempt Organizations Business Master File: https://specstream.ai/data/nonprofits
select
    row_id,
    {{ json_text('payload', 'EIN') }} as ein,
    {{ json_text('payload', 'Name') }} as name,
    {{ json_text('payload', 'City') }} as city,
    {{ json_text('payload', 'State') }} as state,
    {{ json_text('payload', 'NTEE code') }} as ntee_code,
    {{ json_text('payload', 'Cause') }} as cause,
    {{ json_text('payload', 'Subsection') }} as subsection,
    {{ json_text('payload', 'Ruling year') }} as ruling_year,
    {{ safe_number(json_text('payload', 'Revenue')) }} as revenue,
    {{ safe_number(json_text('payload', 'Assets')) }} as assets,
    {{ json_text('payload', 'Source') }} as source_url,
    loaded_at
from {{ source('raw', 'specstream_rows') }}
where page like '/data/nonprofits%'

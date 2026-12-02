-- NIH and NSF research awards: https://specstream.ai/data/research-funding
select
    row_id,
    {{ json_text('payload', 'Award ID') }} as award_id,
    {{ json_text('payload', 'Award') }} as award,
    {{ json_text('payload', 'Agency') }} as agency,
    {{ json_text('payload', 'Institute or division') }} as institute,
    {{ json_text('payload', 'Organization') }} as organization,
    {{ json_text('payload', 'State') }} as state,
    {{ safe_number(json_text('payload', 'Amount in window')) }} as amount_in_window,
    {{ safe_date(json_text('payload', 'Start')) }} as starts_on,
    {{ safe_date(json_text('payload', 'End')) }} as ends_on,
    {{ json_text('payload', 'Source') }} as source_url,
    loaded_at
from {{ source('raw', 'specstream_rows') }}
where page like '/data/research-funding%'

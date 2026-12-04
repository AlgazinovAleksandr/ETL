with prochitano as (
    select
        batch_id,
        row_number,
        jsonb_typeof(payload) as payload_type,
        case when jsonb_typeof(payload -> 'title') = 'string'
            then nullif(regexp_replace(payload ->> 'title', '^\s+|\s+$', '', 'g'), '')
        end as title,
        case when jsonb_typeof(payload -> 'category') = 'string'
            then nullif(lower(regexp_replace(payload ->> 'category', '^\s+|\s+$', '', 'g')), '')
        end as category,
        case when jsonb_typeof(payload -> 'brand') = 'string'
            then nullif(regexp_replace(payload ->> 'brand', '^\s+|\s+$', '', 'g'), '')
        end as brand,
        coalesce(jsonb_typeof(payload -> 'brand') in ('string', 'null'), true) as brand_ok,
        {{ catalog_number("payload ->> 'id'") }} as id_number,
        {{ catalog_number("payload ->> 'price'") }} as price,
        {{ catalog_number("payload ->> 'discountPercentage'") }} as discount_percentage,
        {{ catalog_number("payload ->> 'rating'") }} as rating,
        {{ catalog_number("payload ->> 'stock'") }} as stock_number,
        {{ catalog_number("payload #>> '{dimensions,width}'") }} as width,
        {{ catalog_number("payload #>> '{dimensions,height}'") }} as height,
        {{ catalog_number("payload #>> '{dimensions,depth}'") }} as depth
    from {{ source('raw', 'product_rows') }}
    where batch_id = '{{ var("batch_id") | replace("'", "''") }}'
), checked as (
    select
        *,
        case when id_number between 1 and 2147483647 and id_number = trunc(id_number)
            then id_number::integer
        end as product_id,
        case when stock_number between 0 and 2147483647 and stock_number = trunc(stock_number)
            then stock_number::integer
        end as stock
    from prochitano
)
select
    batch_id,
    row_number,
    product_id,
    title,
    category,
    brand,
    case when price between 0 and 9999999999.99 then price end as price,
    case when discount_percentage between 0 and 100 then discount_percentage end as discount_percentage,
    case when rating between 0 and 5 then rating end as rating,
    stock,
    case when width between 0 and 99999999.99 then width end as width,
    case when height between 0 and 99999999.99 then height end as height,
    case when depth between 0 and 99999999.99 then depth end as depth,
    payload_type,
    brand_ok
from checked

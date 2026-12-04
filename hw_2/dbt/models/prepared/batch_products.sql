select
    batch_id,
    row_number,
    product_id,
    title,
    category,
    brand,
    price::numeric(12, 2) as price,
    discount_percentage::numeric(5, 2) as discount_percentage,
    -- Скидка считается до округления цены, как в ДЗ1. Still no currency lore
    round(price * (1 - discount_percentage * 0.01), 2)::numeric(12, 2) as discounted_price,
    rating::numeric(3, 2) as rating,
    stock,
    width::numeric(10, 2) as width,
    height::numeric(10, 2) as height,
    depth::numeric(10, 2) as depth,
    -- Иначе SQL null тихо переживет каст и попытается прокрасться в ODS
    array_remove(array[
        case when payload_type is distinct from 'object' then 'payload' end,
        case when product_id is null then 'product_id' end,
        case when title is null then 'title' end,
        case when category is null then 'category' end,
        case when not brand_ok then 'brand' end,
        case when price is null then 'price' end,
        case when discount_percentage is null then 'discount_percentage' end,
        case when rating is null then 'rating' end,
        case when stock is null then 'stock' end,
        case when width is null then 'width' end,
        case when height is null then 'height' end,
        case when depth is null then 'depth' end
    ], null) as invalid_fields
from {{ ref('stg_catalog_products') }}

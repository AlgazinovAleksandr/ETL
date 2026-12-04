select batch_id, row_number, product_id, invalid_fields
from {{ ref('batch_products') }}
where cardinality(invalid_fields) > 0

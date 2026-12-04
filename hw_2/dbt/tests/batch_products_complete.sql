with expected as (
    select '{{ var("batch_id") | replace("'", "''") }}' as batch_id
), prepared as (
    select batch_id, count(*) as row_count
    from {{ ref('batch_products') }}
    group by batch_id
)
select expected.batch_id, registry.row_count as raw_row_count, prepared.row_count as prepared_row_count
from expected
left join {{ source('raw', 'catalog_batches') }} as registry using (batch_id)
left join prepared using (batch_id)
where registry.row_count is null
   or registry.row_count <= 0
   or prepared.row_count is distinct from registry.row_count

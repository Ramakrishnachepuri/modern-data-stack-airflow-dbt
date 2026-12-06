select vendor_id, vendor_name from {{ ref('stg_reference__vendors') }}

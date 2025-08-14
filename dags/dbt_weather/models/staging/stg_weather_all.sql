select * from {{ ref('stg_tanta') }}
union all
select * from {{ ref('stg_cairo') }}
union all
select * from {{ ref('stg_alex') }}

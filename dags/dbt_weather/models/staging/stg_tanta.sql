SELECT
  governate,
  temp as temperture,
  description as desc,
  humidity,
   current_timestamp() as reading_ts,
  to_date(current_timestamp()) as reading_date
  FROM {{ source('raw_data','TANTA_WEATHER') }}
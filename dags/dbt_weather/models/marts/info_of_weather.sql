select
    governate,
    reading_date,        
    round(avg(temperture), 2) as avg_temp,      
    min(temperture) as min_temp,                
    max(temperture) as max_temp,               
    round(avg(humidity), 2) as avg_humidity,
    count(*) as readings_count,               
    any_value(desc) as common_weather  
from {{ ref('stg_weather_all') }}
group by governate, reading_date

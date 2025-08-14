import requests
import pandas as pd
import os
from datetime import datetime,timedelta
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
import snowflake.connector
from airflow.operators.bash import BashOperator

dbt_project_path="/usr/local/airflow/dags/dbt_weather"
def fetch_weather(governate, filename):
    api_key = '37464bcd0b1df65c885da6e05f995120'
    url = f'https://api.openweathermap.org/data/2.5/weather?q={governate}&appid={api_key}&units=metric'
    response = requests.get(url)
    data = response.json()

    
    if response.status_code == 200 and "main" in data:
        temp = data["main"]["temp"]
        description = data["weather"][0]["description"]
        humidity = data["main"]["humidity"]

        new_data = pd.DataFrame([{
            "governate": governate,
            "temp": temp,
            "description": description,
            "humidity": humidity
        }])

        file_path = f'/usr/local/airflow/include/{filename}'
        
        
        if os.path.exists(file_path):
            old_data = pd.read_csv(file_path)
            combine_data = pd.concat([old_data, new_data], ignore_index=True)
        else:
            combine_data = new_data

        combine_data.to_csv(file_path, encoding="utf-8-sig", index=False)
def connect_to_snoflake():
    conn = snowflake.connector.connect(
        user='DBT_MOMEN',
        password='dbt_password',  # تأكد إنها الباسورد الصح
        account='bl16247.me-central2.gcp',  # من غير .snowflakecomputing.com
        warehouse='WEATHER_DW',
        database='WEATHER_DB',
        schema='RAW',
        role='ACCOUNTADMIN'
    ) 
    cs=conn.cursor()

    try:
        cs.execute("PUT file:///usr/local/airflow/include/Alex_weather.csv @WEATHER_STAGE/Alex_weather.csv OVERWRITE=TRUE")
        cs.execute("PUT file:///usr/local/airflow/include/cairo_weather.csv @WEATHER_STAGE/cairo_weather.csv OVERWRITE=TRUE")
        cs.execute("PUT file:///usr/local/airflow/include/tanta_weather.csv @WEATHER_STAGE/tanta_weather.csv OVERWRITE=TRUE")

        cs.execute(''' COPY INTO RAW.ALEX_WEATHER
                   FROM @WEATHER_STAGE/Alex_weather.csv
                   FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1)


''')
        
        cs.execute(''' COPY INTO RAW.CAIRO_WEATHER
                   FROM @WEATHER_STAGE/cairo_weather.csv
                   FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1)


''')
        cs.execute(''' COPY INTO RAW.TANTA_WEATHER
                   FROM @WEATHER_STAGE/tanta_weather.csv
                   FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1)


''')
        print("تم رفع البيانات بنجاح الى snowflake")

    except Exception as e:
        print("حدث خطا اثناء نقل البيانات الى snowflake")
        print("تفاصيل الخطا",e)
    finally:
        cs.close()
        conn.close()
local_tz='Africa/Cairo'
with DAG(
    dag_id='weather_dag',
    description='this dag is to fetch data of weather',
    start_date= pendulum.datetime(2025,8,12,tz=local_tz),
    schedule='0 0 * * *',
    catchup=False,
    dagrun_timeout=timedelta(minutes=45))as dag:
    task_of_fetch_tantaweather_data=PythonOperator(
        task_id="tanta_weather_data",
        python_callable=fetch_weather,
        op_args=["Tanta","tanta_weather.csv"]
    )
task_of_fetch_cairoweather_data=PythonOperator(
        task_id="cairo_weather_data",
        python_callable=fetch_weather,
        op_args=["Cairo", "cairo_weather.csv"]

    )
task_of_fetch_alexweather_data=PythonOperator(
        task_id="alex_weather_data",
        python_callable=fetch_weather,
        op_args=["Alex","Alex_weather.csv"]

    )
task_of_load_data_to_snowflake=PythonOperator(
    task_id='load_data_into_snowflake',
    python_callable=connect_to_snoflake
)    
task_of_dbt_run=BashOperator(
    task_id='run_dbt',
    bash_command=f"cd {dbt_project_path} && dbt run --profiles-dir {dbt_project_path}"
)
task_of_fetch_tantaweather_data>>task_of_fetch_cairoweather_data>>task_of_fetch_alexweather_data>>task_of_load_data_to_snowflake>>task_of_dbt_run

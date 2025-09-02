#  Weather Data Pipeline

##  Overview
This project automates the collection, storage, and transformation of **weather data** from the OpenWeather API.  
The pipeline is fully orchestrated using **Apache Airflow**, with data stored in **Snowflake** and transformed using **dbt**.

---

##  Tech Stack
- **Python** (Requests, Pandas)  
- **Apache Airflow** (orchestration)  
- **Snowflake** (data warehouse)  
- **dbt** (data transformation & quality checks)  

---

##  Workflow
1. Fetch weather data for:
   - Cairo  
   - Tanta  
   - Alexandria  
2. Save results into CSV files (`/include/`).  
3. Upload data into **Snowflake RAW tables**.  
4. Use **dbt** to clean, transform, and model the data.  
5. Orchestrate everything end-to-end with **Airflow DAG**.  

---

##  Pipeline Diagram
![Weather Pipeline](./images/weather_pipeline.png)  

## 🚀 Run the Pipeline
 1. Start Airflow
astro dev start

2. Trigger DAG
  Go to Airflow UI
  Trigger DAG named: weather_dag
3. Run dbt
 cd dags/dbt_weather
dbt run --profiles-dir .








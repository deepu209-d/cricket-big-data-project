# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Import the Required Library
 import requests
 import json
 from pyspark.sql.functions import *
 from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,create catalog ,schema and volume
spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.default")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.cricket_api_project")

base_path='/Volumes/workspace/default/cricket_api_project'

# COMMAND ----------

# DBTITLE 1,CALLING Cricket API
API_KEY='c1567b46-cf99-4867-9756-333ef0dd5ef4'
API_URL=f"https://api.cricapi.com/v1/countries?apikey=c1567b46-cf99-4867-9756-333ef0dd5ef4&offset=0"

response =requests.get(API_URL)
response.raise_for_status()

api_data = response.json()
print(api_data.keys())

print(json.dumps(api_data, indent= 2)[:2000])

# COMMAND ----------

# DBTITLE 1,SAVE RAW API Response in the Volumes
raw_file_path=f'{base_path}/current_matches_raw.json'

with open(raw_file_path,'w')as file:
    json.dump(api_data,file)


    print("RAW API data is saved at the :",raw_file_path)

# COMMAND ----------

# DBTITLE 1,CREATE BRONZE LAYER DATAFRAME OR TABLE
bronze_data=[{
    "source_api":API_URL,
    "raw_json":json.dumps(api_data),
    "ingestion_time":None
}]


from pyspark.sql.types import *
bronze_schema=StructType([
 StructField("source_api",StringType(),True),
 StructField("raw_json",StringType(),True),
 StructField("ingestion_time",TimestampType(),True)
])

from pyspark.sql import functions as F
from pyspark.sql.types import *
bronze_df=spark.createDataFrame(bronze_data,bronze_schema)\
    .withColumn("ingestion_time",F.current_timestamp())

display(bronze_df)

# COMMAND ----------

# DBTITLE 1,Save the bronze Table
bronze_df.write\
    .format('delta')\
    .mode('overwrite')\
    .saveAsTable("workspace.default.cricket_bronze_current_matches")
             
print("BRONZE TABLE CREATED SUCCESSFULLY")


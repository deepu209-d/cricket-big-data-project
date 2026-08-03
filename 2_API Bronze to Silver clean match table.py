# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Importing Libraries
 import json
 from pyspark.sql.functions import *
 from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,Read the bronze  Table
import json

bronze_df = spark.table("workspace.default.cricket_bronze_current_matches")


raw_json=bronze_df.select("raw_json").collect()[0]['raw_json']
api_data=json.loads(raw_json)

matches=api_data.get("data",[])

print("Total matches Found:",len(matches))
print(matches[0] if len(matches) > 0 else "NO MATCHES FOUND")

# COMMAND ----------

# DBTITLE 1,extract only the useful Fields
silver_rows = []

for match in matches:
    teams = match.get("teams",[])
    score = match.get("score",[])
    
    
    
    score_1 = None
    score_2 = None

    if len(score) > 0:
        s1 = score[0]
        score_1 = f"{s1.get('r', 0)}/{s1.get('w', 0)} in {s1.get('o', 0)} overs"

    if len(score) > 1:
        s2 = score[1]
        score_2 = f"{s2.get('r', 0)}/{s2.get('w', 0)} in {s2.get('o', 0)} overs"
        
    silver_rows.append({
        "match_id":match.get("id"),
        "match_name":match.get("name"),
        
    })

print("silver rows prepared",len (silver_rows))  

# COMMAND ----------

# DBTITLE 1,Create a Structed schema for silver rows
silver_schema = StructType([
    StructField("match_id", StringType(), True),
    StructField("match_name", StringType(), True),
    
])

silver_df = spark.createDataFrame(silver_rows, silver_schema) \
    .withColumn("loaded_at", current_timestamp())


display(silver_df)
           


# COMMAND ----------

silver_df.write\
    .format ("delta")\
    .mode("overwrite")\
    .option("overwriteSchema", "true")\
    .saveAsTable("workspace.default.cricket_silver_current_matches")

print("silver Table created Successfully!!!")

# COMMAND ----------

spark.sql("SELECT * FROM workspace.default.cricket_silver_current_matches").display()

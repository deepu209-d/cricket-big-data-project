# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Importing Libraries
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,Read the Silver Layer
Silver_df = spark.table('workspace.default.cricket_silver_current_matches')
display(Silver_df)

# COMMAND ----------

# DBTITLE 1,Gold Analytics 1.match type Distribution
gold_match_type_df=Silver_df.groupBy('match_name').agg(count('*').alias('Total_matches'))
display(gold_match_type_df)


# COMMAND ----------

# DBTITLE 1,Gold Analytics 2: venue wise match count
gold_venue_df=Silver_df.groupby('match_id').agg(count('*').alias('Total_matches'))
display(gold_venue_df)

# COMMAND ----------

# DBTITLE 1,Final Analytics Queries
#match overview
display(spark.sql("SELECT * FROM workspace.default.cricket_silver_current_matches "))

# COMMAND ----------

# DBTITLE 1,Cell 6
# MAGIC %sql
# MAGIC select count(*) as Total_matches,
# MAGIC count(distinct match_name) AS total_match_names,
# MAGIC count(distinct match_id) as total_match_ids
# MAGIC from workspace.default.cricket_silver_current_matches

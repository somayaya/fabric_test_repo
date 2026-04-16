# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c736dbd2-eb9c-402c-a5e5-cd0552c1e662",
# META       "default_lakehouse_name": "BRONZE_LKS",
# META       "default_lakehouse_workspace_id": "412c5e26-7402-4e37-b9d7-38f5376efd08",
# META       "known_lakehouses": [
# META         {
# META           "id": "c736dbd2-eb9c-402c-a5e5-cd0552c1e662"
# META         },
# META         {
# META           "id": "96cfe9ba-c876-448f-9727-0733a6cafe49"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Notebook Parameters 

# PARAMETERS CELL ********************

# Parameters
bronze_lhs = ""
silver_lhs = ""
workspace = ""
table_name = ""
target_table_name = ""
id_columns =""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Bronze & Silver table Paths

# CELL ********************

# table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Tables/{table_name}"
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{silver_lhs}/Tables/{target_table_name}"

# target_file_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{silver_lhs}/Files/{target_table_name}"
# source_df = spark.read.format("delta").load(table_path)
# source_df.write.format("delta").mode("overwrite").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Truncate Insert Logic

# CELL ********************

from delta.tables import *


def merge_data(spark, target_table_path, table_name):
    # remember to empty the silver tables before first run
    # deltaTableUpdates = spark.read.format("delta").load(table_path)
    deltaTableUpdates = spark.sql(f"SELECT * FROM BRONZE_LKS.VW_{table_name}")

    # spark.conf.set('spark.sql.parquet.vorder.enabled', 'true')
    # spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled","true")
    
    # Insert data from the source table into the target table
    deltaTableUpdates.write.format("delta").mode("overwrite")\
    .save(target_table_path)
    # .option("parquet.vorder.enabled ","true")\
    
merge_data(spark, target_table_path, table_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Optimize and collect table Statstics 

# CELL ********************

#
#
# # TODO: OPTIMIZE AND ZORDER TO THE WRITTEN TABLE
# # throws exception : AnalysisException: ANALYZE TABLE is not supported for v2 tables.
#
#
# def collect_table_statstics(spark, table_name):
    
#     # Construct the SQL query dynamically
#     analyze_query = f"ANALYZE TABLE LKS_SILVER.{table_name} COMPUTE STATISTICS FOR ALL COLUMNS;"
#     print(analyze_query)

#     # Execute the SQL query
#     spark.sql(analyze_query)


# # Call the collect_table_statstics function with dynamic parameters
# collect_table_statstics(spark, target_table_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# def analyze_table(spark, table_name):
#     # Get the list of columns for the table
#     columns = spark.sql(f"DESCRIBE {table_name}").select("col_name").rdd.map(lambda row: row[0]).collect()
#     print(columns)

#     # Construct and execute the ANALYZE TABLE command for each column
#     for column in columns:
#         analyze_query = f"ANALYZE TABLE LKS_SILVER.{table_name} COMPUTE STATISTICS FOR COLUMNS {column}"
#         spark.sql(analyze_query)

# analyze_table(spark, target_table_name)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

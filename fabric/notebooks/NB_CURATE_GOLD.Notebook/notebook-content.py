# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "96cfe9ba-c876-448f-9727-0733a6cafe49",
# META       "default_lakehouse_name": "SILVER_LKS",
# META       "default_lakehouse_workspace_id": "412c5e26-7402-4e37-b9d7-38f5376efd08",
# META       "known_lakehouses": [
# META         {
# META           "id": "96cfe9ba-c876-448f-9727-0733a6cafe49"
# META         },
# META         {
# META           "id": "d7e2f088-7c84-4e1e-88cb-0ca913847d00"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Notebook Paramters

# PARAMETERS CELL ********************

# Parameters
target_object_name = ""
workspace = ""
destination_lhs = ""
source_lhs = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Silver & Gold table Paths

# CELL ********************

# table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{silver_lhs}/Tables/{table_name}"
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{destination_lhs}/Tables/{target_object_name}"
# target_file_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{gold_lhs}/Files/{target_table_name}"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 
# ## Query Applying and storing Table

# CELL ********************

source_df = spark.sql(f"SELECT * FROM SILVER_LKS.VW_{target_object_name}")

spark.conf.set('spark.sql.parquet.vorder.enabled', 'true')
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled","true")

source_df.write.format("delta").mode("overwrite").option("overwriteSchema", "True").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#
#
# TODO: Extract the id columns needed for the zorder by and optimize 
# 
# # TODO: OPTIMIZE AND ZORDER TO THE WRITTEN TABLE , INDEX COLUMN 
# def optimize_table(spark, table_name,  id_columns):
    
#     # Construct the SQL query dynamically
#     optimize_query = f"OPTIMIZE LKS_GOLD.{table_name} ZORDER BY ({id_columns})"

#     # Execute the SQL query
#     spark.sql(optimize_query)

# # Call the optimize_table function with dynamic parameters
# optimize_table(spark, target_table_name, id_columns)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

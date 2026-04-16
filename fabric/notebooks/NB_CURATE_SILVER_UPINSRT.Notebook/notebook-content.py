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

# CELL ********************

# spark.conf.set('spark.sql.parquet.vorder.enabled', 'true')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Bronze & Silver table Paths 

# CELL ********************

table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Tables/{table_name}"
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{silver_lhs}/Tables/{target_table_name}"


# target_file_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{silver_lhs}/Files/{target_table_name}"
# source_df = spark.read.format("delta").load(table_path)
# source_df.write.format("delta").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Update Insert Logic

# CELL ********************

from delta.tables import *
from pyspark.sql.utils import AnalysisException

def merge_data(spark, table_path, target_path, table_name, id_columns):
   # Split the string by comma and strip whitespace from each item
   id_columns = [col.strip() for col in id_columns.split(",")]

   # Load the updates DataFrame
   dfUpdates = spark.sql(f"SELECT * FROM BRONZE_LKS.VW_{table_name}")

   try:
    deltaTable = DeltaTable.forPath(spark, target_path)
   except AnalysisException:
     # If the table doesn't exist, create it
     dfUpdates.write.format("delta").mode("overwrite").save(target_path)
     print(f"Delta table at path {target_path} created.")
     deltaTable = DeltaTable.forPath(spark, target_path)

   # Get the list of column names from dfUpdates
   update_columns = dfUpdates.columns

   # Generate column mappings dynamically
   update_mappings = {col: f"updates.{col}" for col in update_columns}

   # Generate the merge condition dynamically using the list of ID columns
   merge_condition = ' AND '.join([f'target.{col} = updates.{col}' for col in id_columns])

  #  # Optional Spark configs (good practice)
  #  spark.conf.set('spark.sql.parquet.vorder.enabled', 'true')
  #  spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")

   # Perform the merge
   deltaTable.alias('target') \
     .merge(
       dfUpdates.alias('updates'),
       merge_condition
     ) \
     .whenMatchedUpdate(set=update_mappings) \
     .whenNotMatchedInsert(values=update_mappings) \
     .execute()

# Usage
merge_data(spark, table_path, target_table_path, table_name, id_columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def optimize_table(spark, table_name,  id_columns):
    
    # Construct the SQL query dynamically
    optimize_query = f"OPTIMIZE SILVER_LKS.{table_name} ZORDER BY ({id_columns})"

    # Execute the SQL query
    spark.sql(optimize_query)

# Call the optimize_table function with dynamic parameters
# optimize_table(spark, target_table_name, id_columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# from delta.tables import *
# from pyspark.sql.functions import monotonically_increasing_id 


# delta_table = DeltaTable.forPath(spark, target_table_path)


# # Drop the specific column
# pk_column_name = f"PK_{target_table_name}_ID"
# selected_columns = [col for col in delta_table if col != pk_column_name]
# query = f"CREATE OR REPLACE TEMPORARY VIEW hamada AS SELECT {', '.join(selected_columns)} FROM LKS_SILVER.{target_table_name}"

# # Execute the query
# spark.sql(query)

# # Verify the view
# hamada = spark.sql("SELECT * FROM hamada")

# type(hamada)
# # Select the remaining columns
# # delta_table = delta_table.select(*selected_columns)

# # deltaTableUpdates = DeltaTable.forPath(spark, table_path)
# # dfUpdates = deltaTableUpdates.toDF()


# # update_columns = dfUpdates.columns

# # # Generate column mappings dynamically
# # update_mappings = {col: f"updates.{col}" for col in update_columns}

# # # Generate the merge condition dynamically using the list of ID columns
# # merge_condition = ' AND '.join([f'target.{col} = updates.{col}' for col in id_columns])

# delta_table.alias('target') \
#     .merge(
#         dfUpdates.alias('updates'),
#         merge_condition
#     ) \
#     .whenMatchedUpdate(set=update_mappings) \
#     .whenNotMatchedInsert(values=update_mappings) \
#     .execute()


##########################################################################
# from pyspark.sql import SparkSession
# from pyspark.sql.functions import col, when

# # Initialize SparkSession
# spark = SparkSession.builder \
#     .appName("example") \
#     .getOrCreate()

# # Load the Delta table and updates DataFrame
# delta_table_path = "path_to_your_delta_table"
# delta_table = spark.read.format("delta").load(delta_table_path)
# dfUpdates = spark.read.format("delta").load("path_to_your_updates_table")  # Assuming updates are in another Delta table

# # Define the merge condition and update mappings
# merge_condition = "target.id = updates.id"  # Adjust based on your specific condition
# update_mappings = {
#     "column1": "updates.column1",
#     "column2": "updates.column2"
#     # Add all the columns you need to update
# }

# # Extract column names for updates
# update_columns = list(update_mappings.keys())
# update_values = list(update_mappings.values())

# # Perform left join to identify matched and unmatched records
# joined_df = delta_table.alias("target").join(
#     dfUpdates.alias("updates"),
#     eval(merge_condition),
#     "left_outer"
# )

# # Update matched records
# updated_df = joined_df.withColumn(
#     "updated",
#     when(col("updates.id").isNotNull(), 1).otherwise(0)
# )

# for target_col, update_col in update_mappings.items():
#     updated_df = updated_df.withColumn(
#         target_col,
#         when(col("updated") == 1, col(update_col)).otherwise(col(f"target.{target_col}"))
#     )

# # Insert unmatched records
# new_records_df = dfUpdates.alias("updates").join(
#     delta_table.alias("target"),
#     eval(merge_condition),
#     "left_anti"
# )

# # Select final columns and combine updated and new records
# final_columns = delta_table.columns
# final_df = updated_df.select(final_columns).union(new_records_df.select(final_columns))

# # Overwrite the Delta table with the final DataFrame
# final_df.write.format("delta").mode("overwrite").save(delta_table_path)
###################################################################################

# from delta.tables import *
# from pyspark.sql.functions import monotonically_increasing_id 

# # deltaTable = DeltaTable.forPath(spark, target_table_path)
# deltaTableUpdates = DeltaTable.forPath(spark, table_path)
# dfUpdates = deltaTableUpdates.toDF()
# dfUpdates.createOrReplaceTempView("source_data")

# # Split the string by comma and strip whitespace from each item
# id_columns = [col.strip() for col in id_columns.split(",")]

# # source_df = spark.sql(source_query)
# # source_df.createOrReplaceTempView("source_data")

# # Get the list of column names from dfUpdates
# update_columns = dfUpdates.columns

# # Generate column mappings dynamically
# update_mappings = {col: f"updates.{col}" for col in update_columns}

# # Generate the merge condition dynamically using the list of ID columns
# merge_condition = ' AND '.join([f'target.{col} = source.{col}' for col in id_columns])

# pk_column_name = f"PK_{target_table_name}_ID"

# # merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in primary_key.split(",")])
# update_expr = ", ".join([f"target.{col} = source.{col}" for col in update_columns])
# insert_expr = ", ".join([f"source.{col}" for col in dfUpdates.columns])

# merge_statement = f"""
# MERGE INTO LKS_SILVER.{target_table_name} AS target
# USING source_data AS source
# ON {merge_condition}
# WHEN MATCHED THEN
# UPDATE SET {update_expr},PK_{target_table_name}_ID = PK_{target_table_name}_ID 
# WHEN NOT MATCHED THEN
# INSERT ({', '.join(dfUpdates.columns)})
# VALUES ({insert_expr}) 
# """
# print(merge_statement)

# spark.sql(merge_statement)
# ############################### Attempt for Views ###############################
# query = f"CREATE OR REPLACE TEMPORARY VIEW hamada AS SELECT {', '.join(selected_columns)} FROM LKS_SILVER.{target_table_name}"
# # Execute the query
# spark.sql(query)

# # Verify the view
# spark.sql("SELECT * FROM hamada").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

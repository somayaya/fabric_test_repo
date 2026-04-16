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
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

table_name = ""
metadata = ""
bronze_lhs = ""
workspace = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Tables/{table_name}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from pyspark.sql.types import StructType,StructField,IntegerType,StringType
from pyspark.sql import Row

parsed_json = json.loads(metadata)

# # Extract the target_object_name values
tables = [item['target_object_name'] for item in parsed_json]

# # Initialize an empty list to store Rows
rows = []

# # Iterate over the list of tables and generate a DataFrame with the max TXID for each
for table in tables:
  try:
    table_name = table.split('.')[-1]  # Extract table name without the schema
    if table_name in("COUNTRYCODES","USERS"):
      continue 
    max_txid = spark.sql(f"SELECT MAX(TXID) as max_txid FROM SILVER_LKS.{table}").collect()[0][0]
    # Ensure that the max_txid is cast to an integer
    rows.append(Row(table_name, int(max_txid)))
  except TypeError :
    continue

# Create DataFrame from Rows
final_df = (
  spark.createDataFrame(
  rows, 
  schema=StructType(
          fields=[
             StructField("TABLE", StringType()),
             StructField("M_TXID", IntegerType())]
             )
             )
    )
display(final_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#final_df.write.format("delta").mode("overwrite").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark.sql.utils import AnalysisException

try:
    # Read the existing Delta table
    delta_table = DeltaTable.forPath(spark, target_table_path)

    # Perform merge 
    delta_table.alias("target").merge(final_df.alias("source"),"target.TABLE = source.TABLE")\
                               .whenMatchedUpdate(set={"M_TXID": "source.M_TXID"})\
                               .whenNotMatchedInsert(values={"TABLE": "source.TABLE","M_TXID": "source.M_TXID"})\
                               .execute()

except AnalysisException:
    # If table does not exist
    final_df.write.format("delta").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

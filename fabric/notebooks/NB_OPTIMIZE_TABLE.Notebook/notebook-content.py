# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ac3eef0b-018d-453f-aec2-26e61bc5e19a",
# META       "default_lakehouse_name": "SILVER_LKS",
# META       "default_lakehouse_workspace_id": "412c5e26-7402-4e37-b9d7-38f5376efd08",
# META       "known_lakehouses": [
# META         {
# META           "id": "ac3eef0b-018d-453f-aec2-26e61bc5e19a"
# META         },
# META         {
# META           "id": "e8e85b6d-0120-4996-8173-c33b49710096"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# MAGIC %%configure -f
# MAGIC { 
# MAGIC             "defaultLakehouse":{
# MAGIC                 "name":{
# MAGIC                       "parameterName": "default",
# MAGIC                       "defaultValue": "default"
# MAGIC                     },
# MAGIC                 "id":{
# MAGIC                       "parameterName": "lakehouse",
# MAGIC                       "defaultValue": ""
# MAGIC                     },
# MAGIC                 "workspaceId":{
# MAGIC                      "parameterName": "workspace",
# MAGIC                      "defaultValue": ""
# MAGIC                     } 
# MAGIC             }
# MAGIC             
# MAGIC }


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# {
#     "parameterName": "id_columns",
#     "defaultValue": ""
# }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# mssparkutils.fs.mount(f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}", "/lakehouse/default") #mountPoint such as '/lakehouse/default'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}/Tables/dbo/{target_object_name}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def optimize_table(spark, target_object_name,  id_columns,table_path):
    
    # Construct the SQL query dynamically
    optimize_query = f"OPTIMIZE {target_object_name} ZORDER BY ({id_columns})"

    # Execute the SQL query
    spark.sql(optimize_query)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def optimize_table_vorder(spark, target_object_name, table_path):
    
    # Construct the SQL query dynamically
    optimize_query = f"OPTIMIZE {target_object_name} VORDER;"

    # Execute the SQL query
    spark.sql(optimize_query)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# if id_columns:
#     # Call the optimize_table function with dynamic parameters
#     optimize_table(spark, target_table_name, id_columns)
# else:
    # Call the optimize_table function with dynamic parameters
optimize_table_vorder(spark, target_object_name,table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

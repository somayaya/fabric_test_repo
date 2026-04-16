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
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Notebook Parameters

# PARAMETERS CELL ********************

# Parameters
YEAR=""
MONTH=""
DAY=""
HOUR=""
file_name = ""
file_format = ""
folder_name = ""
table_name = ""
target_folder = ""
bronze_lhs = ""
workspace = ""
fact_flag = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Read Files

# CELL ********************

# Define the base folder path
base_folder_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Files/{target_folder}/{folder_name}/"

# Get a list of YEAR folders
year_folders = [file.name for file in notebookutils.fs.ls(base_folder_path) if file.isDir and file.name.startswith("YEAR")]
years = [int(s.split("=")[1]) for s in year_folders]
max_year = max(years)

# Get a list of MONTH folders in the maximum YEAR folder
month_folder_path = base_folder_path + f"YEAR={max_year}/"
month_folders = [file.name for file in notebookutils.fs.ls(month_folder_path) if file.isDir and file.name.startswith("MONTH")]
months = [int(s.split("=")[1]) for s in month_folders]
max_month = f"{max(months):02d}"  # Ensure two-digit format

# Get a list of DAY folders in the maximum MONTH folder
day_folder_path = month_folder_path + f"MONTH={max_month}/"
day_folders = [file.name for file in notebookutils.fs.ls(day_folder_path) if file.isDir and file.name.startswith("DAY")]
days = [int(s.split("=")[1]) for s in day_folders]
max_day = f"{max(days):02d}"  # Ensure two-digit format

# Construct the path up to the DAY folder
folder_path = day_folder_path + f"DAY={max_day}/"

# Check if HOUR folders exist in the maximum DAY folder
hour_folders = [file.name for file in notebookutils.fs.ls(folder_path) if file.isDir and file.name.startswith("HOUR")]
if hour_folders:
    hours = [int(s.split("=")[1]) for s in hour_folders]
    max_hour = f"{max(hours):02d}"  # Ensure two-digit format
    # Construct the final file path including the HOUR folder
    file_path = folder_path + f"HOUR={max_hour}/"
else:
    # Construct the final file path up to the DAY folder
    file_path = folder_path
print(file_path)
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Tables/{folder_name}"
# target_table_path = base_folder_path+"DELTA_TABLE/"
# Load the data
delta_df = spark.read.format(file_format).load(file_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

delta_df= delta_df.dropDuplicates()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import  row_number, monotonically_increasing_id , concat , lit
from pyspark.sql.window import Window
if fact_flag == "0":
    delta_df =   delta_df.withColumn(f"PK_{table_name}_ID",concat(
        lit(YEAR),
        lit(MONTH),
        lit(DAY),
        row_number().over(Window.orderBy(monotonically_increasing_id()))
    ).cast("bigint"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write Bronze Lakehouse Tables

# CELL ********************

spark.sql(f" DROP TABLE IF EXISTS BRONZE_LKS.{table_name};")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

delta_df.write.format("delta").mode("overwrite").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

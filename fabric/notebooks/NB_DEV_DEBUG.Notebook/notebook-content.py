# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d7e2f088-7c84-4e1e-88cb-0ca913847d00",
# META       "default_lakehouse_name": "GOLD_LKS",
# META       "default_lakehouse_workspace_id": "412c5e26-7402-4e37-b9d7-38f5376efd08",
# META       "known_lakehouses": [
# META         {
# META           "id": "d7e2f088-7c84-4e1e-88cb-0ca913847d00"
# META         },
# META         {
# META           "id": "96cfe9ba-c876-448f-9727-0733a6cafe49"
# META         },
# META         {
# META           "id": "c736dbd2-eb9c-402c-a5e5-cd0552c1e662"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Get table schema and format as single record
def describe_table_as_single_record(table_name):
    """
    Retrieves table schema information and returns it as a single record string.
    
    Parameters:
    table_name (str): Fully qualified table name
    
    Returns:
    str: Formatted table schema as a single record
    """
    # Get table schema
    schema_df = spark.sql(f"DESCRIBE TABLE {table_name}")
    
    # Convert to single record format
    result_parts = []
    for row in schema_df.collect():
        col_name = row['col_name']
        data_type = row['data_type']
        comment = row['comment'] if row['comment'] else 'No comment'
        
        result_parts.append(f"{col_name}: {data_type} ({comment})")
    
    # Join all parts with semicolons to create a single record
    single_record = "; ".join(result_parts)
    
    return f"TABLE SCHEMA FOR {table_name}: {single_record}"

# Execute the function
table_name = "SILVER_LKS.FCT_UNITEVOLSTORAGE"
result = describe_table_as_single_record(table_name)
print(result)

# Alternative approach using pandas for more control over formatting
def describe_table_as_single_record_pandas(table_name):
    """
    Alternative approach using pandas to format table schema as a single record
    """
    # Get table schema
    schema_df = spark.sql(f"DESCRIBE TABLE {table_name}").toPandas()
    
    # Create a single string with all column information
    columns_info = []
    for _, row in schema_df.iterrows():
        col_info = f"{row['col_name']}:{row['data_type']}"
        if row['comment'] and str(row['comment']).strip():
            col_info += f" [{row['comment']}]"
        columns_info.append(col_info)
    
    return f"TABLE {table_name} COLUMNS: {', '.join(columns_info)}"

# Execute the alternative function
alt_result = describe_table_as_single_record_pandas(table_name)
print("\nALTERNATIVE FORMAT:")
print(alt_result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC import pandas as pd
# MAGIC 
# MAGIC # Load the .xlsx file from 
# MAGIC lakehouse_path = 'abfss://412c5e26-7402-4e37-b9d7-38f5376efd08@onelake.dfs.fabric.microsoft.com/af7c0cd2-e08c-41ee-a160-1eb91a31a699/Files/metadata _adstat kept.xlsx'  # Replace with your actual path
# MAGIC df = pd.read_excel(lakehouse_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df)
# Define the path for saving in Built-in storage
builtin_path = './builtin/metadata _adstat kept.xlsx'  # Adjust path as needed

# Write DataFrame to a new Excel file in Built-in storage
df.to_excel(builtin_path, index=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import uuid
from collections import defaultdict
import re

def process_tmdl_file(input_file_path, output_file_path):
    # Read the input file
    with open(input_file_path, 'r', encoding='utf-8') as file:
        content = file.read()

    # Find all lineage tags in the file
    lineage_tag_pattern = r'lineageTag:\s*([0-9a-fA-F-]{36})'
    tags_with_positions = []
    
    # Store tags with their positions in the content
    for match in re.finditer(lineage_tag_pattern, content):
        tag = match.group(1)
        start_pos = match.start(0)
        end_pos = match.end(0)
        tags_with_positions.append((tag, start_pos, end_pos))

    # Identify duplicates
    tag_counts = defaultdict(list)
    for index, (tag, _, _) in enumerate(tags_with_positions):
        tag_counts[tag].append(index)

    duplicates = {tag: indices for tag, indices in tag_counts.items() if len(indices) > 1}
    
    if not duplicates:
        print("No duplicate lineage tags found.")
        return content

    # Generate new GUIDs for duplicates (except the first occurrence)
    updated_content = content
    changes_made = []
    
    for tag, indices in duplicates.items():
        # Process all except the first occurrence
        for index in indices[1:]:  # Changed from indices[:-1] to indices[1:]
            old_tag = tags_with_positions[index][0]
            start_pos = tags_with_positions[index][1]
            end_pos = tags_with_positions[index][2]
            
            # Generate new GUID
            new_guid = str(uuid.uuid4())
            
            # Replace the old tag with new one in the content
            updated_content = (
                updated_content[:start_pos] + 
                f"lineageTag: {new_guid}" + 
                updated_content[end_pos:]
            )
            
            # Update subsequent positions
            position_shift = len(new_guid) - len(old_tag)
            for i in range(index + 1, len(tags_with_positions)):
                curr_tag, curr_start, curr_end = tags_with_positions[i]
                tags_with_positions[i] = (curr_tag, curr_start + position_shift, curr_end + position_shift)
            
            changes_made.append(f"Changed {old_tag} to {new_guid}")

    # Write the updated content to a new file
    with open(output_file_path, 'w', encoding='utf-8') as file:
        file.write(updated_content)

    # Print results
    print("Duplicate lineage tags found and resolved:")
    for change in changes_made:
        print(change)
    print(f"\nUpdated content saved to: {output_file_path}")
    
    return updated_content

# Example usage
if __name__ == "__main__":
    # Replace these with your actual file paths
    input_file = "./builtin/_Measure.tmdl"
    output_file = "./builtin/_Measure_modified.tmdl"
    
    try:
        process_tmdl_file(input_file, output_file)
    except FileNotFoundError:
        print(f"Error: Input file '{input_file}' not found.")
        # Example content for testing if file not provided
        example_content = """
        measure 'machine Load_Color (Y+1)' = ```
            VAR LoadValue = [Load % (Y+1)]
            RETURN
                SWITCH(
                    TRUE(),
                    LoadValue > 1, "#FF0000",
                    LoadValue > 0.9, "#FCAC0C",
                    BLANK()
                )
                """

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd
# Load data into pandas DataFrame from f"{notebookutils.nbResPath}/builtin/xyz.json"
df = pd.read_json(f"{notebookutils.nbResPath}/builtin/xyz.json",typ="series")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC # Define the path for saving in Built-in storage
# MAGIC builtin_path = './builtin/customer_env_metadata.xlsx'  # Adjust path as needed
# MAGIC 
# MAGIC # Write DataFrame to a new Excel file in Built-in storage
# MAGIC df.to_excel(builtin_path, index=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("""
SELECT 
    PLWT.*,
    RC.PK_OPR_RESOURCES_ID AS FK_OPR_RESOURCES_ID,
    L.PK_OPR_TO_LOCATION_ID AS FK_OPR_TO_LOCATION_ID
FROM LKS_SILVER.OPR_RC_RESOURCEFACTWTRFL PLWT JOIN LKS_SILVER.OPR_RESOURCES  RC
    ON PLWT.RESOURCEID = RC.RESOURCEID
    JOIN LKS_SILVER.OPR_TO_LOCATION L
        ON L.LOCATIONID = RC.LOCATIONID
""")

display(df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC DESCRIBE HISTORY LKS_SILVER.OPR_PRODUCT 

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC # Function to count rows in each table
# MAGIC def count_rows(database):
# MAGIC     tables = spark.catalog.listTables(database)
# MAGIC     for table in tables:
# MAGIC         table_name = table.name
# MAGIC         row_count = spark.sql(f"SELECT COUNT(*) FROM {database}.{table_name}").collect()[0][0]
# MAGIC         print(f"Table: {table_name}, Row Count: {row_count}")
# MAGIC 
# MAGIC # Count rows in Bronze Lakehouse
# MAGIC print("Bronze Lakehouse:")
# MAGIC count_rows("LKS_BRONZE")
# MAGIC 
# MAGIC # Count rows in Silver Lakehouse
# MAGIC print("Silver Lakehouse:")
# MAGIC count_rows("LKS_SILVER")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import pandas as pd
from multiprocessing import Pool, cpu_count


def get_size_of_folder(folder_path):
    """
    Calculate the total size of all files in the given folder.

    Args:
    - folder_path (str): Path to the folder.

    Returns:
    - tuple: (folder_path, size in MB)
    """
    total_size = sum(
        os.path.getsize(os.path.join(dirpath, f)) 
        for dirpath, _, filenames in os.walk(folder_path) 
        for f in filenames
    )

    size_in_mb = total_size / (1024 * 1024)
    return folder_path, size_in_mb


def get_folder_sizes(base_path):
    """
    Get the sizes of all folders in the given base path.

    Args:
    - base_path (str): Base directory path.

    Returns:
    - DataFrame: DataFrame with columns 'Folder' and 'Size (MB)'.
    """
    folders = [
        os.path.join(base_path, folder) 
        for folder in os.listdir(base_path) 
        if os.path.isdir(os.path.join(base_path, folder))
    ]

    with Pool(cpu_count()) as p:
        sizes = p.map(get_size_of_folder, folders)

    df = pd.DataFrame(sizes, columns=['Folder', 'Size (MB)'])
    return df

## Return a pandas dataframe containing two columns Folder & Size (MB)
## This will scan the folders from the lakehouse mounted in the notebook
## Use File API path and not the ABFSS or https path

df = get_folder_sizes("/lakehouse/default/Files")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from notebookutils import mssparkutils

delta_table_path = f"abfss://394872b5-1dda-4892-bad3-fe5f915f59fa@onelake.dfs.fabric.microsoft.com/33998b1b-5470-4cfc-bd94-60b72a2ee61d/Files/DUPONT/fct_forecastitem/YEAR=2025/MONTH=01/DAY=12/"

# List all folders in the specified directory
folders = mssparkutils.fs.ls(delta_table_path)
for folder in folders:
    if folder.isDir:
        delta_table_name = folder.name
        print(f"Delta table is: {delta_table_name} ")
        # List all files in the specified folder
        files = mssparkutils.fs.ls(delta_table_path+delta_table_name)
        for file in files:
            if file.isFile:
                print(f"Parquet file {file.name}, last updated date is: {file.modifyTime} size is: {file.size / (1024 ** 2):.2f} MB")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT "F_FCT_FCTWATERFALL" AS TABLE, COUNT(*) AS NUMBER_OF_ROWS FROM LKS_GOLD.F_FCT_FCTWATERFALL 
UNION ALL 
SELECT "F_FCT_FCTFORECASTACCURACY", COUNT(*)  FROM LKS_GOLD.F_FCT_FCTFORECASTACCURACY 
UNION ALL 
SELECT "F_FCT_FCTEXTENDEDWTRFL", COUNT(*)  FROM LKS_GOLD.F_FCT_FCTEXTENDEDWTRFL 
UNION ALL 
SELECT "F_FCTWATERFALL", COUNT(*) FROM LKS_GOLD.F_FCTWATERFALL 
UNION ALL 
SELECT "F_FCTFORECASTACCURACY", COUNT(*) FROM LKS_GOLD.F_FCTFORECASTACCURACY  
UNION ALL 
SELECT "F_FCTEXTENDEDWTRFL", COUNT(*) FROM LKS_GOLD.F_FCTEXTENDEDWTRFL  

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_SILVER.UNIT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 'PUM' AS UNITID, 1 AS REPORTINGUNITNO, 0 AS REPORTINGCURRENCYNO
# MAGIC UNION ALL
# MAGIC SELECT 'BO', 2, 0
# MAGIC UNION ALL
# MAGIC SELECT 'BX', 3, 0
# MAGIC UNION ALL
# MAGIC SELECT 'CN', 4, 0
# MAGIC UNION ALL
# MAGIC SELECT 'CQ', 5, 0
# MAGIC UNION ALL
# MAGIC SELECT 'CT', 6, 0
# MAGIC UNION ALL
# MAGIC SELECT 'DR', 7, 0
# MAGIC UNION ALL
# MAGIC SELECT 'EA', 8, 0
# MAGIC UNION ALL
# MAGIC SELECT 'GAL', 9, 0
# MAGIC UNION ALL
# MAGIC SELECT 'GR', 10, 0
# MAGIC UNION ALL
# MAGIC SELECT 'JER', 11, 0
# MAGIC UNION ALL
# MAGIC SELECT 'KG', 12, 0
# MAGIC UNION ALL
# MAGIC SELECT 'KT', 13, 0
# MAGIC UNION ALL
# MAGIC SELECT 'LB', 14, 0
# MAGIC UNION ALL
# MAGIC SELECT 'LT', 15, 0
# MAGIC UNION ALL
# MAGIC SELECT 'PA', 16, 0
# MAGIC UNION ALL
# MAGIC SELECT 'SF', 17, 0;


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_GOLD.D_OPR_UNIT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM LKS_SILVER.VW_D_REGION

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT DISTINCT EXTUNITID FROM LKS_SILVER.OPR_PRODUCT

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 
# MAGIC   MS.PK_OPR_MACHINE_ID AS FK_OPR_MACHINE_ID, 
# MAGIC   PRC.PK_OPR_PROCESS_ID AS FK_OPR_PROCESS_ID, 
# MAGIC  PL.PK_OPR_PRODUCTLOCATION_ID AS FK_OPR_PRODUCTLOCATION_ID,
# MAGIC  P.PK_OPR_PRODUCT_ID AS FK_OPR_PRODUCT_ID,
# MAGIC  L.PK_OPR_TO_LOCATION_ID AS FK_OPR_TO_LOCATION_ID,
# MAGIC   OP.PK_OPR_OPERATION_ID AS FK_OPR_OPERATION_ID, 
# MAGIC   FACT.FROMDATE, 
# MAGIC   FACT.LOADM0, 
# MAGIC   MFW.LOADM0 AS TOTALLOAD, 
# MAGIC   MFW.AVAILM0 AS TOTALCAPACITY 
# MAGIC FROM 
# MAGIC   LKS_SILVER.OPR_MACHINECONSFACTWTRFL FACT 
# MAGIC   JOIN LKS_SILVER.OPR_PROCESS PRC ON PRC.PROCESSID = FACT.PROCESSID 
# MAGIC   JOIN LKS_SILVER.OPR_PRODUCTLOCATION  PL ON PRC.PRODUCTLOCATIONID = PL.PRODUCTLOCATIONID
# MAGIC     JOIN LKS_SILVER.OPR_PRODUCT P ON P.PRODUCTID = PL.PRODUCTID
# MAGIC     JOIN LKS_SILVER.OPR_TO_LOCATION L ON L.LOCATIONID = PL.LOCATIONID
# MAGIC   JOIN LKS_SILVER.OPR_MCR_MACHINEFACTWTRFL MFW ON MFW.FROMDATE = FACT.FROMDATE
# MAGIC   AND MFW.MACHINEID = FACT.MACHINEID 
# MAGIC   JOIN LKS_SILVER.OPR_MACHINE MS ON MS.MACHINEID = FACT.MACHINEID
# MAGIC   JOIN LKS_SILVER.OPR_OPERATION OP ON FACT.OPERATIONID = OP.OPERATIONID 
# MAGIC WHERE 
# MAGIC   FACT.LOADM0 <> 0


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH LatestVersion AS (
# MAGIC     SELECT VERSIONID
# MAGIC     FROM LKS_SILVER.OPR_PPLPLANVERSION
# MAGIC     ORDER BY LAG0 DESC
# MAGIC     LIMIT 1
# MAGIC )
# MAGIC SELECT T.*
# MAGIC FROM LKS_SILVER.OPR_PPLTRANSPORTFACT T
# MAGIC LEFT JOIN LatestVersion LV
# MAGIC ON T.VERSIONID <> LV.VERSIONID;


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_SILVER.OPR_PPLTRANSPORTFACT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_SILVER.OPR_PPLPLANVERSION LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql 
# MAGIC SELECT  * FROM 
# MAGIC   (
# MAGIC     SELECT 
# MAGIC       PK_OPR_PRODUCT_ID, 
# MAGIC       P.PRODUCTID, 
# MAGIC       BASEUNITOFMEASURE, 
# MAGIC       EXTUNITID, 
# MAGIC       DESCRIPTION, 
# MAGIC       LABEL, 
# MAGIC       LOB, 
# MAGIC       PRODUCTGROUP, 
# MAGIC       PRODUCTCLASSTEXT, 
# MAGIC       PRODUCTCLASSCODE, 
# MAGIC       DEMANDPRODUCTGROUPTEXT, 
# MAGIC       DEMANDPRODUCTGROUPCODE, 
# MAGIC       DEMANDPRODUCTSUBGROUPTEXT, 
# MAGIC       DEMANDPRODUCTSUBGROUPCODE, 
# MAGIC       PRODUCTHIERARCHYID, 
# MAGIC       PRODUCTTYPETEXT, 
# MAGIC       PRODUCTHIERARCHYLEVEL10, 
# MAGIC       PRODUCTHIERARCHYLEVEL11, 
# MAGIC       PRODUCTHIERARCHYLEVEL12, 
# MAGIC       PRODUCTHIERARCHYLEVEL13, 
# MAGIC       PRODUCTTYPECODE, 
# MAGIC       FRB08TEXT, 
# MAGIC       FRB08CODE, 
# MAGIC       FRB07CODE, 
# MAGIC       PRODUCTHIERARCHYLEVEL6, 
# MAGIC       FRB09TEXT, 
# MAGIC       FRB09CODE, 
# MAGIC       FRB07TEXT, 
# MAGIC       PRODUCTGROUP7, 
# MAGIC       PRODUCTGROUP8, 
# MAGIC       PRODUCTGROUP9, 
# MAGIC       PRODUCTHIERARCHYLEVEL14, 
# MAGIC       DEMANDPRODUCTGROUP, 
# MAGIC       DEMANDPRODUCTSUBGROUP, 
# MAGIC       PRODUCTIDDESC, 
# MAGIC       _FACTOR, 
# MAGIC       FACTOR, 
# MAGIC       UNITID 
# MAGIC     FROM 
# MAGIC       (
# MAGIC         SELECT 
# MAGIC           PK_OPR_PRODUCT_ID, 
# MAGIC           PRODUCTID, 
# MAGIC           INTUNITID AS BASEUNITOFMEASURE, 
# MAGIC           EXTUNITID, 
# MAGIC           DESCRIPTION, 
# MAGIC           LABEL, 
# MAGIC           BUSINESSSEGMENTID AS LOB, 
# MAGIC           PRODUCTGROUP, 
# MAGIC           PRODUCTGROUP1 AS PRODUCTCLASSTEXT, 
# MAGIC           PRODUCTGROUP2 AS PRODUCTCLASSCODE, 
# MAGIC           PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT, 
# MAGIC           PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE, 
# MAGIC           PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT, 
# MAGIC           PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE, 
# MAGIC           PRODUCTHIERARCHYID, 
# MAGIC           PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT, 
# MAGIC           PRODUCTHIERARCHYLEVEL10, 
# MAGIC           PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT, 
# MAGIC           PRODUCTHIERARCHYLEVEL11, 
# MAGIC           PRODUCTHIERARCHYLEVEL12, 
# MAGIC           PRODUCTHIERARCHYLEVEL13, 
# MAGIC           PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE, 
# MAGIC           PRODUCTHIERARCHYLEVEL3 AS FRB08CODE, 
# MAGIC           PRODUCTHIERARCHYLEVEL4 AS FRB08TEXT, 
# MAGIC           PRODUCTHIERARCHYLEVEL5 AS FRB07CODE, 
# MAGIC           PRODUCTHIERARCHYLEVEL6, 
# MAGIC           PRODUCTHIERARCHYLEVEL8 AS FRB09CODE, 
# MAGIC           PRODUCTHIERARCHYLEVEL6 AS FRB07TEXT, 
# MAGIC           PRODUCTGROUP7, 
# MAGIC           PRODUCTGROUP8, 
# MAGIC           PRODUCTGROUP9, 
# MAGIC           PRODUCTHIERARCHYLEVEL14, 
# MAGIC           CONCAT(
# MAGIC             P.PRODUCTGROUP3, '/', P.PRODUCTGROUP4
# MAGIC           ) AS DEMANDPRODUCTGROUP, 
# MAGIC           CONCAT(
# MAGIC             P.PRODUCTGROUP5, '/', P.PRODUCTGROUP6
# MAGIC           ) AS DEMANDPRODUCTSUBGROUP, 
# MAGIC           CONCAT(P.DESCRIPTION, '/', P.PRODUCTID) AS PRODUCTIDDESC, 
# MAGIC           1 AS _FACTOR 
# MAGIC         FROM 
# MAGIC           LKS_SILVER.OPR_PRODUCT P
# MAGIC       ) P 
# MAGIC       JOIN (
# MAGIC         SELECT 
# MAGIC           CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID, 
# MAGIC           PRODUCTID, 
# MAGIC           RV.UNITID, 
# MAGIC           FACTOR, 
# MAGIC           U.REPORTINGCURRENCYNO, 
# MAGIC           CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'BO' THEN 2 WHEN U.UNITID = 'BX' THEN 3 WHEN U.UNITID = 'CN' THEN 4 WHEN U.UNITID = 'CQ' THEN 5 WHEN U.UNITID = 'CT' THEN 6 WHEN U.UNITID = 'DR' THEN 7 WHEN U.UNITID = 'EA' THEN 8 WHEN U.UNITID = 'GAL' THEN 9 WHEN U.UNITID = 'GR' THEN 10 WHEN U.UNITID = 'JER' THEN 11 WHEN U.UNITID = 'KG' THEN 12 WHEN U.UNITID = 'KT' THEN 13 WHEN U.UNITID = 'LB' THEN 14 WHEN U.UNITID = 'LT' THEN 15 WHEN U.UNITID = 'PA' THEN 16 WHEN U.UNITID = 'SF' THEN 17 END AS REPORTINGUNITNO, 
# MAGIC           PK_OPR_REPORTPRODUCTUNITCONV_ID 
# MAGIC         FROM 
# MAGIC           LKS_SILVER.OPR_REPORTPRODUCTUNITCONV RV 
# MAGIC           JOIN LKS_GOLD.D_OPR_UNIT U ON RV.UNITID = U.UNITID
# MAGIC       ) PU ON P.PRODUCTID = PU.PRODUCTID
# MAGIC   ) PIVOT (
# MAGIC     MAX(FACTOR) FOR UNITID IN (
# MAGIC       'PUM', 'BO', 'BX', 'CN', 'CQ', 'CT', 
# MAGIC       'DR', 'EA', 'GAL', 'GR', 'JER', 'KG', 
# MAGIC       'KT', 'LB', 'LT', 'PA', 'SF'
# MAGIC     ) -- Add distinct unit IDs here
# MAGIC     )


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("""
  SELECT *
FROM (
    SELECT  PK_OPR_PRODUCT_ID,P.PRODUCTID , BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,LOB ,PRODUCTGROUP , PRODUCTCLASSTEXT , PRODUCTCLASSCODE , DEMANDPRODUCTGROUPTEXT , DEMANDPRODUCTGROUPCODE , DEMANDPRODUCTSUBGROUPTEXT , DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID , PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 , PRODUCTTYPECODE , FRB08TEXT , FRB08CODE , FRB07CODE ,PRODUCTHIERARCHYLEVEL6 , FRB09TEXT , FRB09CODE , FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 , DEMANDPRODUCTGROUP , DEMANDPRODUCTSUBGROUP , PRODUCTIDDESC , _FACTOR ,FACTOR,UNITID
    FROM (
        SELECT PK_OPR_PRODUCT_ID,PRODUCTID ,INTUNITID AS BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,BUSINESSSEGMENTID AS LOB ,PRODUCTGROUP ,PRODUCTGROUP1 AS PRODUCTCLASSTEXT ,PRODUCTGROUP2 AS PRODUCTCLASSCODE ,PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT ,PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE ,PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT ,PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID ,PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 ,PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE ,PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL4 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL5 AS FRB07CODE ,
    PRODUCTHIERARCHYLEVEL6 ,PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT ,PRODUCTHIERARCHYLEVEL8 AS FRB09CODE ,PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 ,CONCAT(P.PRODUCTGROUP3,'/',P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP ,CONCAT(P.PRODUCTGROUP5,'/',P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP ,CONCAT(P.DESCRIPTION,'/',P.PRODUCTID) AS PRODUCTIDDESC ,1 AS _FACTOR FROM LKS_SILVER.OPR_PRODUCT P) P 
    JOIN 
    (SELECT 
    CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
    PRODUCTID,
    RV.UNITID,
    FACTOR,
    U.REPORTINGCURRENCYNO,
    CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'BO' THEN 2 WHEN U.UNITID = 'BX' THEN 3 WHEN U.UNITID = 'CN' THEN 4 WHEN U.UNITID = 'CQ' THEN 5
  WHEN U.UNITID = 'CT' THEN 6 WHEN U.UNITID = 'DR' THEN 7 WHEN U.UNITID = 'EA' THEN 8 WHEN U.UNITID = 'GAL' THEN 9 WHEN U.UNITID = 'GR' THEN 10 
  WHEN U.UNITID = 'JER' THEN 11 WHEN U.UNITID = 'KG' THEN 12 WHEN U.UNITID = 'KT' THEN 13 WHEN U.UNITID = 'LB' THEN 14  WHEN U.UNITID = 'LT' THEN 15 
  WHEN U.UNITID = 'PA' THEN 16 WHEN U.UNITID = 'SF' THEN 17  
  END AS REPORTINGUNITNO,
    PK_REPORTPRODUCTUNITCONV_ID
FROM 
    LKS_SILVER.OPR_REPORTPRODUCTUNITCONV RV
JOIN LKS_GOLD.D_OPR_UNIT U
ON RV.UNITID = U.UNITID

)
 
  PU ON P.PRODUCTID = PU.PRODUCTID 

)
PIVOT (
    MAX(FACTOR)
    FOR UNITID IN ('PUM','BO','BX','CN','CQ','CT','DR','EA','GAL','GR','JER','KG','KT','LB','LT','PA','SF') -- Add distinct unit IDs here
)
""")

display(df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

WITH DateRange AS (
    SELECT MIN(MinDate) AS StartDate, MAX(MaxDate) AS EndDate
    FROM (
        SELECT 'FCTAGGFORECASTBIAS' AS TableName, MIN(REFDATE) AS MinDate, MAX(REFDATE) AS MaxDate FROM LKS_SILVER.FCTAGGFORECASTBIAS
        UNION ALL
        SELECT 'FCTWATERFALL', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTWATERFALL
        UNION ALL
        SELECT 'FCTFORECASTLAG', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTFORECASTLAG
        UNION ALL
        SELECT 'FCTEXTENDEDWATERFALL', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTEXTENDEDWATERFALL
        UNION ALL
        SELECT 'FCTCURRENCYCONVERSION', MIN(FROMDUEDATE), MAX(DUEDATE) FROM LKS_SILVER.FCTCURRENCYCONVERSION
        UNION ALL
        SELECT 'OPR_ACTPRODLOCINVFACT', MIN(FROMDATE), MAX(TODATE) FROM LKS_SILVER.OPR_ACTPRODLOCINVFACT
        UNION ALL
        SELECT 'OPR_POPP_PRODLOCPRODFACTWTRFL', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_POPP_PRODLOCPRODFACTWTRFL
        UNION ALL
        SELECT 'OPR_RC_RESOURCEFACTWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_RC_RESOURCEFACTWTRFL
        UNION ALL
        SELECT 'OPR_MCR_MACHINEFACTWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_MCR_MACHINEFACTWTRFL
        UNION ALL
        SELECT 'OPR_INVP_PRODLOCINVFACTBIAS', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_INVP_PRODLOCINVFACTBIAS
        UNION ALL
        SELECT 'OPR_PRODLOCINVFACTWTRFL', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_PRODLOCINVFACTWTRFL
        UNION ALL
        SELECT 'OPR_BLBM_MACHINEBATCHWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_BLBM_MACHINEBATCHWTRFL
        UNION ALL
        SELECT 'OPR_SPP_PRODLOCPRODFACTBIAS', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_SPP_PRODLOCPRODFACTBIAS
 ) AS MinMaxDates
),

DateDimension AS (
    SELECT 
        EXPLODE(
            SEQUENCE(
                ADD_MONTHS(DATE_TRUNC('DAY', StartDate) ,-36),
                ADD_MONTHS(DATE_TRUNC('DAY', EndDate),+36),
                INTERVAL 1 DAY
            )
        ) AS date,
    YEAR(date) AS YEAR,
    MONTH(date) AS MONTH,
    DAY(date) AS DAY,
    DAYOFWEEK(date) AS DAY_OF_WEEK,
    WEEKOFYEAR(date) AS WEEK_OF_YEAR,
    DAYOFYEAR(date) AS DAY_OF_YEAR,
    QUARTER(date) AS QUARTER,
    DATE_TRUNC('month', date) AS START_OF_MONTH,
    CONCAT(YEAR(date), '-', LPAD(MONTH(date), 2, '0'), '-', LPAD(DAY(date), 2, '0')) AS DATE_KEY,
    CONCAT(YEAR(date), LPAD(MONTH(date), 2, '0')) AS MONTH_KEY,
    CONCAT(YEAR(date), LPAD(QUARTER(date), 2, '0')) AS QUARTER_KEY
    FROM DateRange
)

SELECT * FROM DateDimension

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("""
SELECT PL.PRODLOCGROUP9 AS PLSS, P.PRODUCTGROUP9 FROM LKS_SILVER.OPR_PRODUCTLOCATION PL JOIN LKS_SILVER.OPR_PRODUCT P 
ON PL.PRODUCTID = PL.PRODUCTID LIMIT 1000
""")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

WITH DateRange AS (
    SELECT MIN(MinDate) AS StartDate, MAX(MaxDate) AS EndDate
    FROM (
        SELECT 'FCTAGGFORECASTBIAS' AS TableName, MIN(REFDATE) AS MinDate, MAX(REFDATE) AS MaxDate FROM LKS_SILVER.FCTAGGFORECASTBIAS
        UNION ALL
        SELECT 'FCTWATERFALL', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTWATERFALL
        UNION ALL
        SELECT 'FCTFORECASTLAG', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTFORECASTLAG
        UNION ALL
        SELECT 'FCTEXTENDEDWATERFALL', MIN(FROMDUEDATE), MAX(FROMDUEDATE) FROM LKS_SILVER.FCTEXTENDEDWATERFALL
        UNION ALL
        SELECT 'FCTCURRENCYCONVERSION', MIN(FROMDUEDATE), MAX(DUEDATE) FROM LKS_SILVER.FCTCURRENCYCONVERSION
        UNION ALL
        SELECT 'OPR_ACTPRODLOCINVFACT', MIN(FROMDATE), MAX(TODATE) FROM LKS_SILVER.OPR_ACTPRODLOCINVFACT
        UNION ALL
        SELECT 'OPR_POPP_PRODLOCPRODFACTWTRFL', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_POPP_PRODLOCPRODFACTWTRFL
        UNION ALL
        SELECT 'OPR_RC_RESOURCEFACTWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_RC_RESOURCEFACTWTRFL
        UNION ALL
        SELECT 'OPR_MCR_MACHINEFACTWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_MCR_MACHINEFACTWTRFL
        UNION ALL
        SELECT 'OPR_INVP_PRODLOCINVFACTBIAS', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_INVP_PRODLOCINVFACTBIAS
        UNION ALL
        SELECT 'OPR_PRODLOCINVFACTWTRFL', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_PRODLOCINVFACTWTRFL
        UNION ALL
        SELECT 'OPR_BLBM_MACHINEBATCHWTRFL', MIN(FROMDATE), MAX(FROMDATE) FROM LKS_SILVER.OPR_BLBM_MACHINEBATCHWTRFL
        UNION ALL
        SELECT 'OPR_SPP_PRODLOCPRODFACTBIAS', MIN(STARTDATE), MAX(STARTDATE) FROM LKS_SILVER.OPR_SPP_PRODLOCPRODFACTBIAS
 ) AS MinMaxDates
),

DateDimension AS (
    SELECT 
        EXPLODE(
            SEQUENCE(
                ADD_MONTHS(DATE_TRUNC('DAY', StartDate) ,-36),
                ADD_MONTHS(DATE_TRUNC('DAY', EndDate),+36),
                INTERVAL 1 DAY
            )
        ) AS Date,
    YEAR(date) AS YEAR,
    MONTH(date) AS MONTH,
    DAY(date) AS DAY,
    DAYOFWEEK(date) AS DAY_OF_WEEK,
    WEEKOFYEAR(date) AS WEEK_OF_YEAR,
    DAYOFYEAR(date) AS DAY_OF_YEAR,
    QUARTER(date) AS QUARTER,
    DATE_TRUNC('month', date) AS START_OF_MONTH,
    CONCAT(YEAR(date), '-', LPAD(MONTH(date), 2, '0'), '-', LPAD(DAY(date), 2, '0')) AS DATE_KEY,
    CONCAT(YEAR(date), LPAD(MONTH(date), 2, '0')) AS MONTH_KEY,
    CONCAT(YEAR(date), LPAD(QUARTER(date), 2, '0')) AS QUARTER_KEY
    FROM DateRange
)

SELECT * FROM DateDimension

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## INV Product Location


# CELL ********************

select (1e+30) / (20)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC SELECT * FROM LKS_SILVER.OPR_PRODLOCINVFACTWTRFL LIMIT 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("""
SELECT PLWT.*
,PL.PRODLOCGROUP1
FROM LKS_SILVER.OPR_PRODLOCINVFACTWTRFL PLWT
JOIN LKS_SILVER.OPR_PRODUCTLOCATION  PL
ON PLWT.PRODUCTLOCATIONID = PL.PRODUCTLOCATIONID
""")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT * FROM LKS_SILVER.OPR_PRODUCTLOCATION LIMIT 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT PLWT.*
,PL.PRODLOCGROUP1
FROM LKS_SILVER.OPR_PRODLOCINVFACTWTRFL PLWT
JOIN LKS_SILVER.OPR_PRODUCTLOCATION  PL
ON PLWT.PRODUCTLOCATIONID = PL.PRODUCTLOCATIONID

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


SELECT * FROM LKS_GOLD.D_DATE LIMIT 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT     FACT.MACHINEID,
                      FACT.PROCESSID,
                       CAST(date_format(FACT.FROMDATE, 'yyyyMMdd') AS INT) AS DATEKEY,
                      PRL.PRODUCTID,
                      PRL.LOCATIONID,
                      PRC.PRODUCTLOCATIONID,
                      FACT.OPERATIONID,
                      FACT.FROMDATE,
                      FACT.LOADM0,
                      MFW.LOADM0 AS TOTALLOAD,
                      MFW.AVAILM0 AS TOTALCAPACITY
                     
          FROM        LKS_SILVER.OPR_MACHINECONSFACTWTRFL FACT
          
          JOIN        LKS_SILVER.OPR_PROCESS PRC
          ON          PRC.PROCESSID = FACT.PROCESSID
          
          JOIN        LKS_SILVER.OPR_PRODUCTLOCATION PRL
          ON          PRL.PRODUCTLOCATIONID = PRC.PRODUCTLOCATIONID
          
          JOIN        LKS_SILVER.OPR_MCR_MACHINEFACTWTRFL MFW
          ON          MFW.FROMDATE = FACT.FROMDATE
          AND         MFW.MACHINEID = FACT.MACHINEID
          
          WHERE       FACT.LOADM0 <> 0

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT	PRODUCTLOCATIONID, 
          		INVENTORY,
          		INVENTORYVALUE,
          		BLOCKEDSTOCK,
          		BLOCKEDSTOCKVALUE,
          		OTHERSTOCKVALUE,
          		FROMDATE
          FROM LKS_SILVER.OPR_ACTPRODLOCINVFACT
          WHERE DATEDIFF(CURRENT_TIMESTAMP,FROMDATE ) < 371

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM LKS_SILVER.OPR_PRODLOCDEMFACTWTRFL

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH FilteredBS AS (
# MAGIC     SELECT /*+ BROADCAST */ BUSINESSSEGMENTID, GROUPLEVEL5
# MAGIC     FROM LKS_SILVER.OPR_BUSINESSSEGMENT
# MAGIC     WHERE GROUPLEVEL5 NOT IN ('common', '')
# MAGIC ),
# MAGIC FilteredML AS (
# MAGIC     SELECT DISTINCT
# MAGIC         R.MACHINEID,
# MAGIC         BS.GROUPLEVEL5 AS LOB
# MAGIC     FROM LKS_SILVER.OPR_RATE R
# MAGIC     JOIN FilteredBS BS
# MAGIC     ON R.MUPRODLOCGROUP1 = BS.BUSINESSSEGMENTID
# MAGIC )
# MAGIC -- Group and aggregate LOB without ordering to avoid unnecessary overhead
# MAGIC SELECT ML.MACHINEID, array_join(collect_set(LOB), ',') AS LOBLIST
# MAGIC FROM FilteredML ML
# MAGIC GROUP BY ML.MACHINEID


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


#Run this cell to install the required packages for Copilot
%pip install https://aka.ms/chat_magics-0.0.0-py3-none-any.whl
%load_ext chat_magics


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# import pandas as pd 

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC 
# MAGIC WITH previous_cycle_cte AS (
# MAGIC     SELECT MAX(FROMDUEDATE) AS previous_cycle
# MAGIC     FROM LKS_SILVER.FCTFORECASTLAG 
# MAGIC     WHERE ADSTAT = 'A'
# MAGIC )
# MAGIC     
# MAGIC SELECT 
# MAGIC  W.FORECASTITEMID, CAST (W.FROMDUEDATE AS TIMESTAMP) AS FROMDUEDATE ,CONCAT(W.FORECASTITEMID, '|', CAST(W.FROMDUEDATE AS STRING)) AS FORECASTITEM_DATE, I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID, I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID,I.MUATTRIBUTE2 AS DERIVEDLOB,
# MAGIC                   months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE) AS MDIF, W.DEMMONYEAR, W.PROCESSEDSALESQUANTITY, W.SALESQUANTITY_ORDER_RDD, W.SALESQUANTITY_ORDER, W.SALESQUANTITY_DELIVERY, W.SALESQUANTITY4, 
# MAGIC                   W.SALESVALUE_ORDER_RDD, W.SALESVALUE_ORDER, W.SALESVALUE_DELIVERY, W.SALESVALUE4, CASE WHEN W.F0_BALANCED BETWEEN 
# MAGIC                   0.0001 AND 0.009 THEN 0 ELSE F0_BALANCED END AS F0_BALANCED, CASE WHEN W.F1_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_BALANCED END AS F1_BALANCED, CASE WHEN W.F2_BALANCED BETWEEN 
# MAGIC                   0.0001 AND 0.009 THEN 0 ELSE F2_BALANCED END AS F2_BALANCED, CASE WHEN W.F3_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_BALANCED END AS F3_BALANCED, CASE WHEN W.F6_BALANCED BETWEEN 
# MAGIC                   0.0001 AND 0.009 THEN 0 ELSE F6_BALANCED END AS F6_BALANCED, CASE WHEN W.F0_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_BALANCED_V03 END AS F0_BALANCED_V03, 
# MAGIC                   CASE WHEN W.F1_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_BALANCED_V03 END AS F1_BALANCED_V03, CASE WHEN W.F2_BALANCED_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_BALANCED_V03 END AS F2_BALANCED_V03, CASE WHEN W.F3_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_BALANCED_V03 END AS F3_BALANCED_V03, 
# MAGIC                   CASE WHEN W.F6_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_BALANCED_V03 END AS F6_BALANCED_V03, CASE WHEN W.F0_CONSENSUSINITIAL BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_CONSENSUSINITIAL END AS F0_CONSENSUSINITIAL, CASE WHEN W.F1_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSINITIAL END AS F1_CONSENSUSINITIAL, 
# MAGIC                   CASE WHEN W.F2_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSINITIAL END AS F2_CONSENSUSINITIAL, CASE WHEN W.F3_CONSENSUSINITIAL BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_CONSENSUSINITIAL END AS F3_CONSENSUSINITIAL, CASE WHEN W.F6_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSINITIAL END AS F6_CONSENSUSINITIAL, 
# MAGIC                   CASE WHEN W.F0_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSINITIAL_V03 END AS F0_CONSENSUSINITIAL_V03, CASE WHEN W.F1_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_CONSENSUSINITIAL_V03 END AS F1_CONSENSUSINITIAL_V03, CASE WHEN W.F2_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_CONSENSUSINITIAL_V03 END AS F2_CONSENSUSINITIAL_V03, CASE WHEN W.F3_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_CONSENSUSINITIAL_V03 END AS F3_CONSENSUSINITIAL_V03, CASE WHEN W.F6_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_CONSENSUSINITIAL_V03 END AS F6_CONSENSUSINITIAL_V03, CASE WHEN W.F0_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSFINAL END AS F0_CONSENSUSFINAL, 
# MAGIC                   CASE WHEN W.F1_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINAL END AS F1_CONSENSUSFINAL, CASE WHEN W.F2_CONSENSUSFINAL BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_CONSENSUSFINAL END AS F2_CONSENSUSFINAL, CASE WHEN W.F3_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_CONSENSUSFINAL END AS F3_CONSENSUSFINAL, 
# MAGIC                   CASE WHEN W.F6_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINAL END AS F6_CONSENSUSFINAL, CASE WHEN W.F0_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_CONSENSUSFINAL_V03 END AS F0_CONSENSUSFINAL_V03, CASE WHEN W.F1_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINAL_V03 END AS F1_CONSENSUSFINAL_V03, 
# MAGIC                   CASE WHEN W.F2_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSFINAL_V03 END AS F2_CONSENSUSFINAL_V03, CASE WHEN W.F3_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_CONSENSUSFINAL_V03 END AS F3_CONSENSUSFINAL_V03, CASE WHEN W.F6_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINAL_V03 END AS F6_CONSENSUSFINAL_V03, 
# MAGIC                   CASE WHEN W.F0_CONSENSUSPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSPGI END AS F0_CONSENSUSPGI, W.F0_STATISTICAL, W.F1_STATISTICAL, W.F2_STATISTICAL, W.F3_STATISTICAL, W.F6_STATISTICAL, 
# MAGIC                   W.F0_STATISTICAL_V03, W.F1_STATISTICAL_V03, W.F2_STATISTICAL_V03, W.F3_STATISTICAL_V03, W.F6_STATISTICAL_V03, CASE WHEN W.F0_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_MARKETINGCOLLABORATIVE END AS F0_MARKETINGCOLLABORATIVE, CASE WHEN W.F1_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_MARKETINGCOLLABORATIVE END AS F1_MARKETINGCOLLABORATIVE, CASE WHEN W.F2_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_MARKETINGCOLLABORATIVE END AS F2_MARKETINGCOLLABORATIVE, CASE WHEN W.F3_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_MARKETINGCOLLABORATIVE END AS F3_MARKETINGCOLLABORATIVE, CASE WHEN W.F6_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_MARKETINGCOLLABORATIVE END AS F6_MARKETINGCOLLABORATIVE, CASE WHEN W.F0_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_MARKETINGCOLLABORATIVE_V03 END AS F0_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F1_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_MARKETINGCOLLABORATIVE_V03 END AS F1_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F2_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_MARKETINGCOLLABORATIVE_V03 END AS F2_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F3_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_MARKETINGCOLLABORATIVE_V03 END AS F3_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F6_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_MARKETINGCOLLABORATIVE_V03 END AS F6_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F0_CONSENSUSFINALPGI BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_CONSENSUSFINALPGI END AS F0_CONSENSUSFINALPGI, CASE WHEN W.F1_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINALPGI END AS F1_CONSENSUSFINALPGI, 
# MAGIC                   CASE WHEN W.F2_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSFINALPGI END AS F2_CONSENSUSFINALPGI, CASE WHEN W.F3_CONSENSUSFINALPGI BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_CONSENSUSFINALPGI END AS F3_CONSENSUSFINALPGI, CASE WHEN W.F6_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINALPGI END AS F6_CONSENSUSFINALPGI, 
# MAGIC                   CASE WHEN W.F0_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSFINALPGI_V03 END AS F0_CONSENSUSFINALPGI_V03, CASE WHEN W.F1_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_CONSENSUSFINALPGI_V03 END AS F1_CONSENSUSFINALPGI_V03, CASE WHEN W.F2_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_CONSENSUSFINALPGI_V03 END AS F2_CONSENSUSFINALPGI_V03, CASE WHEN W.F3_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_CONSENSUSFINALPGI_V03 END AS F3_CONSENSUSFINALPGI_V03, CASE WHEN W.F6_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_CONSENSUSFINALPGI_V03 END AS F6_CONSENSUSFINALPGI_V03, CASE WHEN W.F0_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_SALESCOLLABORATIVE END AS F0_SALESCOLLABORATIVE, CASE WHEN W.F1_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_SALESCOLLABORATIVE END AS F1_SALESCOLLABORATIVE, CASE WHEN W.F2_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_SALESCOLLABORATIVE END AS F2_SALESCOLLABORATIVE, CASE WHEN W.F3_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_SALESCOLLABORATIVE END AS F3_SALESCOLLABORATIVE, CASE WHEN W.F6_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_SALESCOLLABORATIVE END AS F6_SALESCOLLABORATIVE, CASE WHEN W.F0_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F0_SALESCOLLABORATIVE_V03 END AS F0_SALESCOLLABORATIVE_V03, CASE WHEN W.F1_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F1_SALESCOLLABORATIVE_V03 END AS F1_SALESCOLLABORATIVE_V03, CASE WHEN W.F2_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F2_SALESCOLLABORATIVE_V03 END AS F2_SALESCOLLABORATIVE_V03, CASE WHEN W.F3_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F3_SALESCOLLABORATIVE_V03 END AS F3_SALESCOLLABORATIVE_V03, CASE WHEN W.F6_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F6_SALESCOLLABORATIVE_V03 END AS F6_SALESCOLLABORATIVE_V03, W.F0_PRODUCTCOLLABORATIVE, W.F1_PRODUCTCOLLABORATIVE, W.F2_PRODUCTCOLLABORATIVE, 
# MAGIC                   W.F3_PRODUCTCOLLABORATIVE, W.F6_PRODUCTCOLLABORATIVE, W.F0_PRODUCTCOLLABORATIVE_V03, W.F1_PRODUCTCOLLABORATIVE_V03, W.F2_PRODUCTCOLLABORATIVE_V03, W.F3_PRODUCTCOLLABORATIVE_V03, 
# MAGIC                   W.F6_PRODUCTCOLLABORATIVE_V03, W.F0_CUSTOMERCOLLABORATIVE, W.F1_CUSTOMERCOLLABORATIVE, W.F2_CUSTOMERCOLLABORATIVE, W.F3_CUSTOMERCOLLABORATIVE, W.F6_CUSTOMERCOLLABORATIVE, 
# MAGIC                   W.F0_CUSTOMERCOLLABORATIVE_V03, W.F1_CUSTOMERCOLLABORATIVE_V03, W.F2_CUSTOMERCOLLABORATIVE_V03, W.F3_CUSTOMERCOLLABORATIVE_V03, W.F6_CUSTOMERCOLLABORATIVE_V03, W.F0_SCENARIOA, 
# MAGIC                   W.F1_SCENARIOA, W.F2_SCENARIOA, W.F3_SCENARIOA, W.F6_SCENARIOA, W.F0_SCENARIOA_V03, W.F1_SCENARIOA_V03, W.F2_SCENARIOA_V03, W.F3_SCENARIOA_V03, W.F6_SCENARIOA_V03, W.F0_SCENARIOB, 
# MAGIC                   W.F1_SCENARIOB, W.F2_SCENARIOB, W.F3_SCENARIOB, W.F6_SCENARIOB, W.F0_SCENARIOB_V03, W.F1_SCENARIOB_V03, W.F2_SCENARIOB_V03, W.F3_SCENARIOB_V03, W.F6_SCENARIOB_V03, W.YEARLYBUDGET, 
# MAGIC                   W.YEARLYBUDGET_V03, W.CONSENSUSINITIALPGI, W.CONSENSUSINITIALPGI_V03, W.SCENARIOAPGI, W.SCENARIOAPGI_V03, W.SCENARIOBPGI, W.SCENARIOBPGI_V03, W.OPENORDERS, W.OPENORDERS_V03, 
# MAGIC                   W.F4_CONSENSUSFINALPGI, W.F5_CONSENSUSFINALPGI, W.F4_CONSENSUSFINALPGI_V03, W.F5_CONSENSUSFINALPGI_V03, CASE WHEN W.F4_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_SALESCOLLABORATIVE END AS F4_SALESCOLLABORATIVE, CASE WHEN W.F5_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_SALESCOLLABORATIVE END AS F5_SALESCOLLABORATIVE, CASE WHEN W.F4_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_SALESCOLLABORATIVE_V03 END AS F4_SALESCOLLABORATIVE_V03, CASE WHEN W.F5_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_SALESCOLLABORATIVE_V03 END AS F5_SALESCOLLABORATIVE_V03, W.F4_PRODUCTCOLLABORATIVE, W.F5_PRODUCTCOLLABORATIVE, W.F4_PRODUCTCOLLABORATIVE_V03, 
# MAGIC                   W.F5_PRODUCTCOLLABORATIVE_V03, W.F4_CUSTOMERCOLLABORATIVE, W.F5_CUSTOMERCOLLABORATIVE, W.F4_CUSTOMERCOLLABORATIVE_V03, W.F5_CUSTOMERCOLLABORATIVE_V03, W.F4_SCENARIOA, W.F5_SCENARIOA, 
# MAGIC                   W.F4_SCENARIOA_V03, W.F5_SCENARIOA_V03, W.F4_SCENARIOB, W.F5_SCENARIOB, W.F4_SCENARIOB_V03, W.F5_SCENARIOB_V03, CASE WHEN W.F4_BALANCED BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_BALANCED END AS F4_BALANCED, CASE WHEN W.F5_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_BALANCED END AS F5_BALANCED, CASE WHEN W.F4_BALANCED_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_BALANCED_V03 END AS F4_BALANCED_V03, CASE WHEN W.F5_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_BALANCED_V03 END AS F5_BALANCED_V03, 
# MAGIC                   CASE WHEN W.F4_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSINITIAL END AS F4_CONSENSUSINITIAL, CASE WHEN W.F5_CONSENSUSINITIAL BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_CONSENSUSINITIAL END AS F5_CONSENSUSINITIAL, CASE WHEN W.F5_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSINITIAL_V03 END AS F5_CONSENSUSINITIAL_V03, 
# MAGIC                   CASE WHEN W.F4_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSFINAL END AS F4_CONSENSUSFINAL, CASE WHEN W.F5_CONSENSUSFINAL BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_CONSENSUSFINAL END AS F5_CONSENSUSFINAL, CASE WHEN W.F4_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSFINAL_V03 END AS F4_CONSENSUSFINAL_V03, 
# MAGIC                   CASE WHEN W.F5_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSFINAL_V03 END AS F5_CONSENSUSFINAL_V03, CASE WHEN W.F4_CONSENSUSPGI BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_CONSENSUSPGI END AS F4_CONSENSUSPGI, CASE WHEN W.F5_CONSENSUSPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSPGI END AS F5_CONSENSUSPGI, 
# MAGIC                   CASE WHEN W.F4_CONSENSUSPGI_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSPGI_V03 END AS F4_CONSENSUSPGI_V03, CASE WHEN W.F5_CONSENSUSPGI_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_CONSENSUSPGI_V03 END AS F5_CONSENSUSPGI_V03, W.F4_STATISTICAL, W.F5_STATISTICAL, W.F4_STATISTICAL_V03, W.F5_STATISTICAL_V03, CASE WHEN W.F4_MARKETINGCOLLABORATIVE BETWEEN 
# MAGIC                   0.0001 AND 0.009 THEN 0 ELSE F4_MARKETINGCOLLABORATIVE END AS F4_MARKETINGCOLLABORATIVE, CASE WHEN W.F5_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_MARKETINGCOLLABORATIVE END AS F5_MARKETINGCOLLABORATIVE, CASE WHEN W.F4_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F4_MARKETINGCOLLABORATIVE_V03 END AS F4_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F5_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
# MAGIC                   0.009 THEN 0 ELSE F5_MARKETINGCOLLABORATIVE_V03 END AS F5_MARKETINGCOLLABORATIVE_V03, W.OPERATIONAL, W.OPERATIONAL_V03, W.SALESQUANTITY_ACT_FIN, W.SALESQUANTITY_ADJ_FIN, 
# MAGIC                   W.SALESREVENUE_ACT_FIN, W.SALESREVENUE_ADJ_FIN, W.CONSINIT_REVVAR_TOTAL, W.CONSINIT_REVVAR_CURRENCY, W.CONSINIT_REVVAR_VOLUME, W.CONSINIT_REVVAR_PRICE, W.CONSFIN_REVVAR_TOTAL, 
# MAGIC                   W.CONSFIN_REVVAR_CURRENCY, W.CONSFIN_REVVAR_VOLUME, W.CONSFIN_REVVAR_PRICE, W.BALANCED_REVVAR_TOTAL, W.BALANCED_REVVAR_CURRENCY, W.BALANCED_REVVAR_VOLUME, 
# MAGIC                   W.BALANCED_REVVAR_PRICE, W.CONSFINPGI_REVVAR_TOTAL, W.CONSFINPGI_REVVAR_CURRENCY, W.CONSFINPGI_REVVAR_VOLUME, W.CONSFINPGI_REVVAR_PRICE, W.DELIVERY, W.DELIVERY_V03, 
# MAGIC                   W.SALESPRICEFINEDITABLE, W.OPENORDERSCLOSEDDELIVERY, W.OPENORDERSCLOSEDDELIVERY_V03
# MAGIC FROM     LKS_SILVER.FCTWATERFALL AS W INNER JOIN
# MAGIC                   LKS_SILVER.FORECASTITEM AS I ON W.FORECASTITEMID = I.FORECASTITEMID
# MAGIC         join previous_cycle_cte on 1 = 1
# MAGIC 
# MAGIC 
# MAGIC -- For every forecastitem that has no record for one of the 3 previous months - add a record for M-1
# MAGIC 
# MAGIC UNION 
# MAGIC SELECT DISTINCT I.FORECASTITEMID 
# MAGIC , CAST (previous_cycle_cte.previous_cycle AS TIMESTAMP) AS FROMDUEDATE ,CONCAT(W.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE,
# MAGIC  I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID , I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID,I.MUATTRIBUTE2 AS DERIVEDLOB
# MAGIC ,0
# MAGIC ,DATE_FORMAT(CAST (previous_cycle_cte.previous_cycle AS TIMESTAMP), 'yyyy-MM') AS DEMMONYEAR
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC  
# MAGIC FROM LKS_SILVER.FCTWATERFALL W
# MAGIC  
# MAGIC JOIN        LKS_SILVER.FORECASTITEM I
# MAGIC ON          W.FORECASTITEMID = I.FORECASTITEMID
# MAGIC and I.ADSTAT = 'A'
# MAGIC join previous_cycle_cte on 1 = 1
# MAGIC -- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
# MAGIC  
# MAGIC WHERE I.FORECASTITEMID NOT IN 
# MAGIC (
# MAGIC SELECT DISTINCT FORECASTITEMID
# MAGIC FROM LKS_SILVER.FCTWATERFALL
# MAGIC join previous_cycle_cte on 1 = 1 
# MAGIC WHERE 
# MAGIC CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= 0 
# MAGIC AND
# MAGIC CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<= 2  
# MAGIC 
# MAGIC and ADSTAT = 'A'
# MAGIC )
# MAGIC and W.ADSTAT = 'A'
# MAGIC 
# MAGIC 
# MAGIC -- For every forecastitem that has no record for one of the 12 next months - add a record for M0
# MAGIC 
# MAGIC UNION 
# MAGIC SELECT DISTINCT I.FORECASTITEMID ,CAST(ADD_MONTHS(previous_cycle_cte.previous_cycle,1) AS TIMESTAMP) AS FROMDUEDATE,CONCAT(W.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE, 
# MAGIC  I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID , I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID,I.MUATTRIBUTE2 AS DERIVEDLOB
# MAGIC ,-1
# MAGIC ,DATE_FORMAT(ADD_MONTHS(previous_cycle_cte.previous_cycle,1), 'yyyy-MM') AS DEMMONYEAR
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC ,0
# MAGIC  
# MAGIC FROM LKS_SILVER.FCTWATERFALL W
# MAGIC  
# MAGIC JOIN        LKS_SILVER.FORECASTITEM I
# MAGIC ON          W.FORECASTITEMID = I.FORECASTITEMID
# MAGIC and I.ADSTAT = 'A'
# MAGIC -- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
# MAGIC  join previous_cycle_cte on 1 = 1
# MAGIC WHERE I.FORECASTITEMID NOT IN 
# MAGIC (
# MAGIC SELECT DISTINCT FORECASTITEMID
# MAGIC FROM LKS_SILVER.FCTWATERFALL 
# MAGIC join previous_cycle_cte on 1 = 1
# MAGIC WHERE 
# MAGIC CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<=-1
# MAGIC AND
# MAGIC CAST( months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= -12 
# MAGIC 
# MAGIC and ADSTAT = 'A'
# MAGIC )
# MAGIC and W.ADSTAT = 'A'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Parameters
source_query_flat = """
SELECT * FROM LKS_SILVER.FCTFORECASTITEMPUBLISH
"""
target_object_name = "F_FCTFORECASTITEMPUBLISH"
workspace = "394872b5-1dda-4892-bad3-fe5f915f59fa"
destination_lhs = "4f8f4853-d444-41a2-8d9b-60d36db4ba1c"
source_lhs = "a912e99c-4c4d-4ab6-9513-8c054e414e53"
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{destination_lhs}/Tables/{target_object_name}"
source_df = spark.sql(source_query_flat)
source_df.write.format("delta").mode("overwrite").save(target_table_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM LKS_GOLD.F_FCTWATERFALL
# MAGIC WHERE FORECASTITEMID = 'D14530750 - HDUPONT/55173521/55691215/F450/02/10 - Base - Undefined'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC     SELECT  PK_PRODUCT_ID,P.PRODUCTID , BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,LOB ,PRODUCTGROUP , PRODUCTCLASSTEXT , PRODUCTCLASSCODE , DEMANDPRODUCTGROUPTEXT , DEMANDPRODUCTGROUPCODE , DEMANDPRODUCTSUBGROUPTEXT , DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID , PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 , PRODUCTTYPECODE , FRB08TEXT , FRB08CODE , FRB07CODE ,PRODUCTHIERARCHYLEVEL6 , FRB09TEXT , FRB09CODE , FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 , DEMANDPRODUCTGROUP , DEMANDPRODUCTSUBGROUP , PRODUCTIDDESC , _FACTOR ,FACTOR,UNITID
# MAGIC     FROM (SELECT PK_PRODUCT_ID,PRODUCTID ,INTUNITID AS BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,BUSINESSSEGMENTID AS LOB ,PRODUCTGROUP ,PRODUCTGROUP1 AS PRODUCTCLASSTEXT ,PRODUCTGROUP2 AS PRODUCTCLASSCODE ,PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT ,PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE ,PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT ,PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID ,PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 ,PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE ,PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL4 AS FRB08CODE ,PRODUCTHIERARCHYLEVEL5 AS FRB07CODE ,PRODUCTHIERARCHYLEVEL6 ,PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT ,PRODUCTHIERARCHYLEVEL8 AS FRB09CODE ,PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 ,CONCAT(P.PRODUCTGROUP3,'/',P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP ,CONCAT(P.PRODUCTGROUP5,'/',P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP ,CONCAT(P.DESCRIPTION,'/',P.PRODUCTID) AS PRODUCTIDDESC ,1 AS _FACTOR FROM LKS_SILVER.PRODUCT P) P 
# MAGIC     JOIN 
# MAGIC     (SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'KG' THEN 2 WHEN U.UNITID = 'EA' THEN 3 WHEN U.UNITID = 'LT' THEN 4 WHEN U.UNITID = 'GAL' THEN 5
# MAGIC   WHEN U.UNITID = 'SM' THEN 6 WHEN U.UNITID = 'SF' THEN 7 WHEN U.UNITID = 'GA' THEN 8 WHEN U.UNITID = 'KT' THEN 9 WHEN U.UNITID = 'TB' THEN 10 
# MAGIC   WHEN U.UNITID = 'GR' THEN 11 WHEN U.UNITID = 'CR' THEN 12 WHEN U.UNITID = 'CQ' THEN 13 WHEN U.UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC WHERE 
# MAGIC     RV.ADSTAT = 'A' AND  U.REPORTINGUNITNO > 0
# MAGIC UNION 
# MAGIC SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     0,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC  WHERE   RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0)
# MAGIC  
# MAGIC   PU ON P.PRODUCTID = PU.PRODUCTID 
# MAGIC 
# MAGIC )
# MAGIC PIVOT (
# MAGIC     MAX(FACTOR)
# MAGIC     FOR UNITID IN ('USD', 'PUM','KG','EA','LT','GAL','SM','GA','SF','KT','GR','CQ','BO') -- Add distinct unit IDs here
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT DISTINCT U.UNITID
            FROM 
                LKS_SILVER.REPORTPRODUCTUNITCONV RV
            FULL OUTER JOIN LKS_SILVER.UNIT U
            ON RV.UNITID = U.UNITID
            -- WHERE REPORTINGCURRENCYNO > 0 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT 
    PK_UNIT_ID, 
    UNITID, 
    REPORTINGCURRENCYNO, 
    CASE 
        WHEN UNITID = 'PUM' THEN 1 
        WHEN UNITID = 'KG' THEN 2 
        WHEN UNITID = 'EA' THEN 3 
        WHEN UNITID = 'LT' THEN 4 
        WHEN UNITID = 'GAL' THEN 5 
        WHEN UNITID = 'SM' THEN 6 
        WHEN UNITID = 'SF' THEN 7 
        WHEN UNITID = 'GA' THEN 8 
        WHEN UNITID = 'KT' THEN 9 
        WHEN UNITID = 'TB' THEN 10 
        WHEN UNITID = 'GR' THEN 11 
        WHEN UNITID = 'CR' THEN 12 
        WHEN UNITID = 'CQ' THEN 13 
        WHEN UNITID = 'BO' THEN 14 
        ELSE NULL 
    END AS REPORTINGUNITNO
FROM 
    LKS_SILVER.UNIT
WHERE 
    (REPORTINGUNITNO > 0)
UNION ALL
SELECT 
    PK_UNIT_ID, 
    UNITID, 
    REPORTINGCURRENCYNO, 
     0 AS Expr1
FROM 
    LKS_SILVER.UNIT
WHERE 
   (REPORTINGCURRENCYNO > 0)
ORDER BY 
    REPORTINGUNITNO


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT PK_UNIT_ID, UNITID, REPORTINGCURRENCYNO, 
                  CASE WHEN UNITID = 'PUM' THEN 1 WHEN UNITID = 'KG' THEN 2 WHEN UNITID = 'EA' THEN 3 WHEN UNITID = 'LT' THEN 4 WHEN UNITID = 'GAL' THEN 5 WHEN UNITID = 'SM' THEN 6 WHEN UNITID = 'SF' THEN 7 WHEN UNITID = 'GA' THEN 8 WHEN
                   UNITID = 'KT' THEN 9 WHEN UNITID = 'TB' THEN 10 WHEN UNITID = 'GR' THEN 11 WHEN UNITID = 'CR' THEN 12 WHEN UNITID = 'CQ' THEN 13 WHEN UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO
FROM     LKS_SILVER.UNIT
WHERE  (REPORTINGUNITNO > 0)
UNION
SELECT PK_UNIT_ID, UNITID, REPORTINGCURRENCYNO, 0 AS Expr1
FROM     LKS_SILVER.UNIT
WHERE  (REPORTINGCURRENCYNO > 0)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

WITH previous_cycle_cte AS (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
)

SELECT  *
from previous_cycle_cte

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


WITH previous_cycle_cte AS (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
)
    
SELECT 
 W.FORECASTITEMID, CAST (W.FROMDUEDATE AS TIMESTAMP) AS FROMDUEDATE ,CONCAT(W.FORECASTITEMID, '|', CAST(W.FROMDUEDATE AS STRING)) AS FORECASTITEM_DATE,W.PK_FCTWATERFALL_ID, I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID, I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID, 
                  months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE) AS MDIF, W.DEMMONYEAR, W.PROCESSEDSALESQUANTITY, W.SALESQUANTITY_ORDER_RDD, W.SALESQUANTITY_ORDER, W.SALESQUANTITY_DELIVERY, W.SALESQUANTITY4, 
                  W.SALESVALUE_ORDER_RDD, W.SALESVALUE_ORDER, W.SALESVALUE_DELIVERY, W.SALESVALUE4, CASE WHEN W.F0_BALANCED BETWEEN 
                  0.0001 AND 0.009 THEN 0 ELSE F0_BALANCED END AS F0_BALANCED, CASE WHEN W.F1_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_BALANCED END AS F1_BALANCED, CASE WHEN W.F2_BALANCED BETWEEN 
                  0.0001 AND 0.009 THEN 0 ELSE F2_BALANCED END AS F2_BALANCED, CASE WHEN W.F3_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_BALANCED END AS F3_BALANCED, CASE WHEN W.F6_BALANCED BETWEEN 
                  0.0001 AND 0.009 THEN 0 ELSE F6_BALANCED END AS F6_BALANCED, CASE WHEN W.F0_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_BALANCED_V03 END AS F0_BALANCED_V03, 
                  CASE WHEN W.F1_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_BALANCED_V03 END AS F1_BALANCED_V03, CASE WHEN W.F2_BALANCED_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_BALANCED_V03 END AS F2_BALANCED_V03, CASE WHEN W.F3_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_BALANCED_V03 END AS F3_BALANCED_V03, 
                  CASE WHEN W.F6_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_BALANCED_V03 END AS F6_BALANCED_V03, CASE WHEN W.F0_CONSENSUSINITIAL BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_CONSENSUSINITIAL END AS F0_CONSENSUSINITIAL, CASE WHEN W.F1_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSINITIAL END AS F1_CONSENSUSINITIAL, 
                  CASE WHEN W.F2_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSINITIAL END AS F2_CONSENSUSINITIAL, CASE WHEN W.F3_CONSENSUSINITIAL BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_CONSENSUSINITIAL END AS F3_CONSENSUSINITIAL, CASE WHEN W.F6_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSINITIAL END AS F6_CONSENSUSINITIAL, 
                  CASE WHEN W.F0_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSINITIAL_V03 END AS F0_CONSENSUSINITIAL_V03, CASE WHEN W.F1_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_CONSENSUSINITIAL_V03 END AS F1_CONSENSUSINITIAL_V03, CASE WHEN W.F2_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_CONSENSUSINITIAL_V03 END AS F2_CONSENSUSINITIAL_V03, CASE WHEN W.F3_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_CONSENSUSINITIAL_V03 END AS F3_CONSENSUSINITIAL_V03, CASE WHEN W.F6_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_CONSENSUSINITIAL_V03 END AS F6_CONSENSUSINITIAL_V03, CASE WHEN W.F0_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSFINAL END AS F0_CONSENSUSFINAL, 
                  CASE WHEN W.F1_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINAL END AS F1_CONSENSUSFINAL, CASE WHEN W.F2_CONSENSUSFINAL BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_CONSENSUSFINAL END AS F2_CONSENSUSFINAL, CASE WHEN W.F3_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F3_CONSENSUSFINAL END AS F3_CONSENSUSFINAL, 
                  CASE WHEN W.F6_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINAL END AS F6_CONSENSUSFINAL, CASE WHEN W.F0_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_CONSENSUSFINAL_V03 END AS F0_CONSENSUSFINAL_V03, CASE WHEN W.F1_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINAL_V03 END AS F1_CONSENSUSFINAL_V03, 
                  CASE WHEN W.F2_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSFINAL_V03 END AS F2_CONSENSUSFINAL_V03, CASE WHEN W.F3_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_CONSENSUSFINAL_V03 END AS F3_CONSENSUSFINAL_V03, CASE WHEN W.F6_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINAL_V03 END AS F6_CONSENSUSFINAL_V03, 
                  CASE WHEN W.F0_CONSENSUSPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSPGI END AS F0_CONSENSUSPGI, W.F0_STATISTICAL, W.F1_STATISTICAL, W.F2_STATISTICAL, W.F3_STATISTICAL, W.F6_STATISTICAL, 
                  W.F0_STATISTICAL_V03, W.F1_STATISTICAL_V03, W.F2_STATISTICAL_V03, W.F3_STATISTICAL_V03, W.F6_STATISTICAL_V03, CASE WHEN W.F0_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_MARKETINGCOLLABORATIVE END AS F0_MARKETINGCOLLABORATIVE, CASE WHEN W.F1_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_MARKETINGCOLLABORATIVE END AS F1_MARKETINGCOLLABORATIVE, CASE WHEN W.F2_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_MARKETINGCOLLABORATIVE END AS F2_MARKETINGCOLLABORATIVE, CASE WHEN W.F3_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_MARKETINGCOLLABORATIVE END AS F3_MARKETINGCOLLABORATIVE, CASE WHEN W.F6_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_MARKETINGCOLLABORATIVE END AS F6_MARKETINGCOLLABORATIVE, CASE WHEN W.F0_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_MARKETINGCOLLABORATIVE_V03 END AS F0_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F1_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_MARKETINGCOLLABORATIVE_V03 END AS F1_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F2_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_MARKETINGCOLLABORATIVE_V03 END AS F2_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F3_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_MARKETINGCOLLABORATIVE_V03 END AS F3_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F6_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_MARKETINGCOLLABORATIVE_V03 END AS F6_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F0_CONSENSUSFINALPGI BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_CONSENSUSFINALPGI END AS F0_CONSENSUSFINALPGI, CASE WHEN W.F1_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F1_CONSENSUSFINALPGI END AS F1_CONSENSUSFINALPGI, 
                  CASE WHEN W.F2_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F2_CONSENSUSFINALPGI END AS F2_CONSENSUSFINALPGI, CASE WHEN W.F3_CONSENSUSFINALPGI BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_CONSENSUSFINALPGI END AS F3_CONSENSUSFINALPGI, CASE WHEN W.F6_CONSENSUSFINALPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F6_CONSENSUSFINALPGI END AS F6_CONSENSUSFINALPGI, 
                  CASE WHEN W.F0_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F0_CONSENSUSFINALPGI_V03 END AS F0_CONSENSUSFINALPGI_V03, CASE WHEN W.F1_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_CONSENSUSFINALPGI_V03 END AS F1_CONSENSUSFINALPGI_V03, CASE WHEN W.F2_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_CONSENSUSFINALPGI_V03 END AS F2_CONSENSUSFINALPGI_V03, CASE WHEN W.F3_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_CONSENSUSFINALPGI_V03 END AS F3_CONSENSUSFINALPGI_V03, CASE WHEN W.F6_CONSENSUSFINALPGI_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_CONSENSUSFINALPGI_V03 END AS F6_CONSENSUSFINALPGI_V03, CASE WHEN W.F0_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_SALESCOLLABORATIVE END AS F0_SALESCOLLABORATIVE, CASE WHEN W.F1_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_SALESCOLLABORATIVE END AS F1_SALESCOLLABORATIVE, CASE WHEN W.F2_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_SALESCOLLABORATIVE END AS F2_SALESCOLLABORATIVE, CASE WHEN W.F3_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_SALESCOLLABORATIVE END AS F3_SALESCOLLABORATIVE, CASE WHEN W.F6_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_SALESCOLLABORATIVE END AS F6_SALESCOLLABORATIVE, CASE WHEN W.F0_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F0_SALESCOLLABORATIVE_V03 END AS F0_SALESCOLLABORATIVE_V03, CASE WHEN W.F1_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F1_SALESCOLLABORATIVE_V03 END AS F1_SALESCOLLABORATIVE_V03, CASE WHEN W.F2_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F2_SALESCOLLABORATIVE_V03 END AS F2_SALESCOLLABORATIVE_V03, CASE WHEN W.F3_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F3_SALESCOLLABORATIVE_V03 END AS F3_SALESCOLLABORATIVE_V03, CASE WHEN W.F6_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F6_SALESCOLLABORATIVE_V03 END AS F6_SALESCOLLABORATIVE_V03, W.F0_PRODUCTCOLLABORATIVE, W.F1_PRODUCTCOLLABORATIVE, W.F2_PRODUCTCOLLABORATIVE, 
                  W.F3_PRODUCTCOLLABORATIVE, W.F6_PRODUCTCOLLABORATIVE, W.F0_PRODUCTCOLLABORATIVE_V03, W.F1_PRODUCTCOLLABORATIVE_V03, W.F2_PRODUCTCOLLABORATIVE_V03, W.F3_PRODUCTCOLLABORATIVE_V03, 
                  W.F6_PRODUCTCOLLABORATIVE_V03, W.F0_CUSTOMERCOLLABORATIVE, W.F1_CUSTOMERCOLLABORATIVE, W.F2_CUSTOMERCOLLABORATIVE, W.F3_CUSTOMERCOLLABORATIVE, W.F6_CUSTOMERCOLLABORATIVE, 
                  W.F0_CUSTOMERCOLLABORATIVE_V03, W.F1_CUSTOMERCOLLABORATIVE_V03, W.F2_CUSTOMERCOLLABORATIVE_V03, W.F3_CUSTOMERCOLLABORATIVE_V03, W.F6_CUSTOMERCOLLABORATIVE_V03, W.F0_SCENARIOA, 
                  W.F1_SCENARIOA, W.F2_SCENARIOA, W.F3_SCENARIOA, W.F6_SCENARIOA, W.F0_SCENARIOA_V03, W.F1_SCENARIOA_V03, W.F2_SCENARIOA_V03, W.F3_SCENARIOA_V03, W.F6_SCENARIOA_V03, W.F0_SCENARIOB, 
                  W.F1_SCENARIOB, W.F2_SCENARIOB, W.F3_SCENARIOB, W.F6_SCENARIOB, W.F0_SCENARIOB_V03, W.F1_SCENARIOB_V03, W.F2_SCENARIOB_V03, W.F3_SCENARIOB_V03, W.F6_SCENARIOB_V03, W.YEARLYBUDGET, 
                  W.YEARLYBUDGET_V03, W.CONSENSUSINITIALPGI, W.CONSENSUSINITIALPGI_V03, W.SCENARIOAPGI, W.SCENARIOAPGI_V03, W.SCENARIOBPGI, W.SCENARIOBPGI_V03, W.OPENORDERS, W.OPENORDERS_V03, 
                  W.F4_CONSENSUSFINALPGI, W.F5_CONSENSUSFINALPGI, W.F4_CONSENSUSFINALPGI_V03, W.F5_CONSENSUSFINALPGI_V03, CASE WHEN W.F4_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_SALESCOLLABORATIVE END AS F4_SALESCOLLABORATIVE, CASE WHEN W.F5_SALESCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_SALESCOLLABORATIVE END AS F5_SALESCOLLABORATIVE, CASE WHEN W.F4_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_SALESCOLLABORATIVE_V03 END AS F4_SALESCOLLABORATIVE_V03, CASE WHEN W.F5_SALESCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_SALESCOLLABORATIVE_V03 END AS F5_SALESCOLLABORATIVE_V03, W.F4_PRODUCTCOLLABORATIVE, W.F5_PRODUCTCOLLABORATIVE, W.F4_PRODUCTCOLLABORATIVE_V03, 
                  W.F5_PRODUCTCOLLABORATIVE_V03, W.F4_CUSTOMERCOLLABORATIVE, W.F5_CUSTOMERCOLLABORATIVE, W.F4_CUSTOMERCOLLABORATIVE_V03, W.F5_CUSTOMERCOLLABORATIVE_V03, W.F4_SCENARIOA, W.F5_SCENARIOA, 
                  W.F4_SCENARIOA_V03, W.F5_SCENARIOA_V03, W.F4_SCENARIOB, W.F5_SCENARIOB, W.F4_SCENARIOB_V03, W.F5_SCENARIOB_V03, CASE WHEN W.F4_BALANCED BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_BALANCED END AS F4_BALANCED, CASE WHEN W.F5_BALANCED BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_BALANCED END AS F5_BALANCED, CASE WHEN W.F4_BALANCED_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_BALANCED_V03 END AS F4_BALANCED_V03, CASE WHEN W.F5_BALANCED_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_BALANCED_V03 END AS F5_BALANCED_V03, 
                  CASE WHEN W.F4_CONSENSUSINITIAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSINITIAL END AS F4_CONSENSUSINITIAL, CASE WHEN W.F5_CONSENSUSINITIAL BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_CONSENSUSINITIAL END AS F5_CONSENSUSINITIAL, CASE WHEN W.F5_CONSENSUSINITIAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSINITIAL_V03 END AS F5_CONSENSUSINITIAL_V03, 
                  CASE WHEN W.F4_CONSENSUSFINAL BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSFINAL END AS F4_CONSENSUSFINAL, CASE WHEN W.F5_CONSENSUSFINAL BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_CONSENSUSFINAL END AS F5_CONSENSUSFINAL, CASE WHEN W.F4_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSFINAL_V03 END AS F4_CONSENSUSFINAL_V03, 
                  CASE WHEN W.F5_CONSENSUSFINAL_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSFINAL_V03 END AS F5_CONSENSUSFINAL_V03, CASE WHEN W.F4_CONSENSUSPGI BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_CONSENSUSPGI END AS F4_CONSENSUSPGI, CASE WHEN W.F5_CONSENSUSPGI BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F5_CONSENSUSPGI END AS F5_CONSENSUSPGI, 
                  CASE WHEN W.F4_CONSENSUSPGI_V03 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE F4_CONSENSUSPGI_V03 END AS F4_CONSENSUSPGI_V03, CASE WHEN W.F5_CONSENSUSPGI_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_CONSENSUSPGI_V03 END AS F5_CONSENSUSPGI_V03, W.F4_STATISTICAL, W.F5_STATISTICAL, W.F4_STATISTICAL_V03, W.F5_STATISTICAL_V03, CASE WHEN W.F4_MARKETINGCOLLABORATIVE BETWEEN 
                  0.0001 AND 0.009 THEN 0 ELSE F4_MARKETINGCOLLABORATIVE END AS F4_MARKETINGCOLLABORATIVE, CASE WHEN W.F5_MARKETINGCOLLABORATIVE BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_MARKETINGCOLLABORATIVE END AS F5_MARKETINGCOLLABORATIVE, CASE WHEN W.F4_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F4_MARKETINGCOLLABORATIVE_V03 END AS F4_MARKETINGCOLLABORATIVE_V03, CASE WHEN W.F5_MARKETINGCOLLABORATIVE_V03 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE F5_MARKETINGCOLLABORATIVE_V03 END AS F5_MARKETINGCOLLABORATIVE_V03, W.OPERATIONAL, W.OPERATIONAL_V03, W.SALESQUANTITY_ACT_FIN, W.SALESQUANTITY_ADJ_FIN, 
                  W.SALESREVENUE_ACT_FIN, W.SALESREVENUE_ADJ_FIN, W.CONSINIT_REVVAR_TOTAL, W.CONSINIT_REVVAR_CURRENCY, W.CONSINIT_REVVAR_VOLUME, W.CONSINIT_REVVAR_PRICE, W.CONSFIN_REVVAR_TOTAL, 
                  W.CONSFIN_REVVAR_CURRENCY, W.CONSFIN_REVVAR_VOLUME, W.CONSFIN_REVVAR_PRICE, W.BALANCED_REVVAR_TOTAL, W.BALANCED_REVVAR_CURRENCY, W.BALANCED_REVVAR_VOLUME, 
                  W.BALANCED_REVVAR_PRICE, W.CONSFINPGI_REVVAR_TOTAL, W.CONSFINPGI_REVVAR_CURRENCY, W.CONSFINPGI_REVVAR_VOLUME, W.CONSFINPGI_REVVAR_PRICE, W.DELIVERY, W.DELIVERY_V03, 
                  W.SALESPRICEFINEDITABLE, W.OPENORDERSCLOSEDDELIVERY, W.OPENORDERSCLOSEDDELIVERY_V03
FROM     LKS_SILVER.FCTWATERFALL AS W INNER JOIN
                  LKS_SILVER.FORECASTITEM AS I ON W.FORECASTITEMID = I.FORECASTITEMID
        join previous_cycle_cte on 1 = 1


-- For every forecastitem that has no record for one of the 3 previous months - add a record for M-1

UNION 
SELECT DISTINCT I.FORECASTITEMID 
, CAST (previous_cycle_cte.previous_cycle AS TIMESTAMP) AS FROMDUEDATE ,CONCAT(W.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE,
0, I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID , I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID
,0
,DATE_FORMAT(CAST (previous_cycle_cte.previous_cycle AS TIMESTAMP), 'yyyy-MM') AS DEMMONYEAR
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
 
FROM LKS_SILVER.FCTWATERFALL W
 
JOIN        LKS_SILVER.FORECASTITEM I
ON          W.FORECASTITEMID = I.FORECASTITEMID
and I.ADSTAT = 'A'
join previous_cycle_cte on 1 = 1
-- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
 
WHERE I.FORECASTITEMID NOT IN 
(
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL
join previous_cycle_cte on 1 = 1 
WHERE 
CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= 0 
AND
CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<= 2  

and ADSTAT = 'A'
)
and W.ADSTAT = 'A'


-- For every forecastitem that has no record for one of the 12 next months - add a record for M0

UNION 
SELECT DISTINCT I.FORECASTITEMID ,CAST(ADD_MONTHS(previous_cycle_cte.previous_cycle,1) AS TIMESTAMP) AS FROMDUEDATE,CONCAT(W.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE, 
0, I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID , I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID
,-1
,DATE_FORMAT(ADD_MONTHS(previous_cycle_cte.previous_cycle,1), 'yyyy-MM') AS DEMMONYEAR
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
 
FROM LKS_SILVER.FCTWATERFALL W
 
JOIN        LKS_SILVER.FORECASTITEM I
ON          W.FORECASTITEMID = I.FORECASTITEMID
and I.ADSTAT = 'A'
-- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
 join previous_cycle_cte on 1 = 1
WHERE I.FORECASTITEMID NOT IN 
(
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL 
join previous_cycle_cte on 1 = 1
WHERE 
CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<=-1
AND
CAST( months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= -12 

and ADSTAT = 'A'
)
and W.ADSTAT = 'A'


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


WITH previous_cycle_cte AS (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
)

SELECT COUNT(*) FROM ( 
   
SELECT DISTINCT I.FORECASTITEMID ,CAST(ADD_MONTHS(previous_cycle_cte.previous_cycle,1) AS TIMESTAMP) AS FROMDUEDATE,CONCAT(I.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE, 
-- W.PK_FCTWATERFALL_ID,
 I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID , I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID
,-1
,DATE_FORMAT(ADD_MONTHS(previous_cycle_cte.previous_cycle,1), 'yyyy-MM') AS DEMMONYEAR
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
 
SELECT I.FORECASTITEMID 
FROM LKS_SILVER.FCTWATERFALL W
 
JOIN        LKS_SILVER.FORECASTITEM I
ON          W.FORECASTITEMID = I.FORECASTITEMID
and I.ADSTAT = 'A'
-- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
 join previous_cycle_cte on 1 = 1

WHERE I.FORECASTITEMID NOT IN 
(
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL 
join previous_cycle_cte on 1 = 1
WHERE 
CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<=-1
AND
CAST( months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= -12 

and ADSTAT = 'A'
)
and W.ADSTAT = 'A'

)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# - 209859 ->  23141
# - 201637 ->  126722
# - 8106761
# 
# 
# 


# CELL ********************

SELECT COUNT(*)
FROM (
SELECT DISTINCT  I.FORECASTITEMID  FROM LKS_SILVER.FCTWATERFALL W
 JOIN LKS_SILVER.FORECASTITEM I
ON W.FORECASTITEMID = I.FORECASTITEMID
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


WITH previous_cycle_cte AS (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
)

-- WITH previous_cycle_cte AS (
--     SELECT MAX(PK_FCTWATERFALL_ID) AS PK_FCTWATERFALL_ID
--     FROM LKS_SILVER.FCTWATERFALL 
--     WHERE ADSTAT = 'A'
--         GROUP BY UNIQUEID,FORECASTITEMID 
-- )

SELECT COUNT(*)
FROM (

SELECT DISTINCT I.FORECASTITEMID ,
CAST(ADD_MONTHS(previous_cycle_cte.previous_cycle,1) AS TIMESTAMP) AS FROMDUEDATE,
CONCAT(I.FORECASTITEMID, '|', CAST(previous_cycle_cte.previous_cycle AS STRING)) AS FORECASTITEM_DATE, 
--  W.PK_FCTWATERFALL_ID,
 I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID ,
  I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID
,-1
,DATE_FORMAT(ADD_MONTHS(previous_cycle_cte.previous_cycle,1), 'yyyy-MM') AS DEMMONYEAR
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
 
FROM LKS_SILVER.FCTWATERFALL W
 
JOIN        LKS_SILVER.FORECASTITEM I
ON          W.FORECASTITEMID = I.FORECASTITEMID
and I.ADSTAT = 'A'
-- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
join previous_cycle_cte on 1 = 1
WHERE I.FORECASTITEMID NOT IN 
(
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL 
join previous_cycle_cte on 1 = 1
WHERE 
CAST( months_between( previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )<=-1
AND
CAST( months_between(previous_cycle_cte.previous_cycle, FROMDUEDATE ) AS INT )>= -12 

and ADSTAT = 'A'
)
and W.ADSTAT = 'A'

)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Bronze Debug

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT * FROM LKS_BRONZE.BUSINESSSEGMENT LIMIT 1000

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# This cell is generated from runtime parameters. Learn more: https://go.microsoft.com/fwlink/?linkid=2161015
YEAR = "2024"
MONTH = "05"
DAY = "26"
file_name = "BUSINESSSEGMENT"
table_name = "BUSINESSSEGMENT"
file_format = "parquet"
folder_name = "businesssegment"
target_folder = "DUPONT"
workspace = "394872b5-1dda-4892-bad3-fe5f915f59fa"
bronze_lhs = "33998b1b-5470-4cfc-bd94-60b72a2ee61d"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

file_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Files/{target_folder}/{folder_name}/YEAR={YEAR}/MONTH={MONTH}/DAY={DAY}/{file_name}.{file_format}"
target_table_path = f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}/Tables/{table_name}"

delta_df = spark.read.format(file_format).load(file_path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(delta_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import * 


display(delta_df.withColumn(f"PK_{table_name}_ID",    concat(
        lit(YEAR),
        lit(MONTH),
        lit(DAY),
        monotonically_increasing_id()
    ).cast("bigint")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT COUNT(*) FROM LKS_GOLD.D_FORECASTITEM


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT COUNT(*) FROM (SELECT F.PK_FORECASTITEM_ID,ISM.PK_ITEMSEGMENTATION_ID AS FK_ITEMSEGMENTATION_ID,
NS.PK_NODESEGMENTATION_ID AS FK_NODESEGMENTATION_ID,
 F.FORECASTITEMID ,PRODUCTID ,CURRENCYID ,CUSTOMERID ,BUSINESSSEGMENTID ,
 COUNTRY ,FORECASTITEMGROUP AS PRIORITY ,FORECASTITEMGROUP1 ,FORECASTITEMGROUP2 AS ULTIMATEDESTINATION ,
 FORECASTITEMGROUP3 AS CUSTOMERSEGMENT ,FORECASTITEMGROUP4 AS CUSTOMER_PRIORITY ,FORECASTITEMGROUP5 ,FORECASTITEMGROUP6 AS DEMANDFAMILY ,
 FORECASTTYPEID ,LOCATIONID ,MUATTRIBUTE1 AS SUBREGION ,MUATTRIBUTE2 AS DERIVEDLOB ,MUATTRIBUTE3 ,PREFLOCATIONID AS PREFEREDSHIPFROM ,
 PROFITCENTERID ,REGION ,SALESOWNERID AS SALES_REP ,FORECASTITEMGROUP7 AS MARKETINDUSTRY ,FORECASTITEMGROUP8 AS MARKETSEGMENT ,
 FORECASTITEMGROUP9 AS MARKETSUBSEGMENT ,FORECASTITEMGROUP10 AS DEMANDSUBFAMILY ,FORECASTITEMGROUP11 ,FORECASTITEMGROUP12 AS SALES_MANAGER ,
 FORECASTITEMGROUP13 ,ISNULL(FORECASTITEMGROUP14) AS GENERIC_ATTRIBUTE ,PRODLOCGROUP1 ,PRODLOCGROUP4 ,ENDUSER ,PRODUCTID + '/' + REGION AS PRODUCTREGION ,
 CASE WHEN FORECASTITEMGROUP1 = '' THEN NULL ELSE FORECASTITEMGROUP1 END AS DEMANDCATEGORY ,LEFT(NS.SEGMENTATIONID,1) AS ABC_CLASS_CALCULATED ,
 RIGHT(NS.SEGMENTATIONID,1) AS XYZ_SEGMENTATION_CALCULATED ,LEFT(NS.SEGMENTATIONID,1) + RIGHT(NS.SEGMENTATIONID,1) AS ABC_XYZ_CALCULATED ,
 ABC_CLASS ,XYZ_FORECASTABLE ,ABC_CLASS + XYZ_FORECASTABLE AS ABC_XYZ ,
 CASE WHEN XYZ_FORECASTABLE = 'X' THEN 'stat' WHEN XYZ_FORECASTABLE = 'Y' THEN CASE WHEN ABC_CLASS ='A' THEN 'collab' WHEN ABC_CLASS in ('B','C') THEN 'stat' END
  WHEN XYZ_FORECASTABLE = 'Z' THEN CASE WHEN ABC_CLASS IN ('A','B') THEN 'collab' WHEN ABC_CLASS = 'C' THEN 'stat' END
   WHEN XYZ_FORECASTABLE IN ('S','M','O','P','Q','N','NS','','NOMAP' ) THEN 'collab' WHEN XYZ_FORECASTABLE IS NULL THEN 'collab' ELSE '' END
    ABC_XYZ_SEGMENT 
FROM LKS_SILVER.FORECASTITEM F LEFT JOIN LKS_SILVER.ITEMSEGMENTATION as ISM ON ISM.ITEMSEGMENTATIONID = F.FORECASTITEMID AND ISM.PARTITIONID = F.PARTITIONID 
LEFT JOIN LKS_SILVER.NODESEGMENTATION NS ON NS.NODESEGMENTATIONID = ISM.NODESEGMENTATIONID AND NS.ADSTAT = 'A' WHERE F.FORECASTITEMID IS NOT NULL 
 AND F.ADSTAT = 'A'
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT COUNT (*) FROM (
    
SELECT	DISTINCT I.FORECASTITEMID 
,FROMDUEDATE
,0
,DATE_FORMAT(FROMDUEDATE, 'yyyy-MM') AS previous_cycle
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
,0
 
FROM LKS_SILVER.FCTWATERFALL W
 
JOIN        LKS_SILVER.FORECASTITEM I
ON          W.FORECASTITEMID = I.FORECASTITEMID
and I.ADSTAT = 'A'
-- AND         I.FORECASTITEMGROUP1 <> 'InterSBU'
 
WHERE I.FORECASTITEMID NOT IN 
(
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL 
WHERE 
CAST( months_between( (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
), FROMDUEDATE ) AS INT )>= 0 
AND
CAST( months_between( (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
), FROMDUEDATE ) AS INT )<= 2  

and ADSTAT = 'A'
)
and W.ADSTAT = 'A'
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT count (*)from (SELECT  CONCAT(L.FORECASTITEMID, '|', CAST(L.FROMDUEDATE AS STRING)) AS FORECASTITEM_DATE, I.PRODUCTID, I.CUSTOMERID, I.REGION, I.BUSINESSSEGMENTID, L.FORECASTITEMID, L.FROMDUEDATE, L.SALESHISTORYRDD, 
                  L.DELIVERYHISTORY, L.PK_FCTFORECASTLAG_ID, I.PK_FORECASTITEM_ID AS FK_FORECASTITEM_ID, CASE WHEN L.STATISTICAL_LAG1 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE STATISTICAL_LAG1 END AS STATISTICAL_LAG1, 
                  CASE WHEN L.STATISTICAL_LAG2 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE STATISTICAL_LAG2 END AS STATISTICAL_LAG2, CASE WHEN L.STATISTICAL_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE STATISTICAL_LAG3 END AS STATISTICAL_LAG3, CASE WHEN L.STATISTICAL_LAG6 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE STATISTICAL_LAG6 END AS STATISTICAL_LAG6, 
                  CASE WHEN L.SALESCOLLABORATIVE_LAG1 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE SALESCOLLABORATIVE_LAG1 END AS SALESCOLLABORATIVE_LAG1, CASE WHEN L.SALESCOLLABORATIVE_LAG2 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE SALESCOLLABORATIVE_LAG2 END AS SALESCOLLABORATIVE_LAG2, CASE WHEN L.SALESCOLLABORATIVE_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE SALESCOLLABORATIVE_LAG3 END AS SALESCOLLABORATIVE_LAG3, CASE WHEN L.SALESCOLLABORATIVE_LAG6 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE SALESCOLLABORATIVE_LAG6 END AS SALESCOLLABORATIVE_LAG6, CASE WHEN L.MARKETINGCOLLABORATIVE_LAG1 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE MARKETINGCOLLABORATIVE_LAG1 END AS MARKETINGCOLLABORATIVE_LAG1, CASE WHEN L.MARKETINGCOLLABORATIVE_LAG2 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE MARKETINGCOLLABORATIVE_LAG2 END AS MARKETINGCOLLABORATIVE_LAG2, CASE WHEN L.MARKETINGCOLLABORATIVE_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE MARKETINGCOLLABORATIVE_LAG3 END AS MARKETINGCOLLABORATIVE_LAG3, CASE WHEN L.MARKETINGCOLLABORATIVE_LAG6 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE MARKETINGCOLLABORATIVE_LAG6 END AS MARKETINGCOLLABORATIVE_LAG6, CASE WHEN L.CONSENSUSFINAL_LAG1 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CONSENSUSFINAL_LAG1 END AS CONSENSUSFINAL_LAG1, CASE WHEN L.CONSENSUSFINAL_LAG2 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE CONSENSUSFINAL_LAG2 END AS CONSENSUSFINAL_LAG2, 
                  CASE WHEN L.CONSENSUSFINAL_LAG3 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE CONSENSUSFINAL_LAG3 END AS CONSENSUSFINAL_LAG3, CASE WHEN L.CONSENSUSFINAL_LAG6 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CONSENSUSFINAL_LAG6 END AS CONSENSUSFINAL_LAG6, CASE WHEN L.CONSENSUSINITIAL_LAG1 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE CONSENSUSINITIAL_LAG1 END AS CONSENSUSINITIAL_LAG1, 
                  CASE WHEN L.CONSENSUSINITIAL_LAG2 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE CONSENSUSINITIAL_LAG2 END AS CONSENSUSINITIAL_LAG2, CASE WHEN L.CONSENSUSINITIAL_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CONSENSUSINITIAL_LAG3 END AS CONSENSUSINITIAL_LAG3, CASE WHEN L.CONSENSUSINITIAL_LAG6 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE CONSENSUSINITIAL_LAG6 END AS CONSENSUSINITIAL_LAG6, 
                  CASE WHEN L.BALANCED_LAG1 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE BALANCED_LAG1 END AS BALANCED_LAG1, CASE WHEN L.BALANCED_LAG2 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE BALANCED_LAG2 END AS BALANCED_LAG2, CASE WHEN L.BALANCED_LAG3 BETWEEN 0.0001 AND 0.009 THEN 0 ELSE BALANCED_LAG3 END AS BALANCED_LAG3, CASE WHEN L.BALANCED_LAG6 BETWEEN 
                  0.0001 AND 0.009 THEN 0 ELSE BALANCED_LAG6 END AS BALANCED_LAG6, CASE WHEN L.CUSTOMERCOLLABORATIVE_LAG1 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CUSTOMERCOLLABORATIVE_LAG1 END AS CUSTOMERCOLLABORATIVE_LAG1, CASE WHEN L.CUSTOMERCOLLABORATIVE_LAG2 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CUSTOMERCOLLABORATIVE_LAG2 END AS CUSTOMERCOLLABORATIVE_LAG2, CASE WHEN L.CUSTOMERCOLLABORATIVE_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CUSTOMERCOLLABORATIVE_LAG3 END AS CUSTOMERCOLLABORATIVE_LAG3, CASE WHEN L.CUSTOMERCOLLABORATIVE_LAG6 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE CUSTOMERCOLLABORATIVE_LAG6 END AS CUSTOMERCOLLABORATIVE_LAG6, CASE WHEN L.PRODUCTCOLLABORATIVE_LAG1 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE PRODUCTCOLLABORATIVE_LAG1 END AS PRODUCTCOLLABORATIVE_LAG1, CASE WHEN L.PRODUCTCOLLABORATIVE_LAG2 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE PRODUCTCOLLABORATIVE_LAG2 END AS PRODUCTCOLLABORATIVE_LAG2, CASE WHEN L.PRODUCTCOLLABORATIVE_LAG3 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE PRODUCTCOLLABORATIVE_LAG3 END AS PRODUCTCOLLABORATIVE_LAG3, CASE WHEN L.PRODUCTCOLLABORATIVE_LAG6 BETWEEN 0.0001 AND 
                  0.009 THEN 0 ELSE PRODUCTCOLLABORATIVE_LAG6 END AS PRODUCTCOLLABORATIVE_LAG6, SALESPRICE
FROM     LKS_SILVER.FCTFORECASTLAG AS L INNER JOIN
                  LKS_SILVER.FORECASTITEM AS I ON L.FORECASTITEMID = I.FORECASTITEMID 
                --   AND I.FORECASTITEMGROUP1 <> 'InterSBU'
                    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

-- WITH previous_cycle AS (
--     SELECT MAX(FROMDUEDATE) AS previous_cycle
--     FROM LKS_SILVER.FCTFORECASTLAG 
--     WHERE ADSTAT = 'A'
-- )
SELECT COUNT (*) FROM (  
SELECT DISTINCT FORECASTITEMID
FROM LKS_SILVER.FCTWATERFALL 
WHERE 
CAST( months_between( (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
), FROMDUEDATE ) AS INT )>= 0 
AND
CAST( months_between( (
    SELECT MAX(FROMDUEDATE) AS previous_cycle
    FROM LKS_SILVER.FCTFORECASTLAG 
    WHERE ADSTAT = 'A'
), FROMDUEDATE ) AS INT )<= 2  

and ADSTAT = 'A'
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT * FROM LKS_GOLD.D_PRODUCT
WHERE PRODUCTID = 1 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT *
FROM (
    SELECT  PK_PRODUCT_ID,P.PRODUCTID , BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,LOB ,PRODUCTGROUP , PRODUCTCLASSTEXT , PRODUCTCLASSCODE , DEMANDPRODUCTGROUPTEXT , DEMANDPRODUCTGROUPCODE , DEMANDPRODUCTSUBGROUPTEXT , DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID , PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 , PRODUCTTYPECODE , FRB08TEXT , FRB08CODE , FRB07CODE ,PRODUCTHIERARCHYLEVEL6 , FRB09TEXT , FRB09CODE , FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 , DEMANDPRODUCTGROUP , DEMANDPRODUCTSUBGROUP , PRODUCTIDDESC , _FACTOR ,FACTOR,UNITID
    FROM (SELECT PK_PRODUCT_ID,PRODUCTID ,INTUNITID AS BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,BUSINESSSEGMENTID AS LOB ,PRODUCTGROUP ,PRODUCTGROUP1 AS PRODUCTCLASSTEXT ,PRODUCTGROUP2 AS PRODUCTCLASSCODE ,PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT ,PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE ,PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT ,PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID ,PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 ,PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE ,PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL4 AS FRB08CODE ,PRODUCTHIERARCHYLEVEL5 AS FRB07CODE ,PRODUCTHIERARCHYLEVEL6 ,PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT ,PRODUCTHIERARCHYLEVEL8 AS FRB09CODE ,PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 ,CONCAT(P.PRODUCTGROUP3,'/',P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP ,CONCAT(P.PRODUCTGROUP5,'/',P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP ,CONCAT(P.DESCRIPTION,'/',P.PRODUCTID) AS PRODUCTIDDESC ,1 AS _FACTOR FROM LKS_SILVER.PRODUCT P) P 
    JOIN 
    (SELECT 
    CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
    PRODUCTID,
    RV.UNITID,
    FACTOR,
    U.REPORTINGCURRENCYNO,
    CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'KG' THEN 2 WHEN U.UNITID = 'EA' THEN 3 WHEN U.UNITID = 'LT' THEN 4 WHEN U.UNITID = 'GAL' THEN 5
  WHEN U.UNITID = 'SM' THEN 6 WHEN U.UNITID = 'SF' THEN 7 WHEN U.UNITID = 'GA' THEN 8 WHEN U.UNITID = 'KT' THEN 9 WHEN U.UNITID = 'TB' THEN 10 
  WHEN U.UNITID = 'GR' THEN 11 WHEN U.UNITID = 'CR' THEN 12 WHEN U.UNITID = 'CQ' THEN 13 WHEN U.UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO,
    PK_UNIT_ID,
    PK_REPORTPRODUCTUNITCONV_ID
FROM 
    LKS_SILVER.REPORTPRODUCTUNITCONV RV
JOIN LKS_SILVER.UNIT U
ON RV.UNITID = U.UNITID
WHERE 
    RV.ADSTAT = 'A' AND  U.REPORTINGUNITNO > 0
UNION 
SELECT 
    CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
    PRODUCTID,
    RV.UNITID,
    FACTOR,
    U.REPORTINGCURRENCYNO,
    0,
    PK_UNIT_ID,
    PK_REPORTPRODUCTUNITCONV_ID
FROM 
    LKS_SILVER.REPORTPRODUCTUNITCONV RV
JOIN LKS_SILVER.UNIT U
ON RV.UNITID = U.UNITID
 WHERE   RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0)
 
  PU ON P.PRODUCTID = PU.PRODUCTID 

)
PIVOT (
    MAX(FACTOR)
    FOR UNITID IN ('USD', 'PUM','KG','EA','LT','GAL','SM','GA','SF','KT','GR','CQ','BO') -- Add distinct unit IDs here
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC WITH base_data AS (
# MAGIC     SELECT 
# MAGIC         PK_PRODUCT_ID,
# MAGIC         P.PRODUCTID,
# MAGIC         BASEUNITOFMEASURE,
# MAGIC         EXTUNITID,
# MAGIC         DESCRIPTION,
# MAGIC         LABEL,
# MAGIC         LOB,
# MAGIC         PRODUCTGROUP,
# MAGIC         PRODUCTCLASSTEXT,
# MAGIC         PRODUCTCLASSCODE,
# MAGIC         DEMANDPRODUCTGROUPTEXT,
# MAGIC         DEMANDPRODUCTGROUPCODE,
# MAGIC         DEMANDPRODUCTSUBGROUPTEXT,
# MAGIC         DEMANDPRODUCTSUBGROUPCODE,
# MAGIC         PRODUCTHIERARCHYID,
# MAGIC         PRODUCTTYPETEXT,
# MAGIC         PRODUCTHIERARCHYLEVEL10,
# MAGIC         PRODUCTHIERARCHYLEVEL11,
# MAGIC         PRODUCTHIERARCHYLEVEL12,
# MAGIC         PRODUCTHIERARCHYLEVEL13,
# MAGIC         PRODUCTTYPECODE,
# MAGIC         FRB08TEXT,
# MAGIC         FRB08CODE,
# MAGIC         FRB07CODE,
# MAGIC         PRODUCTHIERARCHYLEVEL6,
# MAGIC         FRB09TEXT,
# MAGIC         FRB09CODE,
# MAGIC         FRB07TEXT,
# MAGIC         PRODUCTGROUP7,
# MAGIC         PRODUCTGROUP8,
# MAGIC         PRODUCTGROUP9,
# MAGIC         FRB05CODE,
# MAGIC         FRB05TEXT,
# MAGIC         FRB06CODE,
# MAGIC         FRB06TEXT,
# MAGIC         PRODUCTHIERARCHYLEVEL14,
# MAGIC         DEMANDPRODUCTGROUP,
# MAGIC         DEMANDPRODUCTSUBGROUP,
# MAGIC         PRODUCTIDDESC,
# MAGIC         _FACTOR,
# MAGIC         PU.UNITID,
# MAGIC         PU.FACTOR
# MAGIC     FROM (
# MAGIC         SELECT 
# MAGIC             PK_PRODUCT_ID,
# MAGIC             PRODUCTID,
# MAGIC             INTUNITID AS BASEUNITOFMEASURE,
# MAGIC             EXTUNITID,
# MAGIC             DESCRIPTION,
# MAGIC             LABEL,
# MAGIC             BUSINESSSEGMENTID AS LOB,
# MAGIC             PRODUCTGROUP,
# MAGIC             PRODUCTGROUP1 AS PRODUCTCLASSTEXT,
# MAGIC             PRODUCTGROUP2 AS PRODUCTCLASSCODE,
# MAGIC             PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT,
# MAGIC             PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE,
# MAGIC             PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT,
# MAGIC             PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE,
# MAGIC             PRODUCTHIERARCHYID,
# MAGIC             PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT,
# MAGIC             PRODUCTHIERARCHYLEVEL10,
# MAGIC             PRODUCTHIERARCHYLEVEL11,
# MAGIC             PRODUCTHIERARCHYLEVEL12,
# MAGIC             PRODUCTHIERARCHYLEVEL13,
# MAGIC             PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE,
# MAGIC             PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT,
# MAGIC             PRODUCTHIERARCHYLEVEL4 AS FRB08CODE,
# MAGIC             PRODUCTHIERARCHYLEVEL5 AS FRB07CODE,
# MAGIC             PRODUCTHIERARCHYLEVEL6,
# MAGIC             PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT,
# MAGIC             PRODUCTHIERARCHYLEVEL8 AS FRB09CODE,
# MAGIC             PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT,
# MAGIC             PRODUCTGROUP7,
# MAGIC             PRODUCTGROUP8,
# MAGIC             PRODUCTGROUP9,
# MAGIC             FRB05CODE,
# MAGIC             FRB05TEXT,
# MAGIC             FRB06CODE,
# MAGIC             FRB06TEXT,
# MAGIC             PRODUCTHIERARCHYLEVEL14,
# MAGIC             CONCAT(P.PRODUCTGROUP3, '/', P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP,
# MAGIC             CONCAT(P.PRODUCTGROUP5, '/', P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP,
# MAGIC             CONCAT(P.DESCRIPTION, '/', P.PRODUCTID) AS PRODUCTIDDESC,
# MAGIC             1 AS _FACTOR
# MAGIC         FROM LKS_SILVER.PRODUCT P
# MAGIC     ) P
# MAGIC     JOIN (
# MAGIC         SELECT 
# MAGIC             PRODUCTID,
# MAGIC             UNITID,
# MAGIC             FACTOR
# MAGIC         FROM (
# MAGIC             SELECT 
# MAGIC                 PRODUCTID,
# MAGIC                 RV.UNITID,
# MAGIC                 FACTOR,
# MAGIC                 ROW_NUMBER() OVER (PARTITION BY PRODUCTID, RV.UNITID ORDER BY FACTOR DESC) AS rn
# MAGIC             FROM 
# MAGIC                 LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC             JOIN LKS_SILVER.UNIT U
# MAGIC             ON RV.UNITID = U.UNITID
# MAGIC             WHERE 
# MAGIC                 RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0
# MAGIC         ) tmp
# MAGIC         WHERE rn = 1
# MAGIC     ) PU
# MAGIC     ON P.PRODUCTID = PU.PRODUCTID
# MAGIC )
# MAGIC SELECT 
# MAGIC     PK_PRODUCT_ID,
# MAGIC     PRODUCTID,
# MAGIC     BASEUNITOFMEASURE,
# MAGIC     EXTUNITID,
# MAGIC     DESCRIPTION,
# MAGIC     LABEL,
# MAGIC     LOB,
# MAGIC     PRODUCTGROUP,
# MAGIC     PRODUCTCLASSTEXT,
# MAGIC     PRODUCTCLASSCODE,
# MAGIC     DEMANDPRODUCTGROUPTEXT,
# MAGIC     DEMANDPRODUCTGROUPCODE,
# MAGIC     DEMANDPRODUCTSUBGROUPTEXT,
# MAGIC     DEMANDPRODUCTSUBGROUPCODE,
# MAGIC     PRODUCTHIERARCHYID,
# MAGIC     PRODUCTTYPETEXT,
# MAGIC     PRODUCTHIERARCHYLEVEL10,
# MAGIC     PRODUCTHIERARCHYLEVEL11,
# MAGIC     PRODUCTHIERARCHYLEVEL12,
# MAGIC     PRODUCTHIERARCHYLEVEL13,
# MAGIC     PRODUCTTYPECODE,
# MAGIC     FRB08TEXT,
# MAGIC     FRB08CODE,
# MAGIC     FRB07CODE,
# MAGIC     PRODUCTHIERARCHYLEVEL6,
# MAGIC     FRB09TEXT,
# MAGIC     FRB09CODE,
# MAGIC     FRB07TEXT,
# MAGIC     PRODUCTGROUP7,
# MAGIC     PRODUCTGROUP8,
# MAGIC     PRODUCTGROUP9,
# MAGIC     FRB05CODE,
# MAGIC     FRB05TEXT,
# MAGIC     FRB06CODE,
# MAGIC     FRB06TEXT,
# MAGIC     PRODUCTHIERARCHYLEVEL14,
# MAGIC     DEMANDPRODUCTGROUP,
# MAGIC     DEMANDPRODUCTSUBGROUP,
# MAGIC     PRODUCTIDDESC,
# MAGIC     _FACTOR,
# MAGIC     MAX(CASE WHEN UNITID = 'USD' THEN FACTOR ELSE NULL END) AS USD,
# MAGIC     MAX(CASE WHEN UNITID = 'PUM' THEN FACTOR ELSE NULL END) AS PUM,
# MAGIC     MAX(CASE WHEN UNITID = 'KG' THEN FACTOR ELSE NULL END) AS KG,
# MAGIC     MAX(CASE WHEN UNITID = 'EA' THEN FACTOR ELSE NULL END) AS EA,
# MAGIC     MAX(CASE WHEN UNITID = 'LT' THEN FACTOR ELSE NULL END) AS LT,
# MAGIC     MAX(CASE WHEN UNITID = 'GAL' THEN FACTOR ELSE NULL END) AS GAL,
# MAGIC     MAX(CASE WHEN UNITID = 'SM' THEN FACTOR ELSE NULL END) AS SM,
# MAGIC     MAX(CASE WHEN UNITID = 'GA' THEN FACTOR ELSE NULL END) AS GA,
# MAGIC     MAX(CASE WHEN UNITID = 'SF' THEN FACTOR ELSE NULL END) AS SF,
# MAGIC     MAX(CASE WHEN UNITID = 'KT' THEN FACTOR ELSE NULL END) AS KT,
# MAGIC     MAX(CASE WHEN UNITID = 'GR' THEN FACTOR ELSE NULL END) AS GR,
# MAGIC     MAX(CASE WHEN UNITID = 'CQ' THEN FACTOR ELSE NULL END) AS CQ,
# MAGIC     MAX(CASE WHEN UNITID = 'BO' THEN FACTOR ELSE NULL END) AS BO
# MAGIC FROM base_data
# MAGIC GROUP BY 
# MAGIC     PK_PRODUCT_ID,
# MAGIC     PRODUCTID,
# MAGIC     BASEUNITOFMEASURE,
# MAGIC     EXTUNITID,
# MAGIC     DESCRIPTION,
# MAGIC     LABEL,
# MAGIC     LOB,
# MAGIC     PRODUCTGROUP,
# MAGIC     PRODUCTCLASSTEXT,
# MAGIC     PRODUCTCLASSCODE,
# MAGIC     DEMANDPRODUCTGROUPTEXT,
# MAGIC     DEMANDPRODUCTGROUPCODE,
# MAGIC     DEMANDPRODUCTSUBGROUPTEXT,
# MAGIC     DEMANDPRODUCTSUBGROUPCODE,
# MAGIC     PRODUCTHIERARCHYID,
# MAGIC     PRODUCTTYPETEXT,
# MAGIC     PRODUCTHIERARCHYLEVEL10,
# MAGIC     PRODUCTHIERARCHYLEVEL11,
# MAGIC     PRODUCTHIERARCHYLEVEL12,
# MAGIC     PRODUCTHIERARCHYLEVEL13,
# MAGIC     PRODUCTTYPECODE,
# MAGIC     FRB08TEXT,
# MAGIC     FRB08CODE,
# MAGIC     FRB07CODE,
# MAGIC     PRODUCTHIERARCHYLEVEL6,
# MAGIC     FRB09TEXT,
# MAGIC     FRB09CODE,
# MAGIC     FRB07TEXT,
# MAGIC     PRODUCTGROUP7,
# MAGIC     PRODUCTGROUP8,
# MAGIC     PRODUCTGROUP9,
# MAGIC     FRB05CODE,
# MAGIC     FRB05TEXT,
# MAGIC     FRB06CODE,
# MAGIC     FRB06TEXT,
# MAGIC     PRODUCTHIERARCHYLEVEL14,
# MAGIC     DEMANDPRODUCTGROUP,
# MAGIC     DEMANDPRODUCTSUBGROUP,
# MAGIC     PRODUCTIDDESC,
# MAGIC     _FACTOR


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_GOLD.D_CUSTOMERDETAIL_SOLDTO LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT * FROM LKS_GOLD.D_UNIT LIMIT 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT *
FROM (
    SELECT  PK_PRODUCT_ID,P.PRODUCTID , BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,LOB ,PRODUCTGROUP , PRODUCTCLASSTEXT , PRODUCTCLASSCODE , DEMANDPRODUCTGROUPTEXT , DEMANDPRODUCTGROUPCODE , DEMANDPRODUCTSUBGROUPTEXT , DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID , PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 , PRODUCTTYPECODE , FRB08TEXT , FRB08CODE , FRB07CODE ,PRODUCTHIERARCHYLEVEL6 , FRB09TEXT , FRB09CODE , FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 , DEMANDPRODUCTGROUP , DEMANDPRODUCTSUBGROUP , PRODUCTIDDESC , _FACTOR ,FACTOR,UNITID
    FROM (SELECT PK_PRODUCT_ID,PRODUCTID ,INTUNITID AS BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,BUSINESSSEGMENTID AS LOB ,PRODUCTGROUP ,PRODUCTGROUP1 AS PRODUCTCLASSTEXT ,PRODUCTGROUP2 AS PRODUCTCLASSCODE ,PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT ,PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE ,PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT ,PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID ,PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 ,PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE ,PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL4 AS FRB08CODE ,PRODUCTHIERARCHYLEVEL5 AS FRB07CODE ,PRODUCTHIERARCHYLEVEL6 ,PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT ,PRODUCTHIERARCHYLEVEL8 AS FRB09CODE ,PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 ,CONCAT(P.PRODUCTGROUP3,'/',P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP ,CONCAT(P.PRODUCTGROUP5,'/',P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP ,CONCAT(P.DESCRIPTION,'/',P.PRODUCTID) AS PRODUCTIDDESC ,1 AS _FACTOR FROM LKS_SILVER.PRODUCT P) P 
    JOIN 
    (SELECT 
    CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
    PRODUCTID,
    RV.UNITID,
    FACTOR,
    U.REPORTINGCURRENCYNO,
    CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'KG' THEN 2 WHEN U.UNITID = 'EA' THEN 3 WHEN U.UNITID = 'LT' THEN 4 WHEN U.UNITID = 'GAL' THEN 5
  WHEN U.UNITID = 'SM' THEN 6 WHEN U.UNITID = 'SF' THEN 7 WHEN U.UNITID = 'GA' THEN 8 WHEN U.UNITID = 'KT' THEN 9 WHEN U.UNITID = 'TB' THEN 10 
  WHEN U.UNITID = 'GR' THEN 11 WHEN U.UNITID = 'CR' THEN 12 WHEN U.UNITID = 'CQ' THEN 13 WHEN U.UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO,
    PK_UNIT_ID,
    PK_REPORTPRODUCTUNITCONV_ID
FROM 
    LKS_SILVER.REPORTPRODUCTUNITCONV RV
JOIN LKS_SILVER.UNIT U
ON RV.UNITID = U.UNITID
WHERE 
    RV.ADSTAT = 'A' AND  U.REPORTINGUNITNO > 0
UNION 
SELECT 
    CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
    PRODUCTID,
    RV.UNITID,
    FACTOR,
    U.REPORTINGCURRENCYNO,
    0,
    PK_UNIT_ID,
    PK_REPORTPRODUCTUNITCONV_ID
FROM 
    LKS_SILVER.REPORTPRODUCTUNITCONV RV
JOIN LKS_SILVER.UNIT U
ON RV.UNITID = U.UNITID
 WHERE   RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0)
 
  PU ON P.PRODUCTID = PU.PRODUCTID 

)
PIVOT (
    MAX(FACTOR)
    FOR UNITID IN ('USD', 'PUM','KG','EA','LT','GAL','SM','SF','GA','KT','GR','CQ','BO') -- Add distinct unit IDs here
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC     SELECT  PK_PRODUCT_ID,P.PRODUCTID , BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,LOB ,PRODUCTGROUP , PRODUCTCLASSTEXT , PRODUCTCLASSCODE , DEMANDPRODUCTGROUPTEXT , DEMANDPRODUCTGROUPCODE , DEMANDPRODUCTSUBGROUPTEXT , DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID , PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 , PRODUCTTYPECODE , FRB08TEXT , FRB08CODE , FRB07CODE ,PRODUCTHIERARCHYLEVEL6 , FRB09TEXT , FRB09CODE , FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 , DEMANDPRODUCTGROUP , DEMANDPRODUCTSUBGROUP , PRODUCTIDDESC , _FACTOR ,FACTOR,UNITID
# MAGIC     FROM (SELECT PK_PRODUCT_ID,PRODUCTID ,INTUNITID AS BASEUNITOFMEASURE ,EXTUNITID ,DESCRIPTION ,LABEL ,BUSINESSSEGMENTID AS LOB ,PRODUCTGROUP ,PRODUCTGROUP1 AS PRODUCTCLASSTEXT ,PRODUCTGROUP2 AS PRODUCTCLASSCODE ,PRODUCTGROUP3 AS DEMANDPRODUCTGROUPTEXT ,PRODUCTGROUP4 AS DEMANDPRODUCTGROUPCODE ,PRODUCTGROUP5 AS DEMANDPRODUCTSUBGROUPTEXT ,PRODUCTGROUP6 AS DEMANDPRODUCTSUBGROUPCODE ,PRODUCTHIERARCHYID ,PRODUCTHIERARCHYLEVEL1 AS PRODUCTTYPETEXT ,PRODUCTHIERARCHYLEVEL10 ,PRODUCTHIERARCHYLEVEL11 ,PRODUCTHIERARCHYLEVEL12 ,PRODUCTHIERARCHYLEVEL13 ,PRODUCTHIERARCHYLEVEL2 AS PRODUCTTYPECODE ,PRODUCTHIERARCHYLEVEL3 AS FRB08TEXT ,PRODUCTHIERARCHYLEVEL4 AS FRB08CODE ,PRODUCTHIERARCHYLEVEL5 AS FRB07CODE ,PRODUCTHIERARCHYLEVEL6 ,PRODUCTHIERARCHYLEVEL7 AS FRB09TEXT ,PRODUCTHIERARCHYLEVEL8 AS FRB09CODE ,PRODUCTHIERARCHYLEVEL9 AS FRB07TEXT ,PRODUCTGROUP7 ,PRODUCTGROUP8 ,PRODUCTGROUP9 ,FRB05CODE ,FRB05TEXT ,FRB06CODE ,FRB06TEXT ,PRODUCTHIERARCHYLEVEL14 ,CONCAT(P.PRODUCTGROUP3,'/',P.PRODUCTGROUP4) AS DEMANDPRODUCTGROUP ,CONCAT(P.PRODUCTGROUP5,'/',P.PRODUCTGROUP6) AS DEMANDPRODUCTSUBGROUP ,CONCAT(P.DESCRIPTION,'/',P.PRODUCTID) AS PRODUCTIDDESC ,1 AS _FACTOR FROM LKS_SILVER.PRODUCT P) P 
# MAGIC     JOIN 
# MAGIC     (SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'KG' THEN 2 WHEN U.UNITID = 'EA' THEN 3 WHEN U.UNITID = 'LT' THEN 4 WHEN U.UNITID = 'GAL' THEN 5
# MAGIC   WHEN U.UNITID = 'SM' THEN 6 WHEN U.UNITID = 'SF' THEN 7 WHEN U.UNITID = 'GA' THEN 8 WHEN U.UNITID = 'KT' THEN 9 WHEN U.UNITID = 'TB' THEN 10 
# MAGIC   WHEN U.UNITID = 'GR' THEN 11 WHEN U.UNITID = 'CR' THEN 12 WHEN U.UNITID = 'CQ' THEN 13 WHEN U.UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC WHERE 
# MAGIC     RV.ADSTAT = 'A' AND  U.REPORTINGUNITNO > 0
# MAGIC UNION 
# MAGIC SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     0,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC  WHERE   RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0)
# MAGIC  
# MAGIC   PU ON P.PRODUCTID = PU.PRODUCTID 
# MAGIC 
# MAGIC )
# MAGIC PIVOT (
# MAGIC     MAX(FACTOR)
# MAGIC     FOR UNITID IN ('USD', 'PUM','KG','EA','LT','GAL','SM','GA','SF','KT','GR','CQ','BO') -- Add distinct unit IDs here
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT F.PRODUCTID ,CFL ,SQOR , (CFL - SQOR )AS LAG1 FROM (SELECT PRODUCTID ,SUM(CONSENSUSFINAL_LAG1 * 0.14061351947097722) AS CFL 
    FROM LKS_GOLD.F_FCTFORECASTACCURACY WHERE PRODUCTID = '10009434' AND FROMDUEDATE = '2023-06-01'
  GROUP BY 1 ) F
  JOIN (SELECT PRODUCTID ,SUM(SALESQUANTITY_ORDER_RDD * 0.14061351947097722) AS SQOR 
    FROM LKS_GOLD.F_FCTWATERFALL WHERE PRODUCTID = '10009434' AND FROMDUEDATE = '2023-06-01'
  GROUP BY 1 )M 

  ON F.PRODUCTID = M.PRODUCTID 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT PRODUCTID ,SUM(SALESQUANTITY_ORDER_RDD * 0.14061351947097722) AS SQOR 
    FROM LKS_GOLD.F_FCTWATERFALL WHERE PRODUCTID = '10009434' AND FROMDUEDATE = '2023-05-01'

  GROUP BY 1 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC df = spark.sql("SELECT PRODUCTID ,CONSENSUSFINAL_LAG1 , FROM LKS_GOLD.F_FCTFORECASTACCURACY WHERE PRODUCTID = '10009434'")
# MAGIC display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!

df = spark.sql("SELECT PRODUCTID, UNITID, COUNT(*) FROM LKS_GOLD.D_PRODUCTUNITCONVERSION GROUP BY 1,2 ORDER BY COUNT(*) DESC ")
display(df)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT * FROM LKS_SILVER.REPORTPRODUCTUNITCONV LIMIT 1000

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

-- FCTFORECASTITEMPUBLISH DONE
-- FCTEXTENDEDWATERFALL DONE
-- FCTFORECASTLAG 
-- FCTWATERFALL
-- FORECASTITEM
-- ITEMSEGMENTATION
-- NODESEGMENTATION

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_GOLD.D_BUCKETLIST LIMIT 1000")
display(df)

df = spark.sql("SELECT * FROM LKS_GOLD.D_COUNTRY LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_GOLD.D_BUSINESSSEGMENT LIMIT 1000")
display(df)

df = spark.sql("SELECT * FROM LKS_GOLD.D_CURRENCYCONVERSIONFACTORWATERFALL LIMIT 1000")
display(df)

df = spark.sql("SELECT * FROM LKS_GOLD.D_CUSTOMER LIMIT 1000")
display(df)

df = spark.sql("SELECT * FROM LKS_SILVER.BUSINESSSEGMENT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT DISTINCT ADSTAT FROM LKS_SILVER.BUSINESSSEGMENT

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT DISTINCT ADSTAT FROM LKS_GOLD.D_BUSINESSSEGMENT

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_GOLD.D_PRODUCT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

select *, D.FACTOR AS KG_CONV from LKS_GOLD.D_PRODUCT as P
left join LKS_GOLD.D_PRODUCTUNITCONVERSION as D
on P.PRODUCTID  = D.PRODUCTID
and D.UNITID = "KG"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM LKS_SILVER.UNIT LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     CASE WHEN U.UNITID = 'PUM' THEN 1 WHEN U.UNITID = 'KG' THEN 2 WHEN U.UNITID = 'EA' THEN 3 WHEN U.UNITID = 'LT' THEN 4 WHEN U.UNITID = 'GAL' THEN 5
# MAGIC   WHEN U.UNITID = 'SM' THEN 6 WHEN U.UNITID = 'SF' THEN 7 WHEN U.UNITID = 'GA' THEN 8 WHEN U.UNITID = 'KT' THEN 9 WHEN U.UNITID = 'TB' THEN 10 
# MAGIC   WHEN U.UNITID = 'GR' THEN 11 WHEN U.UNITID = 'CR' THEN 12 WHEN U.UNITID = 'CQ' THEN 13 WHEN U.UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC WHERE 
# MAGIC     RV.ADSTAT = 'A' AND  U.REPORTINGUNITNO > 0
# MAGIC UNION 
# MAGIC SELECT 
# MAGIC     CONCAT(PRODUCTID, '/', RV.UNITID) AS PRODUCTUNITCONVERSIONID,
# MAGIC     PRODUCTID,
# MAGIC     RV.UNITID,
# MAGIC     FACTOR,
# MAGIC     U.REPORTINGCURRENCYNO,
# MAGIC     0,
# MAGIC     PK_UNIT_ID,
# MAGIC     PK_REPORTPRODUCTUNITCONV_ID
# MAGIC FROM 
# MAGIC     LKS_SILVER.REPORTPRODUCTUNITCONV RV
# MAGIC JOIN LKS_SILVER.UNIT U
# MAGIC ON RV.UNITID = U.UNITID
# MAGIC  WHERE   RV.ADSTAT = 'A' AND U.REPORTINGCURRENCYNO > 0


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT PK_UNIT_ID, UNITID, REPORTINGCURRENCYNO,
# MAGIC  CASE WHEN UNITID = 'PUM' THEN 1 WHEN UNITID = 'KG' THEN 2 WHEN UNITID = 'EA' THEN 3 WHEN UNITID = 'LT' THEN 4 WHEN UNITID = 'GAL' THEN 5
# MAGIC   WHEN UNITID = 'SM' THEN 6 WHEN UNITID = 'SF' THEN 7 WHEN UNITID = 'GA' THEN 8 WHEN UNITID = 'KT' THEN 9 WHEN UNITID = 'TB' THEN 10 
# MAGIC   WHEN UNITID = 'GR' THEN 11 WHEN UNITID = 'CR' THEN 12 WHEN UNITID = 'CQ' THEN 13 WHEN UNITID = 'BO' THEN 14 END AS REPORTINGUNITNO
# MAGIC    FROM LKS_SILVER.UNIT 
# MAGIC    WHERE REPORTINGUNITNO > 0 
# MAGIC    UNION SELECT PK_UNIT_ID, UNITID, REPORTINGCURRENCYNO, 0
# MAGIC     FROM LKS_SILVER.UNIT WHERE REPORTINGCURRENCYNO > 0
# MAGIC      ORDER BY REPORTINGUNITNO

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### List Measures

# CELL ********************

# MAGIC %%pyspark
# MAGIC def list_measures(dataset,workspace):
# MAGIC     return fabric.list_measures(workspace= workspace,dataset=dataset)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC import sempy.fabric as fabric
# MAGIC ds = 'FCT - V2 DATASET'
# MAGIC # ds = 'DUPONT_OPR_V4'
# MAGIC ws = 'CUS-DUPONT-DEV'
# MAGIC tab = spark.createDataFrame(list_measures(ds, ws))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC tab.createTempView("TAB")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

select * from TAB 
WHERE `Measure Display Folder` LIKE '%Forecast Value Add%'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC def evaluate_measure(dataset, workspace_name, measure, groupby=None, filters=None):
# MAGIC     
# MAGIC     params = {
# MAGIC         "workspace": workspace_name,
# MAGIC         "dataset": dataset,
# MAGIC         "measure": measure
# MAGIC     }
# MAGIC     
# MAGIC     if groupby:
# MAGIC         params["groupby_columns"] = groupby
# MAGIC     if filters:
# MAGIC         params["filters"] = filters
# MAGIC     print(params)
# MAGIC 
# MAGIC     return fabric.evaluate_measure(**params)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%pyspark
# MAGIC measure = 'Total SALESQUANTITY_ORDER_RDD'
# MAGIC ds = 'FCT - V2 DATASET' # DirectLake Dataset
# MAGIC # ds = 'DUPONT Dataset' # import Dataset
# MAGIC ws = 'CUS-DUPONT-DEV' 
# MAGIC groupby = ['D_DATE[START_OF_MONTH]']
# MAGIC 
# MAGIC # evaluate_measure(dataset = ds,workspace_name= ws,measure = measure)
# MAGIC # evaluate_measure(dataset = ds,workspace_name= ws,measure = measure , groupby=groupby)
# MAGIC 
# MAGIC 
# MAGIC 
# MAGIC # measure = 'LAG3'
# MAGIC # groupby = ['D_DATE[START_OF_MONTH]']
# MAGIC # filters = {"D_UNIT[UNITID]": ["PUM"]}
# MAGIC # evaluate_measure(dataset = ds,workspace_name= ws,measure = measure , groupby=groupby , filters= filters)
# MAGIC 
# MAGIC measure = ['LAG1 ADPP','LAG2 ADPP','LAG3 ADPP','LAG6 ADPP','LAG1 CON FIN','LAG2 CON FIN','LAG3 CON FIN','LAG6 CON FIN','Total SALESQUANTITY_ORDER_RDD']
# MAGIC groupby = ['D_DATE[START_OF_MONTH]']
# MAGIC filters = {"D_UNIT[UNITID]": ["PUM"]}
# MAGIC evaluate_measure(dataset = ds,workspace_name= ws,measure = measure , groupby=groupby , filters= filters)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

SELECT			 [BUSINESSSEGMENTDESC]
          				,[BUSINESSSEGMENTID]
          				,[GROUPLEVEL1]
          				,[GROUPLEVEL2]
          				,[GROUPLEVEL3]
          				,[GROUPLEVEL4]
          				,[GROUPLEVEL5]
            FROM			[BUSINESSSEGMENT]
             WHERE ADSTAT='A'
          
            UNION
            
          SELECT			 ''			[BUSINESSSEGMENTDESC]
          				,'NOMAP'	[BUSINESSSEGMENTID]
          				,'NOMAP'	[GROUPLEVEL1]
          				,'NOMAP'	[GROUPLEVEL2]
          				,'NOMAP'	[GROUPLEVEL3]
          				,'NOMAP'	[GROUPLEVEL4]
          				,'NOMAP'	[GROUPLEVEL5]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT COUNT(*) FROM LKS_GOLD.D_FCT_PRODUCT

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 412c5e26-7402-4e37-b9d7-38f5376efd08
import pandas as pd
from notebookutils import mssparkutils
def get_file_table_list()->pd.DataFrame:

    '''
    Function to get a list of Folders and Tables to the mounted Lakehouse. 

    This function will return a pandas dataframe containing names and abfss   paths of each folder in the Files section
    and the Tables in the managed section of the mounted or the default Lakehouse the notebook is attached to.

    '''

    LH_ID = spark.conf.get("trident.lakehouse.id")
    WS_ID = spark.conf.get("trident.workspace.id")

    base_path = f'abfss://{WS_ID}@onelake.dfs.fabric.microsoft.com/{LH_ID}'
    data_types = ['Files', 'Tables']

    df = pd.concat([
        pd.DataFrame({
            'name': [item.name for item in mssparkutils.fs.ls(f'{base_path}/{data_type}/')],
            'type': data_type[:-1].lower() , 
            'path': [item.path for item in mssparkutils.fs.ls(f'{base_path}/{data_type}/')],

        }) for data_type in data_types], ignore_index=True)

    return df

get_file_table_list()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Get reports by workspace name
from sempy.fabric import list_reports

display(list_reports("CUS-DUPONT-DEV")[['Id','Name']])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

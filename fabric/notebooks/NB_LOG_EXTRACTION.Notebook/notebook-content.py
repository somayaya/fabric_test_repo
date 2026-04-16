# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": ""
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
import csv
import re
 
# Read content from the log file
log_file_path = "./builtin/DUPONT_FCT_FCI_PRD_V2_Insights.log"
with open(log_file_path, "r", encoding="utf-16") as file:
    log_content = file.read()

def extract_table_names(log_content):
    """
    Extracts table names from the log content along with their respective queries.

    Args:
    - log_content (str): The log content containing table names and queries.

    Returns:
    - dict: A dictionary containing table names as keys and tuples of table dependencies and queries as values.
    """
    # Initialize dictionary to store tables and their required tables
    table_dependencies = {}

    # Iterate over matches in the log content
    for matched in re.finditer(r'name\s+:\s+([\w]+)\s+.*?Query\s+:\s+(.*?)(?=name|$)', log_content, re.DOTALL):
        table_name = matched.group(1)
        query = matched.group(2)

        # Remove comments from the query
        query = '\n'.join(line for line in query.split('\n') if not line.strip().startswith('/***') and not line.strip().startswith('--'))

        # Extract table names from FROM clause, ignoring dbo.
        tables_from = list(map(lambda x: re.sub(r'\[|\]|\(|\)', '', x).replace('"', ''), re.findall(r'\bFROM\s+["\[]?(?P<tbl>\S+)', query, re.IGNORECASE)))

        # Extract table names from JOIN clauses
        tables_join = list(map(lambda x: re.sub(r'\[|\]|\(|\)', '', x).replace('"', ''), re.findall(r'\bJOIN\s+["\[]?(?P<tbl>\S+)', query, re.IGNORECASE)))

        # Combine tables from FROM and JOIN clauses
        all_tables = set(tables_from + tables_join)
        
        # Store the required tables for the current table
        table_dependencies[table_name] = (all_tables, query)

    return table_dependencies

# Extract table names and their dependencies
table_dependencies = extract_table_names(log_content)

# Write the extracted data to a CSV file
output_file_path = "builtin/table_dependencies.csv"
with open(output_file_path, "w", newline="", encoding="utf-8") as csvfile:
    csv_writer = csv.writer(csvfile)
    csv_writer.writerow(["Table Name", "Required Tables","Query"])
    for table_name, required_tables in table_dependencies.items():
        csv_writer.writerow([table_name, ", ".join(required_tables[0]), required_tables[1]])

print("CSV file saved successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pandas as pd
# Load data into pandas DataFrame from f"{notebookutils.nbResPath}/builtin/table_dependencies.csv"
df = pd.read_csv(f"{notebookutils.nbResPath}/builtin/table_dependencies.csv")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

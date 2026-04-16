# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

import pprint 
import sempy.fabric as fabric

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

items = fabric.list_items()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_item_ids(items):
    # Initialize dictionary to store item IDs
    item_ids = {}
    # Filter Lakehouses and Notebooks
    lakehouses = items[items["Type"] == "Lakehouse"]
    notebooks = items[items["Type"] == "Notebook"]
    # Map Lakehouse display names to IDs
    lakehouse_names = ["BRONZE_LKS", "SILVER_LKS", "GOLD_LKS"]
    for name in lakehouse_names:
        id_value = lakehouses[lakehouses["Display Name"] == name]["Id"].iloc[0] if not lakehouses[lakehouses["Display Name"] == name].empty else None
        item_ids[name] = id_value
    # Map Notebook display names to IDs
    notebook_names = [
        "NB_CURATE_BRONZE",
        "NB_UPDATE_CONTROL_TABLE",
        "NB_OPTIMIZE_TABLE",
        # "NB_CURATE_SILVER_UPINSRT",
        # "NB_CURATE_SILVER_TRNINSRT",
        # "NB_CURATE_GOLD",
        "NB_CREATE_BRONZE_VIEWS",
        "NB_CREATE_SILVER_VIEWS",
        "NB_ITRC_FOR_CURATE_GOLD",
        "NB_ITRC_FOR_CURATE_SILVER_TRINSRT",
        "NB_ITRC_FOR_CURATE_SILVER_UPINSRT"
    ]
    for name in notebook_names:
        id_value = notebooks[notebooks["Display Name"] == name]["Id"].iloc[0] if not notebooks[notebooks["Display Name"] == name].empty else None
        item_ids[name] = id_value
    return item_ids
 
# Usage
item_ids = get_item_ids(items)
# Optional: Display the dictionary
pprint.pprint(item_ids)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

name = fabric.resolve_workspace_name()
workspace = fabric.get_workspace_id()
_, customer, env = name.split('-')

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_item_ids_formatted(items, customer, env, workspace):
    # Initialize dictionary to store item IDs
    item_ids = { 
        "customer": customer,
        "env": env,
        "workspace": workspace
        }
    
    # Filter Lakehouses and Notebooks
    lakehouses = items[items['Type'] == 'Lakehouse']
    notebooks = items[items['Type'] == 'Notebook']
    # Define mappings for output field names to display names
    mappings = {
        "bronze_lhs": "BRONZE_LKS",
        "silver_lhs": "SILVER_LKS",
        "gold_lhs": "GOLD_LKS",
        "bronze_notebook": "NB_CURATE_BRONZE",
        "update_notebook": "NB_UPDATE_CONTROL_TABLE",
        "optimize_table": "NB_OPTIMIZE_TABLE",
        # "silver_upsert_notebook": "NB_CURATE_SILVER_UPINSRT",
        # "silver_trnsert_notebook": "NB_CURATE_SILVER_TRNINSRT",
        # "gold_notebook": "NB_CURATE_GOLD",
        "bronze_views": "NB_CREATE_BRONZE_VIEWS",
        "silver_views": "NB_CREATE_SILVER_VIEWS",
        "itrc_for_curate_silver_trinsrt":"NB_ITRC_FOR_CURATE_SILVER_TRINSRT",
        "itrc_for_curate_silver_upinsrt":"NB_ITRC_FOR_CURATE_SILVER_UPINSRT",
        "itrc_for_curate_gold":"NB_ITRC_FOR_CURATE_GOLD"

    }
    # Extract IDs for Lakehouses
    for output_key, display_name in mappings.items():
        if display_name in ["BRONZE_LKS", "SILVER_LKS", "GOLD_LKS"]:
            id_value = lakehouses[lakehouses['Display Name'] == display_name]['Id'].iloc[0] if not lakehouses[lakehouses['Display Name'] == display_name].empty else None
        else:
            id_value = notebooks[notebooks['Display Name'] == display_name]['Id'].iloc[0] if not notebooks[notebooks['Display Name'] == display_name].empty else None
        item_ids[output_key] = id_value
    return item_ids
# Usage
item_ids = get_item_ids_formatted(items,customer=customer,env=env,workspace=workspace)
# Optional: Display the dictionary
import json
print(json.dumps(item_ids, indent=4))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.notebook.exit(json.dumps(item_ids))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

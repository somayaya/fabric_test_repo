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

# PARAMETERS CELL ********************

metadata = ""
lakehouse = ""
workspace = ""
destination_lhs = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

mssparkutils.fs.mount(f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}", "/lakehouse/default") #mountPoint such as '/lakehouse/default'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sempy.fabric as fabric
import json

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Define a function to check if the display name ends with any of the suffixes
def ends_with_any_suffix(display_name, suffixes):
    return any(display_name.endswith(suffix) for suffix in suffixes)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

parsed_json = json.loads(metadata)

# # Extract the target_object_name values
suffixes = [item['target_object_name'] for item in parsed_json]
notebooks = fabric.list_items().query("Type == 'Notebook'")

# # Apply the filter to the notebooks dataframe

# notebooks = notebooks[notebooks['Display Name'].str.startswith('NB_CURATE_GOLD')]
# filtered_df =  notebooks[notebooks['Display Name'].apply(ends_with_any_suffix, suffixes=suffixes)].reset_index()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## list all the target object names from from metadata
## get the workspace id and the target lakehouse from metadata 
## mounted lakehouse is different than the traget lakehouse
## create the dag to look like this 
# DAG = { 
# "activities": [
#         { 
#             "name": "NotebookSample", # activity name, must be unique 
#             "path": "NB_CURATE_GOLD", # notebook path 
#             "timeoutPerCellInSeconds": 90, # max timeout for each cell, default to 90 seconds 
#             "args": {"p1": "changed value", "p2": 666}, # notebook parameters 
#         }, 
#         { 
#             "name": "NotebookSimple2", 
#             "path": "NB_CURATE_GOLD", 
#             "timeoutPerCellInSeconds": 120, 
#             "args": {"p1": "changed value 2", "p2": 777} 
#         }, 
#         { 
#             "name": "NotebookSample2.2", 
#             "path": "NB_CURATE_GOLD", 
#             "timeoutPerCellInSeconds": 120, 
#             "args": {"p1": "changed value 3", "p2": 888}, 
#             "retry": 1, 
#             "retryIntervalInSeconds": 10, 
#             "dependencies": ["NotebookSample"] # list of activity names that this activity depends on 
#         } 
#     ] 
# } 

# notebookutils.notebook.runMultiple(DAG)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************


# CELL ********************


# Construct the dictionary
DAG = {
    "activities": [
        {
            "name": row,
            "path": "NB_CURATE_GOLD",
            "timeoutPerCellInSeconds": 300,
            "retry": 1,
            "retryIntervalInSeconds": 0,
            "args": {
                "useRootDefaultLakehouse": True,
                "target_object_name":row,
                "workspace": workspace,
                "destination_lhs":destination_lhs,
                "source_lhs": lakehouse
            },
            "dependencies": []
        }
        for row in suffixes
    ]
    ,
    "timeoutInSeconds": 43200, # max timeout for the entire pipeline, default to 12 hours
    "concurrency": 5 # max number of notebooks to run concurrently, default to 50, 0 means unlimited
}

mssparkutils.notebook.runMultiple(DAG,{"displayDAGViaGraphviz":True, "DAGLayout":"spectral", "DAGSize":12})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# DAG = {
#     "activities": [
#         {
#             "name": "NB_CREATE_SILVER_VIEW_D_CUSTOMER", # activity name, must be unique
#             "path": "NB_CREATE_SILVER_VIEW_D_CUSTOMER", # notebook path
#             "timeoutPerCellInSeconds": 300, # max timeout for each cell, default to 90 seconds
#             "retry": 0, # max retry times, default to 0
#             "retryIntervalInSeconds": 0, # retry interval, default to 0 seconds
#             'useRootDefaultLakehouse': True,
#             "dependencies": [] # list of activity names that this activity depends on
#         },
#         {
#             "name": "NB_CREATE_SILVER_VIEW_F_FCTWATERFALL", # activity name, must be unique
#             "path": "NB_CREATE_SILVER_VIEW_F_FCTWATERFALL", # notebook path
#             "timeoutPerCellInSeconds": 300, # max timeout for each cell, default to 90 seconds
#             "retry": 0, # max retry times, default to 0
#             "retryIntervalInSeconds": 0, # retry interval, default to 0 seconds
#             'useRootDefaultLakehouse': True,
#             "dependencies": [] # list of activity names that this activity depends on
#         },
#         {
#             "name": "NB_CREATE_SILVER_VIEW_F_FCTFORECASTACCURACY", # activity name, must be unique
#             "path": "NB_CREATE_SILVER_VIEW_F_FCTFORECASTACCURACY", # notebook path
#             "timeoutPerCellInSeconds": 300, # max timeout for each cell, default to 90 seconds
#             "retry": 0, # max retry times, default to 0
#             "retryIntervalInSeconds": 0, # retry interval, default to 0 seconds
#             'useRootDefaultLakehouse': True,
#             "dependencies": [] # list of activity names that this activity depends on
#         },
#         {
#             "name": "NB_CREATE_SILVER_VIEW_F_FORECASTITEM_DATE", # activity name, must be unique
#             "path": "NB_CREATE_SILVER_VIEW_F_FORECASTITEM_DATE", # notebook path
#             "timeoutPerCellInSeconds": 300, # max timeout for each cell, default to 90 seconds
#             "retry": 0, # max retry times, default to 0
#             "retryIntervalInSeconds": 0, # retry interval, default to 0 seconds
#             'useRootDefaultLakehouse': True,
#             "dependencies": ["NB_CREATE_SILVER_VIEW_F_FCTFORECASTACCURACY","NB_CREATE_SILVER_VIEW_F_FCTWATERFALL"] # list of activity names that this activity depends on
#         }
#     ],
#     "timeoutInSeconds": 43200, # max timeout for the entire pipeline, default to 12 hours
#     "concurrency": 5 # max number of notebooks to run concurrently, default to 50, 0 means unlimited
# }
# mssparkutils.notebook.runMultiple(DAG,{"displayDAGViaGraphviz":True, "DAGLayout":"spectral", "DAGSize":8})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from graphviz import Digraph

def generate_notebook_dependency_graph(json_data, show_legend=False, apply_color=False):
    dot = Digraph(comment='Notebook Dependency Graph')
    dot.attr(rankdir='TB', size='10,10')
    dot.attr('node', shape='box', style='rounded', fontsize='12')

    if show_legend:
        with dot.subgraph(name='cluster_legend') as legend:
            legend.attr(label='Legend', fontsize='12', fontcolor='black', style='dashed')
            legend.node('L1', 'No Dependencies', style='filled', fillcolor='lightgreen', rank='max')
            legend.node('L2', 'One Dependency', style='filled', fillcolor='lightblue', rank='max')
            legend.node('L3', 'Multiple Dependencies', style='filled', fillcolor='lightyellow', rank='max')
            legend.node('L4', 'Args Present (in label)', rank='max')



    dot.attr('node', rank='', color='black')
    for notebook in json_data["activities"]:
        notebook_name = notebook['name']
        args = notebook.get('args', {})
        label = f"{notebook_name}"
        if args:
            label += f"\nArgs: {', '.join([f'{k}={v}' for k, v in args.items()])}"

        if apply_color:
            num_dependencies = len(notebook.get('dependencies', []))
            color = 'lightgreen' if num_dependencies == 0 else 'lightblue' if num_dependencies == 1 else 'lightyellow'
        else:
            color = 'white'

        dot.node(notebook_name, label, style='filled', fillcolor=color)

        for dependency in notebook.get('dependencies', []):
            dot.edge(dependency, notebook_name)


    display(dot)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

generate_notebook_dependency_graph(DAG, show_legend=True, apply_color=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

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
# META           "id": "96cfe9ba-c876-448f-9727-0733a6cafe49"
# META         },
# META         {
# META           "id": "c736dbd2-eb9c-402c-a5e5-cd0552c1e662"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

metadata = ""
workspace = ""
bronze_lhs = ""
year = ""
month =""
day = ""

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

mssparkutils.fs.mount(f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{bronze_lhs}", "/lakehouse/default") #mountPoint such as '/lakehouse/default'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

parsed_json = json.loads(metadata)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

x=""
# Construct the dictionary
DAG = {
    "activities": 
    [
        {
            "name": item['target_object_name'],
            "path": f"NB_CREATE_BRONZE_VIEW_{item['target_object_name']}",
            "timeoutPerCellInSeconds": 300,
            "retry": 1,
            "retryIntervalInSeconds": 0,
            "args": {
                "useRootDefaultLakehouse": True,
                "workspace" :workspace,
                "bronze_lhs":bronze_lhs,
                "year":year,
                "month":month,
                "day":day,
                "target_folder":item['target_folder'],
                "folder_name": item['target_object_name'].lower()
            },
            "dependencies": []
        }
        for item in parsed_json
    ]
    ,
    "timeoutInSeconds": 43200, # max timeout for the entire pipeline, default to 12 hours
    "concurrency": 5 # max number of notebooks to run concurrently, default to 50, 0 means unlimited
}

try:
    mssparkutils.notebook.runMultiple(DAG,{"displayDAGViaGraphviz":True, "DAGLayout":"spectral", "DAGSize":12})
except Exception as e:
    print(e.result)
    x=e.result  # This will give you details about the failed notebooks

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

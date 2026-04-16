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
bronze_lhs = ""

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

parsed_json = json.loads(metadata)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# Construct the dictionary
DAG = {
    "activities": 
    [
        {   # Run the RLS Views
            "name": item['target_object_name'],
            "path": f"NB_CREATE_SILVER_VIEW_D_RLS",
            "timeoutPerCellInSeconds": 300,
            "retry": 1,
            "retryIntervalInSeconds": 0,
            "args": {
                "useRootDefaultLakehouse": True,
                "workspace": workspace,
                "bronze_lhs": bronze_lhs,
                "table_name": item['target_object_name']
            },
            "dependencies": []
        } if item['target_object_name'].endswith('RLS') else 
        {
            "name": item['target_object_name'],
            "path": f"NB_CREATE_SILVER_VIEW_{item['target_object_name']}",
            "timeoutPerCellInSeconds": 300,
            "retry": 1,
            "retryIntervalInSeconds": 0,
            "args": {
                "useRootDefaultLakehouse": True
            },
            "dependencies": []
        }
        for item in parsed_json
    ],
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

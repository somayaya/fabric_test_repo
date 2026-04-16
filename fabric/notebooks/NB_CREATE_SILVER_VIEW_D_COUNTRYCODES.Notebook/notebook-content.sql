-- Fabric notebook source

-- METADATA ********************

-- META {
-- META   "kernel_info": {
-- META     "name": "synapse_pyspark"
-- META   },
-- META   "dependencies": {
-- META     "lakehouse": {
-- META       "default_lakehouse": "ac3eef0b-018d-453f-aec2-26e61bc5e19a",
-- META       "default_lakehouse_name": "SILVER_LKS",
-- META       "default_lakehouse_workspace_id": "412c5e26-7402-4e37-b9d7-38f5376efd08",
-- META       "known_lakehouses": [
-- META         {
-- META           "id": "ac3eef0b-018d-453f-aec2-26e61bc5e19a"
-- META         }
-- META       ]
-- META     }
-- META   }
-- META }

-- CELL ********************

CREATE OR REPLACE VIEW SILVER_LKS.VW_D_COUNTRYCODES AS
SELECT * FROM SILVER_LKS.COUNTRYCODES

-- METADATA ********************

-- META {
-- META   "language": "sparksql",
-- META   "language_group": "synapse_pyspark"
-- META }

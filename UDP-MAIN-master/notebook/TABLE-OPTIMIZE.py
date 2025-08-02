# Databricks notebook source
# DBTITLE 1,Import Required Libraries

from delta.tables import *
from pyspark.sql.functions import *

# COMMAND ----------

# DBTITLE 1,CREATE WIDGETS
dbutils.widgets.removeAll()
dbutils.widgets.text("db_name","")
dbutils.widgets.text("table_names","")

# COMMAND ----------

# DBTITLE 1,GET DYNAMIC PARAMETER
db_name = dbutils.widgets.get("db_name")
table_names = dbutils.widgets.get("table_names")

print(db_name)
print(table_names)

if table_names.upper() == "ALL":
    print("ALL tables")
    table_name_list = spark.sql(f"SHOW TABLES in {db_name}").select(collect_list("tableName")).head()[0]
else:
    table_name_list = table_names.split(",")

print(table_name_list)

# COMMAND ----------

# DBTITLE 1,OPTIMIZE AND VACUUM
for tbl_nm in table_name_list:
    print(db_name+"."+tbl_nm)
    deltaTableOptimize = DeltaTable.forName(sparkSession=spark, tableOrViewName=db_name+"."+tbl_nm)
    deltaTableOptimize.optimize().executeCompaction()
    print("OPTIMIZE COMPLETED FOR :"+tbl_nm)

# Databricks notebook source
# DBTITLE 1,Import Required Libraries
import json
import time
from datetime import datetime
from udp.base.logger import LogTransformer

# COMMAND ----------

# DBTITLE 1,Initialize Input Parameters
dbutils.widgets.removeAll()
dbutils.widgets.text("mode","")
dbutils.widgets.text("app_name","")
dbutils.widgets.text("root_path","")

#Job Parameters
dbutils.widgets.text("job_id","")
dbutils.widgets.text("job_runid","")
dbutils.widgets.text("task_runid","")
dbutils.widgets.text("trigger_type","")
dbutils.widgets.text("trigger_time","")
dbutils.widgets.text("is_weekday","")

mode = dbutils.widgets.get("mode")
app_name = dbutils.widgets.get("app_name")
root_path = dbutils.widgets.get("root_path")
is_weekday = dbutils.widgets.get("is_weekday")

# COMMAND ----------

# DBTITLE 1,Get Job Properties

job_props = {
    "jobId": dbutils.widgets.get("job_id"),
    "jobRunId": dbutils.widgets.get("job_runid"),
    "taskRunId": dbutils.widgets.get("task_runid"),
    "jobTriggerType": dbutils.widgets.get("trigger_type"),
    "jobTriggerTime": dbutils.widgets.get("trigger_time")
}

# COMMAND ----------

run_flag = (True if is_weekday == "true" else False)

# COMMAND ----------

# DBTITLE 1,Execute Single Task
# Object Initialization
if run_flag:
    refresher = LogTransformer(
        mode=mode,
        app_name=app_name,
        root_path=root_path,
        job_id=job_props["jobId"],
        job_run_id=job_props["jobRunId"],
        run_date=datetime.now().date()
    )

    # Task Runner
    refresher.refresh_etl_log_table(log_table_name="etl_log")

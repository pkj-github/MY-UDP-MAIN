# Databricks notebook source
# DBTITLE 1,Import Required Libraries
import json
import time
from udp.engine.transformer import TaskTransformer
from pyt.client_transformer import *

# COMMAND ----------

# DBTITLE 1,Initialize Input Parameters
dbutils.widgets.text("mode", "")
dbutils.widgets.text("app_name", "")
dbutils.widgets.text("root_path", "")
dbutils.widgets.text("job_name", "")
dbutils.widgets.text("task_group", "")
dbutils.widgets.text("task_name", "")
dbutils.widgets.text("custom_props", "")

# Job Parameters
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("job_runid", "")
dbutils.widgets.text("task_runid", "")
dbutils.widgets.text("trigger_type", "")
dbutils.widgets.text("trigger_time", "")
dbutils.widgets.text("is_weekday", "")

mode = dbutils.widgets.get("mode")
app_name = dbutils.widgets.get("app_name")
root_path = dbutils.widgets.get("root_path")
job_name = dbutils.widgets.get("job_name")
task_group = dbutils.widgets.get("task_group")
task_name = dbutils.widgets.get("task_name")
is_weekday = dbutils.widgets.get("is_weekday")
custom_props = dbutils.widgets.get("custom_props")

# COMMAND ----------

# DBTITLE 1,Get Job Properties
job_props = {
    "jobId": dbutils.widgets.get("job_id"),
    "jobName": dbutils.widgets.get("job_name"),
    "jobRunId": dbutils.widgets.get("job_runid"),
    "taskRunId": dbutils.widgets.get("task_runid"),
    "jobTriggerType": dbutils.widgets.get("trigger_type"),
    "jobTriggerTime": dbutils.widgets.get("trigger_time")
}

# COMMAND ----------

# DBTITLE 1,GET TRANSFORMER
__TRANSFORMER__ = {
    "D-SURVEY": d_survey_transformer
}

# COMMAND ----------

# DBTITLE 1,Execute Single Task
# Object Initialization

# CHECKS IF THE CURRENT DAY IS WEEKDAY OR WEEKEND
run_flag = (True if is_weekday == "true" else False)

# FLAG TO RUN SCRIPTS ONLY ON WEEKDAYS # CUSTOMIZABLE BY INDIVIDUAL TEAM
if run_flag:
    transformer = TaskTransformer(
        mode=mode,
        app_name=app_name,
        root_path=root_path,
        job_name=job_name,
        task_group=task_group,
        task_name=task_name,
        job_props=job_props,
        custom_props=custom_props
    )

    if transformer.job_status:
        parameters = transformer.run_validation_task()

        if parameters["validation_status"] and parameters["api"] == 'PYTHON':
            udp_update = __TRANSFORMER__[task_name](parameters=parameters, transformer=transformer)
            transformer.run_python_tasks(udp_update=udp_update)


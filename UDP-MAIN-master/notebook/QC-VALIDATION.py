# Databricks notebook source
from datetime import datetime
from udp.engine.validation import QCValidation
# COMMAND ----------

dbutils.widgets.text("mode","")
dbutils.widgets.text("app_name","")
dbutils.widgets.text("root_path","")
dbutils.widgets.text("job_name","")
dbutils.widgets.text("task_group","")


#Job Parameters
dbutils.widgets.text("job_id","")
dbutils.widgets.text("job_runid","")
dbutils.widgets.text("is_weekday","")

mode = dbutils.widgets.get("mode")
app_name = dbutils.widgets.get("app_name")
root_path = dbutils.widgets.get("root_path")
job_name = dbutils.widgets.get("job_name")
task_group = dbutils.widgets.get("task_group")
is_weekday = dbutils.widgets.get("is_weekday")

# DBTITLE 1,Get Job Properties
job_props = {
    "jobId": dbutils.widgets.get("job_id"),
    "jobName": dbutils.widgets.get("job_name"),
    "jobRunId": dbutils.widgets.get("job_runid"),
    "validationType": dbutils.widgets.get("validation_type")
}

# COMMAND ----------

run_flag = (True if is_weekday == "true" else False)

# COMMAND ----------

if run_flag:
    validation = QCValidation(
        mode=mode,
        app_name=app_name,
        root_path=root_path,
        job_name=job_name,
        task_group=task_group,
        job_props=job_props
    )

    if validation.obj_init:
        validation.run_qc_checks()

    if job_props["validationType"] == "pre_validation":
        validation.pre_validation_email_trigger()

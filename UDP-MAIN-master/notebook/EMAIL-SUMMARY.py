# Databricks notebook source
from datetime import datetime
from udp.base.logger import LogTransformer

# COMMAND ----------

dbutils.widgets.text("mode","")
dbutils.widgets.text("app_name","")
dbutils.widgets.text("root_path","")
dbutils.widgets.text("job_name","")


#Job Parameters
dbutils.widgets.text("job_id","")
dbutils.widgets.text("job_runid","")
dbutils.widgets.text("is_weekday","")

mode = dbutils.widgets.get("mode")
app_name = dbutils.widgets.get("app_name")
root_path = dbutils.widgets.get("root_path")
job_name = dbutils.widgets.get("job_name")
job_id = dbutils.widgets.get("job_id")
job_runid = dbutils.widgets.get("job_runid")
is_weekday = dbutils.widgets.get("is_weekday")


# COMMAND ----------

run_flag = (True if is_weekday == "true" else False)

# COMMAND ----------

if run_flag:
    trigger = LogTransformer(
        mode=mode,
        app_name=app_name,
        root_path=root_path,
        job_id=job_id,
        job_run_id=job_runid,
        run_date=datetime.now().date()
    )
    trigger.trigger_summary_email(log_table_name="etl_log", job_name=job_name)


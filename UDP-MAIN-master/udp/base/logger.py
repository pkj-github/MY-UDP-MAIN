from uuid import uuid4
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import col, to_date, to_timestamp, current_date, floor, round, concat, \
    lit, max, count, collect_list, when, collect_set, row_number
from udp.support.utils import prepare_dataframe, custom_logging_exception
from udp.base.manager import SparkSessionManager
from udp.base.api import JobsAPI
from udp.support.constants import *
from sys import exc_info

import copy
import datetime
import json
import requests
import os
import traceback


class LogTransformer(SparkSessionManager):

    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool = True,
                 job_id: str = None, job_run_id: str = None, run_date: str = None):
        SparkSessionManager.__init__(self,
                                     app_name=app_name,
                                     root_path=root_path,
                                     mode=mode,
                                     db_workspace=db_workspace)
        self.job_id = job_id
        self.job_run_id = job_run_id
        self.run_date = datetime.datetime.now().date()
        self.console_logger(mode="INFO")(f"JOB_ID: {self.job_id}\t"
                                         f"JOB_RUN_ID: {self.job_run_id}\t"
                                         f"RUN_DATE: {self.run_date}")

    def clean_tmp_table(self, log_table_name: str):
        try:
            self.console_logger(mode="INFO")(f"CLEANING LOG TABLE STARTED")
            app_name = self.app_name.replace("-", "_").lower()
            table_name = log_table_name

            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{self.database_sys_name}.{table_name}"
            ).alias("src")

            # Perform Delete
            (delta_table.delete((col("jobId") == self.job_id) &
                                (col("jobRunId") == self.job_run_id)))

            self.console_logger(mode="INFO")(f"CLEANING LOG TABLE COMPLETED")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="CLEAN TEMP TABLE")
            raise Exception(f"{err}")

    def refresh_etl_log_table(self, log_table_name: str):
        try:
            self.console_logger(mode="INFO")("REFRESHING LOG TABLE ")
            table_name = log_table_name

            # Read Data & Process
            data = self.engine.read.table(f"{self.database_sys_name}.{table_name}_TMP")
            data = data.where((col("jobId") == self.job_id) &
                              (col("jobRunId") == self.job_run_id))
            data = (data
                    .withColumn("runDate", to_date(col("runDate")))
                    .withColumn("taskStartTime", to_timestamp(col("taskStartTime"), "yyyy-MM-dd HH:mm:ss.SSSSSS"))
                    .withColumn("taskEndTime", to_timestamp(col("taskEndTime"), "yyyy-MM-dd HH:mm:ss.SSSSSS"))
                    .withColumn("createdDate", current_date())
                    .withColumn("modifiedDate", current_date())
                    )

            # Refresh ETL Log Table
            self.write_log(app_name=self.app_name, log_table_name=log_table_name, data=data, engine=self.engine)

            # Delete from TMP table
            self.clean_tmp_table(log_table_name=f"{log_table_name}_TMP")

            self.console_logger(mode="INFO")("LOG TABLE REFRESH COMPLETED SUCCESSFULLY")

        except Exception as err_desc:
            exception_info = exc_info()
            traceback_msg = traceback.extract_tb(exception_info[2])
            logging_traceback = str(err_desc.__class__.__name__) + \
                                " : " + str(exception_info[1]) + \
                                ", TRACEBACK : " + str(traceback_msg)

            self.console_logger(mode="ERROR")(f"FAILURE IN refresh_etl_log_table:\n MESSAGE: "
                                              f"{err_desc}, TRACEBACK_MSG: \n{logging_traceback}")
            raise Exception(f"FAILURE IN METHOD : refresh_etl_log_table : {err_desc}")

    def write_tmp_log(self, log_table_name: str, app_name: str, engine: SparkSession, stage: str,
                      task_name: str, task_group: str, run_date: str, task_start_time: str,
                      task_end_time: str, job_props: dict, err_msg: str, trcebck: str,
                      details: str, status: str):
        try:
            self.console_logger(mode="INFO")("WRITE TEMP LOG STARTED")
            table_name = log_table_name
            app_name = app_name.replace("-", "_").lower()

            # TODO: Need to replace this with DELTA MERGE
            query = f"""
            INSERT INTO {self.database_sys_name}.{table_name} 
            SELECT 
                '{job_props['jobId']}' AS jobId,
                '{job_props['jobRunId']}' AS jobRunId,
                '{run_date}' AS runDate,
                '{job_props['jobTriggerType']}' AS jobTriggerType,
                '{job_props['jobTriggerTime']}' AS jobTriggerTime,
                '{job_props['taskRunId']}' AS taskRunId,
                '{task_name}' AS taskName,
                '{task_group}' AS taskGroup,
                '{task_start_time}' AS taskStartTime,
                '{task_end_time}' AS taskEndTime,
                '{stage}' AS stage,
                "{str(err_msg)}" AS failureReason,
                "{trcebck}" AS traceback,
                "{details}" AS details,
                '{status}' AS taskStatus
            """
            # Inserts logs into temp table
            engine.sql(sqlQuery=query)
            self.console_logger(mode="INFO")("WRITE TEMP LOG COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="ETL TMP LOG")
            raise Exception(f"{err}")

    def write_log(self, app_name: str, log_table_name: str, data: DataFrame, engine: SparkSession):
        try:
            self.console_logger(mode="INFO")("LOG TABLE REFRESH STARTED")
            table_name = log_table_name

            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=engine,
                tableOrViewName=f"{self.database_sys_name}.{table_name}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.jobId = tgt.jobId AND src.jobRunId = tgt.jobRunId AND src.runDate = tgt.runDate"

            # Perform Upsert
            (delta_table
             .merge(data.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.jobId": "tgt.jobId",
                "src.jobRunId": "tgt.jobRunId",
                "src.runDate": "tgt.runDate",
                "src.jobTriggerType": "tgt.jobTriggerType",
                "src.jobTriggerTime": "tgt.jobTriggerTime",
                "src.taskRunId": "tgt.taskRunId",
                "src.taskName": "tgt.taskName",
                "src.taskGroup": "tgt.taskGroup",
                "src.taskStartTime": "tgt.taskStartTime",
                "src.taskEndTime": "tgt.taskEndTime",
                "src.stage": "tgt.stage",
                "src.failureReason": "tgt.failureReason",
                "src.traceback": "tgt.traceback",
                "src.details": "tgt.details",
                "src.taskStatus": "tgt.taskStatus",
                "src.createdDate": "tgt.createdDate",
                "src.modifiedDate": "tgt.modifiedDate"
            })
             .whenMatchedUpdate(set={
                "src.jobTriggerType": "tgt.jobTriggerType",
                "src.jobTriggerTime": "tgt.jobTriggerTime",
                "src.taskRunId": "tgt.taskRunId",
                "src.taskName": "tgt.taskName",
                "src.taskGroup": "tgt.taskGroup",
                "src.taskStartTime": "tgt.taskStartTime",
                "src.taskEndTime": "tgt.taskEndTime",
                "src.stage": "tgt.stage",
                "src.failureReason": "tgt.failureReason",
                "src.traceback": "tgt.traceback",
                "src.details": "tgt.details",
                "src.taskStatus": "tgt.taskStatus",
                "src.modifiedDate": "tgt.modifiedDate"
            }).execute()
             )
            self.console_logger(mode="INFO")("LOG TABLE REFRESH COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="ETL LOG")
            raise Exception(f"{err}")

    def validation_email_summary(self, job_name: str, validation_type: str):
        try:
            self.console_logger("INFO")(f"GENERATING {validation_type} EMAIL SUMMARY")
            email_vali_intro = ""
            email_body_med = ""

            qc_log_table_df = self.engine.table(self.database_name + "." + QC_RESULTS) \
                .where("jobId='" + self.job_id + "' and jobRunId = '" + self.job_run_id + "'" +
                       " and validationType ='" + validation_type + "'").select("name", "taskName", "status").distinct()

            failure_valid_df = qc_log_table_df.where("status = 'FAIL'")
            success_valid_df = qc_log_table_df.where("status = 'PASS'")

            failure_df_count = failure_valid_df.count()
            success_df_count = success_valid_df.count()

            validation_prefix = validation_type.upper().replace("_", " ")

            if failure_df_count != 0:
                self.console_logger(mode="INFO")(f"IN VALIDATION EMAIL, FOUND FAILURES!")

                email_vali_intro = "<BR><BR><BR><p><font face='verdana' color='black' size ='2'>" + \
                                   validation_prefix + " for " + job_name + " is completed.<BR> " + \
                                   "<BR> Validation Passed: " + str(success_df_count) + \
                                   "<BR> Validation Failed: " + str(failure_df_count)

                email_body_med = """<BR><BR> Below are the list of failed task validation for your reference: 
                <BR> <table border = 1 bgcolor="#D3D3D3"> <tr> <th> Task Name </th> 
                <th> Validation Name </th> </tr>"""

                for item in failure_valid_df.collect():
                    task_name = item.taskName
                    name = item.name
                    data = '<tr> <td> ' + task_name + ' </td> <td> ' + name + '</td> </tr>'
                    email_body_med = email_body_med + data

            return {"failure_df_count": failure_df_count,
                    "email_form": email_vali_intro + email_body_med + '</table>'}

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def trigger_summary_email(self, log_table_name: str, job_name: str):
        try:
            self.console_logger("INFO")("GENERATING AND TRIGGERING EMAIL NOTIFICATIONS")
            trigger_dependent_job = False
            failure_df_count = 0
            job_config = {}

            log_table_df = self.engine.table(self.database_sys_name + "." + log_table_name) \
                .where("jobId='" + self.job_id + "' and jobRunId = '" + self.job_run_id + "'")

            if not log_table_df.isEmpty():
                filtered_df = log_table_df.withColumn("diff", lit(to_timestamp(col("taskEndTime")).cast("long") -
                                                                  to_timestamp(col("taskStartTime")).cast("long"))) \
                    .select("taskName", "taskStartTime", "taskEndTime", "taskStatus", "diff",
                            "jobTriggerTime", "failureReason")

                max_time_tables = filtered_df.orderBy(col('diff').desc()).limit(3).select('taskName').collect()
                max_time_task_names = [row["taskName"] for row in max_time_tables]

                job_start_time_val = filtered_df.select(collect_set('jobTriggerTime')).head()[0][0]
                job_end_time_val = filtered_df.agg(max(col("taskEndTime").cast("timestamp")).alias("maxTime")).select(
                    to_timestamp("maxTime").cast("long") * 1000).collect()[0][0]

                run_duration_minutes = job_end_time_val - int(job_start_time_val)
                run_duration_minutes = run_duration_minutes // 1000
                minutes_time = run_duration_minutes // 60
                seconds_time = run_duration_minutes % 60
                time_duration = f"{minutes_time} min {seconds_time} sec"

                window_spec = Window.partitionBy("taskName").orderBy(col("taskEndTime").desc())
                recent_df = filtered_df.withColumn("row_num", row_number().over(window_spec)).filter("row_num = 1")

                success_count = recent_df.filter("taskStatus = 'S' ").count()
                skipped_count = recent_df.filter("taskStatus = 'B' ").count()

                failure_df = recent_df.filter("taskStatus = 'F'")
                failure_count = failure_df.count()

                failure_result_df = failure_df.groupBy("failureReason").agg(collect_list("taskName").alias("taskName"))
                failure_reason_dict = {row["failureReason"]: row["taskName"] for row in failure_result_df.collect()}

                email_body_intro = "<p><font face='verdana' color='black' size ='2'>Hi Team,<BR><BR>" + \
                                   job_name + " Job Workflow execution is completed.<BR>" + \
                                   "<BR> Tasks Succeeded: " + str(success_count) + \
                                   "<BR> Tasks Skipped: " + str(skipped_count) + "<BR> Tasks Failed: " \
                                   + str(failure_count) + \
                                   "<BR> Tasks with Maximum Execution time: " + str(max_time_task_names) + \
                                   "<BR> Total Time taken for Execution: " + str(time_duration)
                if failure_count > 0:
                    email_body_intro_fail = "<BR> Failure details: <BR>"
                    email_body_intro = email_body_intro + email_body_intro_fail
                    for reason, tables in failure_reason_dict.items():
                        email_body_intro_fail_desc = "&nbsp;&nbsp;&nbsp;&nbsp;" + str(tables) + ": " + str(
                            reason) + "<BR>"
                        email_body_intro = email_body_intro + email_body_intro_fail_desc

                email_body_signature = "<BR><BR>Thanks, <BR>" + self.app_name.upper() + \
                                       " Support Team <BR><BR><font face= 'verdana' color = 'Red' size = '2' >"

                email_form = email_body_intro + '</table>'

                graceful_job_exit = self.global_config["global.properties"]["graceful_job_exit"]

                if "ADHOC-RUNNER" not in job_name:
                    job_config = [job for job in self.job_config["jobs"]
                                  if job["name"] == self.get_job_name(job_name=job_name)][0]

                    if "graceful_job_exit" in job_config.keys():
                        graceful_job_exit = job_config["graceful_job_exit"]

                if "validation" in job_config.keys() and job_config["validation"]["post_validation"]:
                    valid_dict = self.validation_email_summary(job_name=job_name, validation_type="post_validation")
                    failure_df_count = valid_dict["failure_df_count"]
                    email_form = email_body_intro + '</table>' + valid_dict["email_form"]

                email_final = email_form + email_body_signature

                headers = {
                    "To": self.global_config['email.properties']['to'],
                    "From": self.global_config['email.properties']['from'],
                    "Subject": self.mode + " Job " + self.get_job_name(job_name=job_name) + " Data Load Status Summary",
                    "Content-Type": "application/json"
                }

                body = {
                    "Value": email_final
                }

                webhook_token = self.dbutils.secrets.get(
                    scope=self.global_config["databricks.conf"]["scope"]
                    if "scope" in self.global_config["databricks.conf"].keys()
                    else self.global_config[self.mode]["adb_scope"],
                    key=self.global_config["databricks.conf"]["webhook_tkn_key"])

                webhook_url = self.global_config['email.properties']['webhook_url'] + webhook_token

                ret = requests.post(webhook_url, data=json.dumps(body), headers=headers)

                if ret.status_code not in [202, 200]:
                    raise Exception("ERROR IN DATA SUMMARY BUILD UP")

                self.console_logger("INFO")("SUMMARY EMAIL TRIGGERED SUCCESSFUL")

                if failure_count == 0 and failure_df_count == 0:
                    trigger_dependent_job = True

                self.dbutils.jobs.taskValues.set(key="trigger_dependent_job", value=str(trigger_dependent_job))

                if not graceful_job_exit and (failure_count > 0 or failure_df_count > 0):
                    raise Exception("TASK LEVEL OR VALIDATION FAILURE FOUND: CHECK LOGS FOR FURTHER INFORMATION")

        except Exception as err_desc:
            exception_info = exc_info()
            traceback_msg = traceback.extract_tb(exception_info[2])
            logging_traceback = str(err_desc.__class__.__name__) + \
                                " : " + str(exception_info[1]) + \
                                ", TRACEBACK : " + str(traceback_msg)

            self.console_logger(mode="ERROR")(
                f"FAILURE IN trigger_summary_email:\n MESSAGE: {err_desc}, TRACEBACK_MSG: \n{logging_traceback}")
            raise Exception(f"\n{logging_traceback}")


class LogJobsDeployer(JobsAPI):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str, db_workspace: bool):
        JobsAPI.__init__(self, mode=mode, app_name=app_name, root_path=root_path,
                         db_workspace=db_workspace)

        self.run_id = str(uuid4())
        self.start_date = datetime.datetime.now()
        self.mode = mode
        self.current_user = str(current_user)

    def fetch_additional_json_info(self, deployment_json: str):
        try:
            self.console_logger(mode="INFO")("FETCHING ADDITIONAL JOB INFO")

            job_data = json.loads(deployment_json)

            if "new_settings" in job_data.keys():
                json_prop = job_data["new_settings"]
            else:
                json_prop = job_data

            threshold_time_in_secs = json_prop["health"]["rules"][0]["value"] if "health" in json_prop.keys() else ""

            job_cluster_config = {
                "spark_version": json_prop["job_clusters"][0]["new_cluster"]["spark_version"]
                if "job_clusters" in json_prop.keys() else "",
                "node_type_id": json_prop["job_clusters"][0]["new_cluster"]["node_type_id"]
                if "job_clusters" in json_prop.keys() else "",
                "driver_node_type_id": json_prop["job_clusters"][0]["new_cluster"]["driver_node_type_id"]
                if "job_clusters" in json_prop.keys() else "",
                "autoscale": json_prop["job_clusters"][0]["new_cluster"]["autoscale"]
                if "job_clusters" in json_prop.keys() else ""
            }

            additional_info = {
                "job_cluster_config": job_cluster_config,
                "threshold_time_in_secs": threshold_time_in_secs
            }

            return str(additional_info)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="ADDITIONAL INFO")
            raise Exception(f"{err}")

    def write_log_job_template(self, table_name: str, deployment_json: str,
                               job_id: str, job_name: str, task_group: str, status_message: str):
        try:
            self.console_logger(mode="INFO")("LOGGING FOR JOB TEMPLATE JSON STARTED")

            table_list = self.get_table_list(self.database_sys_name)

            if table_name not in table_list:
                raise Exception(f"{table_name} DOES NOT EXISTS IN DATABASE : {self.database_sys_name}")

            additional_info = self.fetch_additional_json_info(deployment_json=deployment_json)

            log_dict = {
                "appName": self.app_name,
                "mode": self.mode,
                "jobName": job_name,
                "jobId": str(job_id),
                "taskGroup": task_group,
                "statusMessage": status_message,
                "deploymentJson": str(deployment_json),
                "additionalInfo": str(additional_info),
                "activeFlag": 'NA',
                "dateVal": datetime.datetime.now(),
                "createdBy": self.current_user,
                "runDate": datetime.date.today()
            }

            data_n_flag = list()
            data_y_flag = list()
            data_copy = copy.deepcopy([log_dict])

            for record, record_copy in zip([log_dict], data_copy):
                record['activeFlag'] = 'N'
                data_n_flag.append(record)
                record_copy['activeFlag'] = 'Y'
                data_y_flag.append(record_copy)

            template_df_n = prepare_dataframe(data_n_flag, self.engine)
            template_df_y = prepare_dataframe(data_y_flag, self.engine)

            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{self.database_sys_name}.{table_name}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.appName = tgt.appName AND src.jobName = tgt.jobName AND src.jobId = tgt.jobId " \
                        "AND src.taskGroup = tgt.taskGroup AND src.activeFlag = 'Y'"

            # Perform Upsert
            (delta_table
             .merge(template_df_n.alias("tgt"), condition=condition)
             .whenMatchedUpdate(set={
                "src.activeFlag": "tgt.activeFlag",
                "src.modifiedDate": "tgt.dateVal"
            })
             .execute())

            condition = "src.appName = tgt.appName AND src.jobName = tgt.jobName AND src.jobId = tgt.jobId " \
                        " AND src.taskGroup = tgt.taskGroup AND src.activeFlag = tgt.activeFlag"

            # Perform Upsert
            (delta_table
             .merge(template_df_y.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.appName": "tgt.appName",
                "src.mode": "tgt.mode",
                "src.jobName": "tgt.jobName",
                "src.jobId": "tgt.jobId",
                "src.taskGroup": "tgt.taskGroup",
                "src.statusMessage": "tgt.statusMessage",
                "src.deploymentJson": "tgt.deploymentJson",
                "src.additionalInfo": "tgt.additionalInfo",
                "src.activeFlag": "tgt.activeFlag",
                "src.createdBy": "tgt.createdBy",
                "src.createdDate": "tgt.dateVal",
                "src.runDate": "tgt.runDate"
            })
             .execute())
            self.console_logger(mode="INFO")("LOGGING FOR JOB TEMPLATE JSON COMPLETED")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def reset_metadata_for_job(self, job_name: str, job_id: str, task_group: str):
        try:
            self.console_logger(mode="INFO")("LOGGING FOR RESET METADATA JOB STARTED")
            table_name = DEPLOYMENT_JSON_TABLE

            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{self.database_sys_name}.{table_name}"
            )

            delta_table.update(
                condition=f"jobName = '{job_name}' and activeFlag = 'Y' ",
                set={"activeFlag": "'N'"}
            )
            self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status="S",
                                          job_id=job_id, message="RESETTING ACTIVE FLAG TO N",
                                          job_name=job_name, task_group=task_group)

            self.console_logger(mode="INFO")("LOGGING FOR RESET METADATA JOB COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def metadata_update_for_delete_job(self, job_name: str, job_id: str, task_group: str):
        try:
            self.console_logger(mode="INFO")("LOGGING FOR METADATA JOB DELETE STARTED")
            table_name = DEPLOYMENT_JSON_TABLE

            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{self.database_sys_name}.{table_name}"
            )
            modified_date = datetime.datetime.now()
            delta_table.update(
                condition=f"jobName = '{job_name}' and activeFlag = 'Y' ",
                set={"activeFlag": "'D'", "modifiedDate": f"'{modified_date}'"}
            )

            self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status="D",
                                          job_id=job_id, message="JOB DELETED SUCCESSFULLY",
                                          job_name=job_name, task_group=task_group)

            self.console_logger(mode="INFO")("LOGGING FOR METADATA JOB DELETE COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def write_log_job_deployment(self, table_name: str, status: str, job_id: str,
                                 message: str, job_name: str, task_group: str):
        try:
            self.console_logger(mode="INFO")("LOGGING FOR JOB DEPLOYMENT STARTED")
            table_list = self.get_table_list(self.database_sys_name)

            if table_name not in table_list:
                raise Exception(f"{table_name} DOES NOT EXISTS IN DATABASE : {self.database_sys_name}")

            log_dict = {
                "appName": self.app_name,
                "mode": self.mode,
                "jobName": job_name,
                "jobId": str(job_id),
                "taskGroup": task_group,
                "runTime": str((datetime.datetime.now()) - self.start_date),
                "status": status,
                "statusMessage": message,
                "createdBy": 'NA',
                "createdDate": datetime.datetime.now(),
                "runDate": datetime.date.today()
            }
            insert_record_df = prepare_dataframe([log_dict], self.engine).withColumn("createdBy",
                                                                                     lit(str(self.current_user)))
            insert_record_df.write.format("delta").mode("append").saveAsTable(f"{self.database_sys_name}.{table_name}")

            self.console_logger(mode="INFO")("LOGGING FOR JOB DEPLOYMENT COMPLETED")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")


class LogAppDeployer(SparkSessionManager):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str,
                 db_workspace: bool, run_date: str):
        SparkSessionManager.__init__(self,
                                     app_name=app_name,
                                     root_path=root_path,
                                     mode=mode,
                                     db_workspace=db_workspace)
        self.run_id = str(uuid4())
        self.run_date = run_date
        self.current_user = current_user

    def write_log_summary(self, database: str, table_name: str, data: DataFrame):
        try:
            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{database}.{table_name}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.runId = tgt.runId AND src.runDate = tgt.runDate"
            data = data.withColumn('createdBy', lit(f"{self.current_user}"))
            data = data.withColumn('appName', lit(f"{os.environ['APP_SHORT_NAME']}"))

            # Perform Inserts
            (delta_table
             .merge(data.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.runId": "tgt.runId",
                "src.runDate": "tgt.runDate",
                "src.deployDescription": "tgt.deployDescription",
                "src.appTableDeployed": "tgt.appTableDeployed",
                "src.sysTableDeployed": "tgt.sysTableDeployed",
                "src.numberOfAffectedTables": "tgt.numberOfAffectedTables",
                "src.startTime": "tgt.startTime",
                "src.endTime": "tgt.endTime",
                "src.status": "tgt.status",
                "src.errorMsg": "tgt.errorMsg",
                "src.createdBy": "tgt.createdBy",
                "src.createdDate": "tgt.createdDate",
                "src.appName": "tgt.appName"
            }).execute())
            self.console_logger(mode="INFO")("LOG SUMMARY TABLE REFRESH COMPLETED")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="APP LOG SUMMARY")
            raise Exception(f"{err}")

    def write_log_detail(self, table_name: str, database: str, data: DataFrame):
        try:
            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{database}.{table_name}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.tableName = tgt.tableName AND src.tableType = tgt.tableType"
            data = data.withColumn('createdBy', lit(f"{self.current_user}")).withColumn('modifiedBy',
                                                                                        lit(f"{self.current_user}"))

            # Perform Upserts
            (delta_table
             .merge(data.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.runId": "tgt.runId",
                "src.runDate": "tgt.runDate",
                "src.version": "tgt.version",
                "src.tableName": "tgt.tableName",
                "src.tableType": "tgt.tableType",
                "src.tableStatus": "tgt.tableStatus",
                "src.numberOfAffectedColumns": "tgt.numberOfAffectedColumns",
                "src.startTime": "tgt.startTime",
                "src.endTime": "tgt.endTime",
                "src.status": "tgt.status",
                "src.errorMsg": "tgt.errorMsg",
                "src.createdBy": "tgt.createdBy",
                "src.createdDate": "tgt.createdDate",
                "src.primaryKey": "tgt.primaryKey",
                "src.partitionBy": "tgt.partitionBy",
                "src.tblProperties": "tgt.tblProperties",
                "src.targetCatalog": "tgt.targetCatalog",
                "src.targetSchema": "tgt.targetSchema",
                "src.attributeKey": "tgt.attributeKey"
            })
             .whenMatchedUpdate(set={
                "src.runId": "tgt.runId",
                "src.runDate": "tgt.runDate",
                "src.version": "tgt.version",
                "src.tableStatus": "tgt.tableStatus",
                "src.numberOfAffectedColumns": "tgt.numberOfAffectedColumns",
                "src.startTime": "tgt.startTime",
                "src.endTime": "tgt.endTime",
                "src.status": "tgt.status",
                "src.errorMsg": "tgt.errorMsg",
                "src.modifiedBy": "tgt.modifiedBy",
                "src.modifiedDate": "tgt.modifiedDate",
                "src.primaryKey": "tgt.primaryKey",
                "src.partitionBy": "tgt.partitionBy",
                "src.tblProperties": "tgt.tblProperties",
                "src.targetCatalog": "tgt.targetCatalog",
                "src.targetSchema": "tgt.targetSchema",
                "src.attributeKey": "tgt.attributeKey"
            })
             .execute())
            self.console_logger(mode="INFO")("LOG REFRESH DETAIL TABLE COMPLETED ")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="LOG DETAIL TABLE")
            raise Exception(f"{err}")

    def write_log_source_table(self, table_name: str, database: str, data: DataFrame):
        try:
            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{database}.{table_name}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.target = tgt.target AND src.source = tgt.source"

            # Perform Upserts
            (delta_table
             .merge(data.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.target": "tgt.target",
                "src.source": "tgt.source",
                "src.sourceTimestamp": "tgt.sourceTimestamp"
            })
             .whenMatchedUpdate(set={
                "src.sourceTimestamp": "tgt.sourceTimestamp"
            })
             .execute())
            self.console_logger(mode="INFO")("LOG DETAIL SOURCE TABLE REFRESH COMPLETED ")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="SOURCE TABLE")
            raise Exception(f"{err}")

    def write_log_column(self, table_name: str, database: str, data: DataFrame):
        try:
            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{database}.{table_name}"
            ).alias("src")
            data = data.withColumn('createdBy', lit(f"{self.current_user}")).withColumn('modifiedBy',
                                                                                        lit(f"{self.current_user}"))

            # Prepare Join conditions
            condition = "src.columnName = tgt.originalName AND src.tableName = tgt.tableName"

            # Perform Upserts
            (delta_table
             .merge(data.alias("tgt"), condition=condition)
             .whenNotMatchedInsert(values={
                "src.runId": "tgt.runId",
                "src.runDate": "tgt.runDate",
                "src.columnName": "tgt.columnName",
                "src.tableName": "tgt.tableName",
                "src.columnOrder": "tgt.columnOrder",
                "src.columnType": "tgt.columnType",
                "src.columnStatus": "tgt.columnStatus",
                "src.createdBy": "tgt.createdBy",
                "src.createdDate": "tgt.createdDate",
                "src.columnDescription": "tgt.columnDescription"
            })
             .whenMatchedUpdate(set={
                "src.runId": "tgt.runId",
                "src.runDate": "tgt.runDate",
                "src.columnName": "tgt.columnName",
                "src.columnOrder": "tgt.columnOrder",
                "src.columnType": "tgt.columnType",
                "src.columnStatus": "tgt.columnStatus",
                "src.modifiedBy": "tgt.modifiedBy",
                "src.modifiedDate": "tgt.modifiedDate",
                "src.columnDescription": "tgt.columnDescription"
            })
             .execute())
            self.console_logger(mode="INFO")("LOG COLUMN TABLE REFRESH COMPLETED")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="LOG COLUMN")
            raise Exception(f"{err}")


class LogJobsRunner(JobsAPI):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str, db_workspace: bool):
        JobsAPI.__init__(self, mode=mode, app_name=app_name, root_path=root_path,
                         db_workspace=db_workspace)

        self.start_date = datetime.datetime.now()
        self.current_user = current_user

    def write_log_job_runner(self, job_name: str, run_id: str, job_id: str, status: str, message: str):
        try:
            self.console_logger(mode="INFO")(f"LOGGING FOR JOB RUN TRIGGER STARTED")

            table_name = RUNNER_STATUS_TABLE

            table_list = self.get_table_list(self.database_sys_name)

            if table_name not in table_list:
                raise Exception(f"{table_name} DOES NOT EXISTS IN DATABASE : {self.database_sys_name}")

            log_dict = {
                "appName": self.app_name,
                "mode": self.mode,
                "jobName": job_name,
                "jobId": job_id,
                "runId": run_id,
                "runTime": str((datetime.datetime.now()) - self.start_date),
                "status": status,
                "statusMessage": message,
                "createdBy": 'NA',
                "createdDate": datetime.datetime.now()
            }
            insert_record_df = prepare_dataframe([log_dict], self.engine).withColumn("createdBy",
                                                                                     lit(str(self.current_user)))
            insert_record_df.write.format("delta").mode("append").saveAsTable(f"{self.database_sys_name}.{table_name}")

            self.console_logger(mode="INFO")(f"LOGGING FOR JOB RUN TRIGGER COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

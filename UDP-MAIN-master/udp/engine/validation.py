from pyspark.sql.functions import *
from sys import exc_info
from datetime import datetime
from udp.engine.transformer import TaskTransformer
from udp.support.constants import *
from udp.support.utils import custom_logging_exception

import traceback
import operator as op
import json
import requests
import multiprocessing.pool


class QCValidation(TaskTransformer):
    __OPERATOR__ = {
        ">": op.gt,
        ">=": op.ge,
        "<": op.lt,
        "<=": op.le,
        "=": op.eq,
        "!=": op.ne
    }

    def __init__(self, mode: str, app_name: str, root_path: str, job_name: str, task_group: str, job_props: dict,
                 task_name: str = None, custom_props: str = None, db_workspace: bool = True):

        try:
            TaskTransformer.__init__(self, mode=mode, app_name=app_name, root_path=root_path, job_name=job_name,
                                     task_group=task_group, job_props=job_props, task_name=task_name,
                                     custom_props=custom_props, db_workspace=db_workspace)

            self.validation_config = self.read_config(config_name=self.job_props["validationType"] + "_config")
            self.console_logger(mode="INFO")("QC VALIDATION INITIATED")
            self.obj_init = True
            self.job_id = job_props["jobId"]
            self.job_run_id = job_props["jobRunId"]
            self.error_counter = 0

        except Exception as err_desc:
            self.obj_init = False
            exception_info = exc_info()
            traceback_msg = traceback.extract_tb(exception_info[2])
            logging_traceback = str(err_desc.__class__.__name__) + \
                                " : " + str(exception_info[1]) + \
                                ", TRACEBACK : " + str(traceback_msg)
            self.console_logger(mode="ERROR")(
                f"QC VALIDATION INITIALIZATION FAILED WITH FOLLOWING ERROR :\n{err_desc}\n"
                f"{logging_traceback}")

    def evaluate(self, result, threshold, condition):
        """
        Function that dynamically evaluate given condition and return boolean result.
        """
        try:
            return self.__OPERATOR__[condition.replace('"', '')](result, threshold)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="EVALUATE COMPARISON")
            raise Exception(f"{err}")

    def execute_sql(self, query):
        """
        Function that Executed given SQL query and returns the resultset.
        It is expected that this function will return only numeric results
        and that will be matched with threshold limit.
        """
        try:
            result = self.engine.sql(query)
            if result.count() > 0:
                return result.first()[0]
            else:
                return 0
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="EXECUTE SQL")
            raise Exception(f"{err}")

    def run_qc_checks(self):
        try:
            self.console_logger(mode="INFO")("IN RUN QC CHECKS")

            job_cfig = [job for job in self.job_config["jobs"]
                        if job["name"] == self.get_job_name(job_name=self.job_name)][0]

            concurrent_run = job_cfig["validation"]["concurrent_run"] \
                if "validation" in job_cfig.keys() and "concurrent_run" in job_cfig["validation"].keys() else 5

            # First filter the task-name data from ETL_LOG based on the input provided.
            # jobId, jobRunId ,taskStatus and failureReason
            if self.job_props["validationType"] == "post_validation":
                self.console_logger(mode="INFO")(" TASK FILTERING FOR POST VALIDATION ")
                log_tasks_list = self.engine.sql(f"select distinct taskName from {self.database_name}.{ETL_LOG_TABLE}"
                                                 f" where jobId='{self.job_props['jobId']}' "
                                                 f" and jobRunId='{self.job_props['jobRunId']}'  "
                                                 f" and taskStatus = 'S' "
                                                 f" and failureReason != 'TARGET DATAFRAME CREATED IS EMPTY' ") \
                    .select(collect_set("taskName")).head()[0]

                # Second filter on only active records of post_validation_config and select only the required task-name
                # for validation [Later will make this dynamic for pre_validation_config]
                fil_active_vali_tasks = [task for task in self.validation_config[self.task_group]
                                         if ((task["is_active"]) & (task["task_name"] in log_tasks_list))]
            else:
                self.console_logger(mode="INFO")(" TASK FILTERING FOR PRE VALIDATION ")
                fil_active_vali_tasks = [task for task in self.validation_config[self.task_group]
                                         if (task["is_active"])]
            with multiprocessing.pool.ThreadPool(processes=concurrent_run) as pool:
                results = pool.map(self.qc_processing, fil_active_vali_tasks)

            exception_list = [err_msg for err_msg in results if err_msg is not None]

            if len(exception_list) > 0:
                self.console_logger(mode="INFO")(f"VALIDATION COMPLETED WITH EXECUTION FAILURES")
                self.console_logger(mode="INFO")(f"EXCEPTION DETAILS: {exception_list}")
            else:
                self.console_logger(mode="INFO")(f"VALIDATION COMPLETED FOR ALL")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="RUN QC CHECKS")
            self.console_logger(mode="ERROR")(f"ERROR IN QC CHECKS METHODS : run_qc_checks : \n {err}")

    def qc_processing(self, filtered_task: dict):
        try:
            self.console_logger(mode="INFO")(f"QC PROCESSING STARTED FOR {filtered_task['task_name']}")

            job_config_props = [job for job in self.job_config["jobs"]
                                if job["name"] == self.get_job_name(job_name=self.job_name)][0]["job_props"]
            result = list()
            task_strt_time = datetime.now()

            for checks in filtered_task["qc_checks"]:
                source_table_read = filtered_task["source_table_read"] if "source_table_read" in filtered_task.keys() else True
                self.console_logger("INFO")(f"READING SOURCE TABLE FOR {filtered_task['task_name']}: {source_table_read}")
                result_dict = {}
                task_config = [task for task in self.tasks_config[self.task_group]
                               if task["task_name"] == filtered_task["task_name"]][0]

                if source_table_read:
                    self.read_source_files(task_config=task_config)

                query = self.read_sql_file(job_name=self.get_job_name(job_name=self.job_name),
                                           task_config=task_config,
                                           custom_props=self.custom_props,
                                           dyn_job_param=self.dynamic_job_parameters()
                                           if "ADHOC-RUNNER" not in self.job_name else {},
                                           catalog_db_name=self.database_name,
                                           sql_file_path=checks["query_path"])

                self.console_logger(mode="INFO")("EXECUTING QUERY...!")
                ret_cnt = self.execute_sql(query=query)

                task_end_time = datetime.now()
                status = "PASS" if self.evaluate(int(ret_cnt), int(checks["expected_result"]),
                                                 checks["condition"]) else "FAIL"

                result_dict["jobId"] = self.job_props["jobId"]
                result_dict["jobRunId"] = self.job_props["jobRunId"]
                result_dict["runDate"] = datetime.now().date()
                result_dict["taskStartTime"] = task_strt_time
                result_dict["taskEndTime"] = task_end_time
                result_dict["appName"] = self.app_name
                result_dict["name"] = checks["name"]
                result_dict["jobProps"] = job_config_props
                result_dict["taskGroup"] = self.task_group
                result_dict["taskName"] = filtered_task["task_name"]
                result_dict["expectedResult"] = str(checks["expected_result"])
                result_dict["actualResult"] = str(ret_cnt)
                result_dict["validationType"] = self.job_props["validationType"]
                result_dict["status"] = status

                result.append(result_dict)

            df = self.engine.createDataFrame(data=result)
            self.console_logger(mode="INFO")(f"VALIDATION WRITE FOR {filtered_task['task_name']} STARTED")
            replace_where = "jobId ='" + self.job_props['jobId'] + "' AND jobRunId='" + self.job_props['jobRunId'] + \
                            "' AND taskName = '" + filtered_task['task_name'] + "' AND validationType = '" + \
                            self.job_props["validationType"] + "'"

            # Write the output in the target table
            self.write_delta(data_frame=df, load_type="overwrite", table_name=f"{QC_RESULTS}",
                             partition_cols=["jobId", "jobRunId", "validationType", "taskName"],
                             db_name=f"{self.database_name}", replace_where_condition=replace_where)

        except Exception as err_desc:
            self.error_counter = self.error_counter + 1
            self.console_logger(mode="ERROR")(f"ERROR IN method : qc_processing FOR TASK:"
                                              f" {filtered_task['task_name']}: \n{err_desc}")
            self.console_logger(mode="ERROR")(f"PRE VALIDATION ERROR COUNT : {self.error_counter}")
            return filtered_task['task_name'] + " : " + str(err_desc)

    def pre_validation_email_trigger(self):
        try:
            self.console_logger("INFO")("PRE VALIDATION SUMMARY")
            safe_to_trigger_tasks = False

            valid_dict = self.validation_email_summary(job_name=self.job_props["jobName"],
                                                       validation_type="pre_validation")

            if valid_dict["failure_df_count"] > 0:
                email_body_signature = "<BR><BR>Thanks, <BR>" + self.app_name.upper() + \
                                       " Support Team <BR><BR><font face= 'verdana' color = 'Red' size = '2' >"

                email_final = valid_dict["email_form"] + email_body_signature

                headers = {
                    "To": self.global_config['email.properties']['to'],
                    "From": self.global_config['email.properties']['from'],
                    "Subject": self.mode + " Job " + self.get_job_name(job_name=self.job_props["jobName"]) + " PRE VALIDATION LOAD SUMMARY",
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
                    raise Exception(" PRE VALIDATION LOAD SUMMARY ERROR")

                self.console_logger("INFO")("PRE VALIDATION SUMMARY EMAIL TRIGGERED")

            if valid_dict["failure_df_count"] == 0:
                safe_to_trigger_tasks = True

            self.dbutils.jobs.taskValues.set(key="safe_to_trigger_tasks", value=str(safe_to_trigger_tasks))

            if self.error_counter > 0:
                safe_to_trigger_tasks = False
                self.dbutils.jobs.taskValues.set(key="safe_to_trigger_tasks", value=str(safe_to_trigger_tasks))
                self.console_logger("INFO")("FAILURE IN RUNNING PRE VALIDATION: CHECK NOTEBOOK LEVEL LOGS")

            self.console_logger("INFO")(f"SAFE TO TRIGGER TASKS: {safe_to_trigger_tasks}")

        except Exception as err_desc:
            self.console_logger("ERROR")(f"PRE VALIDATION TRIGGER : {err_desc}")

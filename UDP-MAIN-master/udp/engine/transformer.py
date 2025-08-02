"""
Transformer Module
"""
import traceback
import json
import ast
import pyspark.sql.functions as F
import os.path
from sys import exc_info
from datetime import datetime
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
from udp.support.utils import get_run_time, error_msg, get_database_name, custom_logging_exception
from udp.engine.file_handler import Reader, Writer
from udp.support.constants import *


class TaskTransformer(Reader, Writer):
    """
    Task transformer that used to run job tasks
    """

    def __init__(self, mode: str, app_name: str, root_path: str, job_name: str,
                 task_name: str, task_group: str, job_props: dict, custom_props: str = None, db_workspace: bool = True):
        try:
            self.job_status = True
            self.job_start_time = datetime.now()
            self.job_props = job_props
            self.custom_props = custom_props
            self.job_name = job_name
            self.task_name = task_name
            self.task_group = task_group
            self.parameters = {
                "validation_status": False,
                "api": ""
            }

            if self.custom_props is not None:
                self.custom_props = json.loads(self.custom_props.replace("'", "\""))

            Reader.__init__(self, app_name=app_name, root_path=root_path, mode=mode,
                            db_workspace=db_workspace)

            # Validate App Name
            if self.app_name not in self.global_config["system.properties"]["tags"]["app_name"].lower():
                raise Exception(f"{self.app_name} NOT FOUND IN global_config.yml")

        except Exception as err_desc:
            self.job_status = False
            traceback_msg = traceback.extract_tb(exc_info()[2])
            # TODO: Need to Print Detailed Stack trace in details column, currently we print only the error description.
            self.console_logger(mode="ERROR")(f"OBJECT INITIALIZATION FAILED WITH FOLLOWING ERROR :\n{err_desc}\n"
                                              f"{traceback_msg}")
            self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                               engine=self.engine, stage="OBJECT-INITIALIZATION",
                               task_name=self.task_name, task_group=self.task_group,
                               run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                               task_end_time=str(datetime.now()), job_props=self.job_props,
                               err_msg=str(err_desc), trcebck=str(traceback_msg), details=str(err_desc),
                               status="F")

    def dynamic_job_parameters(self):
        try:
            self.console_logger("INFO")(f"FETCH DYNAMIC JOB PARAMETERS")
            job_config = [job for job in self.job_config["jobs"] if
                          job["name"] == self.get_job_name(job_name=self.job_name)][0]

            dyn_job_param = job_config["job_props"]
            widget_input_override = {}

            if "dynamic_job_param" in job_config["job_params"].keys():
                for param in dyn_job_param:
                    widget_input_override[param] = self.dbutils.widgets.get(param)

            return widget_input_override

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def check_in_task_config(self, task_name: str):
        try:
            self.console_logger("INFO")(f"CHECKING IN TASK-CONFIG")
            return any(True for task in self.tasks_config[self.task_group] if task["task_name"] == task_name and
                       task["is_active"] is True)

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]), err_msg=err_desc)
            raise Exception(f"{err}")

    def check_dependent_task(self, dependents: list):
        try:
            self.console_logger(mode="INFO")(f"CHECKING THE LIST OF DEPENDENT TASKS")

            log_tmp_df = self.engine.table(f"{self.database_sys_name}.{LOG_TABLE_NAME}"). \
                select("taskName", "jobRunId", "taskStatus"). \
                filter((F.col('jobRunId') == f"{self.job_props['jobRunId']}") & (F.col("taskName").isin(dependents))). \
                select("taskName", "taskStatus").collect()

            result_dict = {row['taskName']: row['taskStatus'] for row in log_tmp_df}

            return result_dict
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def run_validation_task(self):
        try:
            self.console_logger(mode="INFO")(f"RUNNING TASK VALIDATION: {self.task_name}")

            # CONFIG VALIDATION
            task_nm = self.check_in_task_config(self.task_name)

            if task_nm:
                # METADATA VALIDATION
                task_config = [task for task in self.tasks_config[self.task_group]
                               if task["task_name"] == self.task_name][0]

                table_name = task_config["target_table_name"]

                catalog_db_name = task_config["catalog_schema_nm"]\
                    .format(**self.global_config[self.mode.upper()]["catalogs"]) \
                    if "catalog_schema_nm" in task_config.keys() else self.database_name

                catalog_dtls = catalog_db_name.split(".")

                # TO DO:ADD FILTER AT CATALOG SCHEMA AND THEN TABLE LEVEL
                status_df = self.engine.table(f"{self.database_sys_name}.{DEPLOY_TABLE_DETAILS}").select(
                    "tableName", "tableStatus", "targetCatalog", "targetSchema")\
                    .filter((F.upper(F.col("tableName")) == table_name.upper())
                            & (F.upper(F.col("targetCatalog")) == catalog_dtls[0].upper())
                            & (F.upper(F.col("targetSchema")) == catalog_dtls[1].upper())) \
                    .select("tableStatus").collect()

                if not status_df or status_df[0][0] != 'ACTIVE':
                    raise Exception(f"STATUS OF TABLE IS INACTIVE IN {DEPLOY_TABLE_DETAILS} OR NOT DEPLOYED."
                                    f" PLEASE CHECK")

                # DEPENDENT TASKS VALIDATION
                if "depends_on" in task_config["task_props"].keys():
                    dependents = task_config["task_props"]["depends_on"]
                    check_status = self.check_dependent_task(dependents)
                    self.console_logger(mode="INFO")(f"Dependents: {check_status})")

                    if 'B' in check_status.values():
                        raise Exception(f"UDP-SKIPPING TASK AS DEPENDENT TASK SKIPPED. STATUS: {str(check_status)}")
                    elif 'F' in check_status.values():
                        raise Exception(f"UDP-SKIPPING TASK AS DEPENDENT TASK FAILED. STATUS: {str(check_status)}")

                api = task_config["api"].upper() if "api" in task_config.keys() else "SQL"

                # Read Source Files and create it as TempView/DF
                source_df = self.read_source_files(task_config=task_config)

                if "ADHOC-RUNNER" not in self.job_name:
                    job_config = [job for job in self.job_config["jobs"]
                                  if job["name"] == self.get_job_name(self.job_name)][0]
                else:
                    job_config = {}

                self.parameters = {
                    "validation_status": True,
                    "task_config": task_config,
                    "api": api,
                    "engine": self.engine,
                    "global_config": self.global_config,
                    "job_config": job_config,
                    "job_name": self.job_name,
                    "source_df": source_df,
                    "table_name": table_name,
                    "db_name": catalog_db_name
                }
            else:
                self.console_logger(mode="INFO")(f"TASK: {self.task_name} STATUS IS FALSE OR DOES NOT EXIST")

            return self.parameters

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            self.console_logger(mode="ERROR")(f"FAILURE IN run_validation_task:\n {err}")

            task_status_value = "F"

            if "UDP-SKIPPING" in str(err_desc):
                task_status_value = "B"

            self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                               engine=self.engine, stage="TASK-RUN-VALIDATION",
                               task_name=self.task_name, task_group=self.task_group,
                               run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                               task_end_time=str(datetime.now()), job_props=self.job_props,
                               err_msg=error_msg(err_desc=str(err_desc).replace('"', '').replace('\n', ' ')),
                               trcebck=str(err).replace('"', '').replace('\n', ' '),
                               details=str(err_desc).replace('"', '').replace('\n', ' '),
                               status=task_status_value)
            return self.parameters

    def run_sql_task(self):
        """
        Method that runs tasks
        """
        try:
            self.console_logger(mode="INFO")(f"RUNNING SQL TASK FOR : {self.task_name}")

            # Write into delta table
            df_is_empty = self.write_target_table(task_config=self.parameters["task_config"], udp_update={})

            if not df_is_empty:
                if "ADHOC" not in self.job_name.upper():
                    # Update Watermark Table
                    self.watermark_update_for_load_type(task_config=self.parameters["task_config"])

                self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                                   engine=self.engine, stage="TASK-RUN-SQL",
                                   task_name=self.task_name, task_group=self.task_group,
                                   run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                                   task_end_time=str(datetime.now()), job_props=self.job_props,
                                   err_msg="", trcebck="NA",
                                   details=f"{self.parameters['api']} SUCCESSFULLY COMPLETED",
                                   status="S")
            else:
                self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                                   engine=self.engine, stage="TASK-RUN-SQL",
                                   task_name=self.task_name, task_group=self.task_group,
                                   run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                                   task_end_time=str(datetime.now()), job_props=self.job_props,
                                   err_msg="TARGET DATAFRAME CREATED IS EMPTY", trcebck="NA",
                                   details=f"{self.parameters['api']} SUCCESSFULLY COMPLETED",
                                   status="S")

            end_time = datetime.now()
            self.console_logger("INFO")(f"TASK EXECUTION DURATION: "
                                        f"{get_run_time('LOG', self.job_start_time, end_time)}")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            self.console_logger(mode="ERROR")(f"FAILURE IN run_sql_task:\n MESSAGE: {err}")

            self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                               engine=self.engine, stage="TASK-RUN-SQL",
                               task_name=self.task_name, task_group=self.task_group,
                               run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                               task_end_time=str(datetime.now()), job_props=self.job_props,
                               err_msg=error_msg(err_desc=str(err_desc).replace('"', '').replace('\n', ' ')),
                               trcebck=str(err).replace('"', '').replace('\n', ' '),
                               details=str(err_desc).replace('"', '').replace('\n', ' '),
                               status="F")

    def run_python_tasks(self, udp_update: dict):
        try:
            self.console_logger(mode="INFO")(f"RUNNING PYTHON TASK FOR : {self.task_name}")

            if udp_update["run_status"] == "S":
                # Write into delta table
                df_is_empty = self.write_target_table(task_config=self.parameters["task_config"], udp_update=udp_update)

                if not df_is_empty:
                    if "ADHOC" not in self.job_name.upper():
                        # Update Watermark Table
                        self.watermark_update_for_load_type(task_config=self.parameters["task_config"])

                    self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                                       engine=self.engine, stage="TASK-RUN-PYTHON",
                                       task_name=self.task_name, task_group=self.task_group,
                                       run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                                       task_end_time=str(datetime.now()), job_props=self.job_props,
                                       err_msg="", trcebck="NA",
                                       details=f"{self.parameters['api']} SUCCESSFULLY COMPLETED",
                                       status="S")
                else:
                    self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                                       engine=self.engine, stage="TASK-RUN-PYTHON",
                                       task_name=self.task_name, task_group=self.task_group,
                                       run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                                       task_end_time=str(datetime.now()), job_props=self.job_props,
                                       err_msg="TARGET DATAFRAME CREATED IS EMPTY", trcebck="NA",
                                       details=f"{self.parameters['api']} SUCCESSFULLY COMPLETED",
                                       status="S")

                end_time = datetime.now()
                self.console_logger("INFO")(f"TASK EXECUTION DURATION: "
                                            f"{get_run_time('LOG', self.job_start_time, end_time)}")

            else:
                raise Exception(f"FAILURE IN PYT_TRANSFORMER: {udp_update['description']}")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            self.console_logger(mode="ERROR")(f"FAILURE IN run_python_tasks: \n MESSAGE: {err}")

            self.write_tmp_log(app_name=self.app_name, log_table_name=LOG_TABLE_NAME,
                               engine=self.engine, stage="TASK-RUN-PYTHON",
                               task_name=self.task_name, task_group=self.task_group,
                               run_date=datetime.now().date(), task_start_time=str(self.job_start_time),
                               task_end_time=str(datetime.now()), job_props=self.job_props,
                               err_msg=error_msg(err_desc=str(err_desc).replace('"', '').replace('\n', ' ')),
                               trcebck=str(err).replace('"', '').replace('\n', ' '),
                               details=str(err_desc).replace('"', '').replace('\n', ' '),
                               status="F")

    def check_columns(self, table_name: str, sys_deploy_tbl_df: DataFrame,
                      col_name: str, sel_col_name_list: list):
        try:
            self.console_logger(mode="INFO")(f"CHECKING THE COLUMNS OF {col_name} FOR: {table_name}")
            check_df = sys_deploy_tbl_df.select(sel_col_name_list).select(col_name)

            if len(check_df.head(1)) == 0 or (check_df.collect()[0][0] == '[]'):
                result_list = []
            else:
                result_list = ast.literal_eval([row[col_name] for row in check_df.collect()][0])
            return result_list
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def watermark_table_first_insert(self, table_name: str, src_info_tbl_df: DataFrame, task_config: dict):
        try:
            self.console_logger("INFO")(f"FIRST TIME UPDATE WATERMARK TABLE FOR :{table_name} STARTED")
            current_user = self.engine.sql("select current_user()").first()[0]
            watrmk_tbl_insert = src_info_tbl_df.select(F.upper(src_info_tbl_df["source"]).alias("source")) \
                .withColumn("jobName", F.lit(self.job_name)) \
                .withColumn("jobId", F.lit(self.job_props['jobId'])) \
                .withColumn("targetTblName", F.lit(table_name.upper())) \
                .withColumn("runDate", F.lit(str(datetime.now().date()))).withColumn("lastProcessedDate", F.lit("")) \
                .withColumn("updatedBy", F.lit(str(current_user))).withColumnRenamed("source", "srcTblName")

            watrmk_tbl_insert = watrmk_tbl_insert.select("jobName", "jobId", "targetTblName", "srcTblName",
                                                         "lastProcessedDate", "runDate", "updatedBy")

            self.write_delta(data_frame=watrmk_tbl_insert, load_type="append",
                             table_name=f"{WATERMARK_TABLE_NAME}",
                             partition_cols=["jobId", "targetTblName", "srcTblName"],
                             db_name=f"{self.database_sys_name}", replace_where_condition="")

            self.console_logger("INFO")(f"FIRST TIME UPDATE WATERMARK TABLE FOR :{table_name} COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def watermark_update_for_load_type(self, task_config: dict):
        try:
            target_table_name = task_config["target_table_name"]
            source_paths = self.global_config["source.paths"]
            job_filters = [job for job in self.job_config["jobs"]
                           if job["name"] == self.get_job_name(self.job_name)][0]["job_props"]
            catalog_dict = self.global_config[self.mode.upper()]["catalogs"] \
                if "catalogs" in self.global_config[self.mode.upper()].keys() else {}

            src_fmt_list = []

            # WATERMARK TABLE UPDATE IN HERE:
            watrmk_tbl_df = self.engine.table(f"{self.database_sys_name}.{WATERMARK_TABLE_NAME}"). \
                filter((F.col("targetTblName") == target_table_name) & (F.col("jobName") == self.job_name))
            src_info_tbl_df = self.engine.table(f"{self.database_sys_name}.{SOURCE_TABLE_INFO}"). \
                filter(F.col("target") == target_table_name)

            if src_info_tbl_df.isEmpty():
                self.console_logger("INFO")("NO APP WATERMARK TABLE LOGGING")
            else:
                if not watrmk_tbl_df.head():
                    self.watermark_table_first_insert(table_name=target_table_name,
                                                      src_info_tbl_df=src_info_tbl_df, task_config=task_config)

                delta_table = DeltaTable.forName(
                    sparkSession=self.engine,
                    tableOrViewName=f"{self.database_sys_name}.{WATERMARK_TABLE_NAME}"
                )

                if "source_tables" in task_config.keys():
                    for file_path, attributes in task_config["source_tables"].items():
                        for file_format, tables in attributes.items():
                            # Iterating each table for given file format
                            for table_name in tables:
                                self.console_logger(mode="INFO")(f"READING TABLE '{table_name}'")
                                complete_filepath = f"{file_path}/{table_name}" \
                                    .format(**source_paths, **job_filters)
                                if self.uc_enabled:
                                    complete_filepath = complete_filepath. \
                                        format(**self.global_config[self.mode]["storage_accounts"])

                                if "abfss://" in complete_filepath:
                                    split_path = complete_filepath.split("abfss://")[1]
                                    complete_file_path = "abfss://" + self.get_modified_src_path(split_path)
                                else:
                                    complete_file_path = self.get_modified_src_path(complete_filepath)

                                src_fmt_list.append({"table_name": table_name,
                                                     "file_format": file_format,
                                                     "complete_file_path": complete_file_path})

                if "external_catalog" in task_config.keys():
                    for key, value in task_config["external_catalog"].items():
                        for k, v in value.items():
                            for table in v:
                                three_lvl_nm_sp = key.format(**catalog_dict) + "." + k.format(
                                    **catalog_dict) + "." + table
                                src_fmt_list.append({"table_name": table, "three_lvl_nm_sp": three_lvl_nm_sp})

                for data_detail in src_fmt_list:
                    table_name = data_detail["table_name"]
                    if "complete_file_path" in data_detail.keys():
                        # Reading data from given location
                        data_frame = self.read_data(
                            file_path=data_detail["complete_file_path"],
                            configs=self.global_config["file.formats"][data_detail["file_format"]]["reader"]
                        )
                    else:
                        data_frame = self.engine.read.table(data_detail["three_lvl_nm_sp"])

                    if table_name.strip().endswith('.csv'):
                        table_name = table_name.split('.')[0]

                    if "source_filter" in task_config.keys() and \
                            table_name in task_config["source_filter"].keys():
                        data_frame = self.apply_filters(
                            data=data_frame,
                            table_name=table_name,
                            filter_props=task_config["source_filter"],
                            task_name=task_config["task_name"]
                        )
                    table_name = table_name.replace("-", "_")

                    src_tbl_info_timestamp_col_name = src_info_tbl_df. \
                        filter(F.upper(F.col("source")) == table_name.upper()). \
                        select(F.collect_list("sourceTimeStamp")).head()[0]

                    src_tbl_latest_dt = "NR"
                    if len(src_tbl_info_timestamp_col_name) != 0:
                        src_tbl_info_timestamp_col_name = src_tbl_info_timestamp_col_name[0]
                        check_not_null_values = data_frame.select(F.col(f"{src_tbl_info_timestamp_col_name}"))
                        if check_not_null_values.take(1):
                            src_tbl_latest_dt = str(
                                data_frame.select(F.max(f"{src_tbl_info_timestamp_col_name}")).
                                collect()[0][0])

                    self.console_logger("INFO")(f"WATERMARK TABLE UPDATE FOR {target_table_name},"
                                                f" SOURCE NAME: {table_name}, "
                                                f" JOB_ID: {self.job_props['jobId']}, "
                                                f" LAST_PROCESSED_DATE: {src_tbl_latest_dt}")
                    # UPDATE THIS WITH
                    self.watermark_table_update(delta_table=delta_table, job_id=self.job_props['jobId'],
                                                each_src=table_name.upper(), target_table_name=target_table_name,
                                                src_tbl_latest_dt=src_tbl_latest_dt)

                    self.console_logger("INFO")(f"WATERMARK TABLE UPDATED FOR TARGET_TABLE: "
                                                f"{target_table_name}")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def dynamic_partition_filter(self, task_config: dict):
        try:
            partition_condition = ""
            if self.custom_props is None:
                self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER FORMATION FROM JOB_CONFIG")
                job_name_config = [job for job in self.job_config["jobs"] if job["name"]
                                   == self.get_job_name(job_name=self.job_name)][0]

                if "partition_by" in task_config.keys() and\
                        "dynamic_job_param" not in job_name_config["job_params"].keys():
                    partition_condition = " AND ".join([f'tgt.{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**job_name_config["job_props"])

                elif "partition_by" in task_config.keys() and\
                        "dynamic_job_param" in job_name_config["job_params"].keys():
                    dyn_job_param = self.dynamic_job_parameters()
                    partition_condition = " AND ".join([f'tgt.{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**dyn_job_param)

            if self.custom_props is not None and "job_props" in self.custom_props.keys():
                self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER FORMATION FROM CUSTOM PROPS")
                if "partition_by" in task_config.keys():
                    partition_condition = " AND ".join([f'tgt.{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**self.custom_props["job_props"])

            self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER {partition_condition}")

            return partition_condition

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def dynamic_partition_filter_for_overwrite(self, task_config: dict, ):
        try:
            partition_condition = ""
            if self.custom_props is None:
                self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER FORMATION FOR OVERWRITE FROM JOB_CONFIG")
                job_config = [job for job in self.job_config["jobs"]
                              if job["name"] == self.get_job_name(job_name=self.job_name)][0]

                if "partition_by" in task_config.keys() and "dynamic_job_param" not in job_config["job_params"].keys():
                    partition_condition = " AND ".join([f'{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**job_config["job_props"])

                elif "partition_by" in task_config.keys() and "dynamic_job_param" in job_config["job_params"].keys():
                    dyn_job_param = self.dynamic_job_parameters()
                    partition_condition = " AND ".join([f'{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**dyn_job_param)

            if self.custom_props is not None and "job_props" in self.custom_props.keys():
                self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER FORMATION FOR OVERWRITE FROM CUSTOM PROPS")
                if "partition_by" in task_config.keys():
                    partition_condition = " AND ".join([f'{str(key)} =\'{str(value)}\' ' for key, value in
                                                        zip(task_config["partition_by"].keys(),
                                                            task_config["partition_by"].values())])

                    partition_condition = partition_condition.format(**self.custom_props["job_props"])

            self.console_logger("INFO")(f"DYNAMIC PARTITION FILTER FOR OVERWRITE : {partition_condition}")

            return partition_condition

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def write_target_table(self, task_config: dict, udp_update: dict):
        """
        Method that writes data to target table
        :param task_config:
        :return:
        """
        try:
            self.console_logger(mode="INFO")(f"CREATING TARGET TABLE "
                                             f"'{task_config['task_name']}'")

            # Get TableName
            table_name = task_config["target_table_name"]

            # GET SCHEMA NAME AS WELL
            catalog_db_name = task_config["catalog_schema_nm"] \
                .format(**self.global_config[self.mode.upper()]["catalogs"]) \
                if "catalog_schema_nm" in task_config.keys() else self.database_name

            if self.parameters["api"] == "SQL":
                query = self.read_sql_file(job_name=self.get_job_name(job_name=self.job_name),
                                           task_config=task_config,
                                           custom_props=self.custom_props,
                                           dyn_job_param=self.dynamic_job_parameters()
                                           if "ADHOC-RUNNER" not in self.job_name else {},
                                           catalog_db_name=catalog_db_name,
                                           sql_file_path=task_config["script_path"])
                self.console_logger(mode="INFO")("EXECUTING QUERY...!")
                data_frame = self.engine.sql(sqlQuery=query)

            elif self.parameters["api"] == "PYTHON":
                data_frame = udp_update["target_df"]

            else:
                raise TypeError("INVALID API TYPE PROVIDED, SUPPORTED API TYPES ARE SQL AND PYTHON. "
                                "PLEASE REFER THE DOCUMENTATION FOR MORE DETAILS")

            # TABLE READ AND WATERMARK TABLE ENTRY CHECK

            catalog_dtls = catalog_db_name.split(".")

            # TO DO:ADD ONE MORE COLUM HERE AND CHECK HAS TO BE BASED ON CATALOG AND SCHEMA
            sys_deploy_tbl_df = self.engine.table(f"{self.database_sys_name}.{DEPLOY_TABLE_DETAILS}"
                                                  ).filter((F.upper(F.col("tableName")) == table_name.upper())
                                                           & (F.upper(F.col("targetCatalog")) == catalog_dtls[0].upper())
                                                           & (F.upper(F.col("targetSchema")) == catalog_dtls[1].upper())) \
                .select("tableName", "partitionBy", "primaryKey", "attributeKey")

            # CHECK DATAFRAME EMPTY
            df_is_empty = data_frame.isEmpty()

            self.console_logger("INFO")(f"IS TARGET DATAFRAME EMPTY: {df_is_empty}")

            if not df_is_empty:

                # ADD PROCESSING_DATE
                data_frame = data_frame.withColumn('processed_date', F.current_timestamp())

                self.console_logger("INFO")("DATAFRAME FOR TARGET TABLE WRITE IS NOT EMPTY!")
                load_type = task_config["load_type"].upper() if "load_type" in task_config.keys() else "OVERWRITE"
                target_format = task_config[
                    "target_format"].upper() if "target_format" in task_config.keys() else "DELTA"
                # Write files based on file_format
                if target_format == "DELTA":
                    replace_where_condition = self.dynamic_partition_filter_for_overwrite(task_config=task_config)
                    if load_type in ("OVERWRITE", "APPEND"):
                        partition_cols = self.check_columns(table_name=table_name,
                                                            sys_deploy_tbl_df=sys_deploy_tbl_df,
                                                            col_name="partitionBy",
                                                            sel_col_name_list=["tableName", "partitionBy"])

                        self.console_logger("INFO")(f"WRITE DELTA FOR TABLE_NAME {table_name} STARTED")
                        self.write_delta(data_frame=data_frame, load_type=load_type.lower(),
                                         table_name=table_name,
                                         partition_cols=partition_cols, db_name=catalog_db_name,
                                         replace_where_condition=replace_where_condition)
                        self.console_logger("INFO")(f"WRITE DELTA FOR TABLE_NAME {table_name} COMPLETED")

                    elif load_type == "MERGE":
                        check_primary_keys = self.check_columns(table_name=table_name,
                                                                sys_deploy_tbl_df=sys_deploy_tbl_df,
                                                                col_name="primaryKey",
                                                                sel_col_name_list=["tableName", "primaryKey"])

                        # TO DO:GET MERGE COLUMNS IF PRESENT
                        check_attribute_keys = self.check_columns(table_name=table_name,
                                                                  sys_deploy_tbl_df=sys_deploy_tbl_df,
                                                                  col_name="attributeKey",
                                                                  sel_col_name_list=["tableName", "attributeKey"])

                        if not check_primary_keys:
                            raise Exception("PRIMARY KEYS ARE MANDATORY FOR MERGE OPERATION")

                        table_in_delta = DeltaTable.forName(sparkSession=self.engine,
                                                            tableOrViewName=f"{catalog_db_name}.{table_name}")

                        partition_condition = self.dynamic_partition_filter(task_config=task_config)
                        self.console_logger("INFO")(f"WRITE DELTA MERGE FOR TABLE_NAME {table_name} STARTED")

                        self.write_delta_merge(data_frame=data_frame, check_primary_keys=check_primary_keys,
                                               table_in_delta=table_in_delta,
                                               partition_condition=partition_condition,
                                               check_attribute_keys=check_attribute_keys)
                        self.console_logger("INFO")(f"WRITE DELTA MERGE FOR TABLE_NAME {table_name} COMPLETED")

                else:
                    raise TypeError(f"write_target_table: '{target_format}' NOT SUPPORTED!\n"
                                    f"CURRENTLY SUPPORTED FORMATS ARE "
                                    f"[DELTA]")

            return df_is_empty

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def apply_filters(self, data: DataFrame, table_name: str, filter_props: dict, task_name: str):
        """
        Method that apply filters to SQL query.
        :param data: input dataframe to be filtered
        :param table_name: table name to get custom filter properties
        :param filter_props: filter properties dictionary [global & custom]
        :param task_name: name of the task where we need to apply filter.
        :return:
        """
        try:
            if filter_props:
                if self.custom_props is None and table_name in filter_props.keys():
                    self.console_logger(mode="INFO")(f"Filter Table '{table_name}'")
                    job_config = [job for job in self.job_config["jobs"]
                                  if job["name"] == self.get_job_name(job_name=self.job_name)][0]
                    job_filters = job_config["job_props"]

                    if "task_props" in job_config.keys() and task_name in job_config["task_props"] \
                            and "dynamic_job_param" not in job_config["job_params"].keys():
                        task_filters = job_config["task_props"][task_name]
                        overrides = {**job_filters, **task_filters}
                    elif "task_props" in job_config.keys() and task_name in job_config["task_props"] \
                            and "dynamic_job_param" in job_config["job_params"].keys():
                        dyn_job_param = self.dynamic_job_parameters()
                        task_filters = job_config["task_props"][task_name]
                        overrides = {**job_filters, **task_filters, **dyn_job_param}
                    else:
                        if "dynamic_job_param" in job_config["job_params"].keys():
                            dyn_job_param = self.dynamic_job_parameters()
                            overrides = {**job_filters, **dyn_job_param}
                        else:
                            overrides = job_filters

                    q_filter = " and ".join(f"{k} = '{v.format(**overrides)}'"
                                            for k, v in filter_props[table_name].items())
                    data = data.filter(q_filter)

                if self.custom_props is not None and table_name in filter_props.keys():
                    self.console_logger(mode="INFO")(f"FILTER TABLE FOR CUSTOM_PROPS '{table_name}'")

                    if "job_props" in self.custom_props.keys() and "task_props" not in self.custom_props.keys():
                        job_filters = self.custom_props["job_props"]
                        overrides = job_filters

                    elif "job_props" in self.custom_props.keys() and "task_props" in self.custom_props.keys():
                        job_filters = self.custom_props["job_props"]
                        task_filters = self.custom_props["task_props"]
                        overrides = {**job_filters, **task_filters}

                    q_filter = " and ".join(f"{k} = '{v.format(**overrides)}'"
                                            for k, v in filter_props[table_name].items())
                    data = data.filter(q_filter)

            return data
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def get_job_name(self, job_name: str):
        try:
            if job_name.startswith(self.mode):
                new_name = job_name[len(self.mode) + 1:]
            else:
                new_name = job_name

            return new_name

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def get_modified_src_path(self, file_path: str):
        try:
            self.console_logger(mode="DEBUG")(f"MODIFY THE PATH FOR SOURCE:")
            new_path = file_path

            if self.mode.upper() in ['DEV', 'LOCAL', 'UNIT_TEST', 'UAT']:
                new_path = file_path.format(mode=self.mode)
            elif self.mode.upper() in ['PROD', 'VPROD']:
                new_path = file_path.format(mode="")

            norm_path = os.path.normpath(new_path)
            norm_path = norm_path.replace("\\", "/")

            return norm_path

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

    def read_source_files(self, task_config: dict):
        """
        Method that reads all specified source files.
        :param task_config: name of the task config
        :return:
        """
        try:
            self.console_logger(mode="INFO")(f"READING SOURCE FILES")

            source_paths = self.global_config["source.paths"]
            target_table_name = task_config["target_table_name"]
            job_config = {}

            load_type = task_config["load_type"].upper() \
                if "load_type" in task_config.keys() else "OVERWRITE"
            api = task_config["api"].upper() if "api" in task_config.keys() else "SQL"
            catalog_dict = self.global_config[self.mode.upper()]["catalogs"] if "catalogs" in self.global_config[
                self.mode.upper()].keys() else {}

            if "ADHOC-RUNNER" not in self.job_name:
                job_config = [job for job in self.job_config["jobs"]
                              if job["name"] == self.get_job_name(self.job_name)][0]
                job_filters = job_config["job_props"]
            else:
                job_filters = self.custom_props

            # WATERMARK TABLE UPDATE IN HERE:
            watrmk_tbl_df = self.engine.table(f"{self.database_sys_name}.{WATERMARK_TABLE_NAME}"). \
                filter((F.col("targetTblName") == target_table_name) & (F.col("jobName") == self.job_name))
            src_info_tbl_df = self.engine.table(f"{self.database_sys_name}.{SOURCE_TABLE_INFO}"). \
                filter(F.col("target") == target_table_name)

            source_df = {}
            src_fmt_list = []

            # Iterating Each entry in source_files.
            if "source_tables" in task_config.keys():
                for file_path, attributes in task_config["source_tables"].items():
                    for file_format, tables in attributes.items():
                        # Validating file format with supported formats
                        if any(base_format in file_format.lower() for base_format in FILE_FORMAT):
                            # Iterating each table for given file format
                            for table_name in tables:
                                self.console_logger(mode="INFO")(f"READING TABLE '{table_name}'")
                                complete_filepath = f"{file_path}/{table_name}".format(**source_paths, **job_filters)
                                if self.uc_enabled:
                                    complete_filepath = complete_filepath. \
                                        format(**self.global_config[self.mode]["storage_accounts"])

                                if "abfss://" in complete_filepath:
                                    split_path = complete_filepath.split("abfss://")[1]
                                    complete_file_path = "abfss://" + self.get_modified_src_path(split_path)
                                else:
                                    complete_file_path = self.get_modified_src_path(complete_filepath)

                                src_fmt_list.append({"table_name": table_name,
                                                     "file_format": file_format,
                                                     "complete_file_path": complete_file_path})
                        else:
                            raise TypeError(f"read_source_files: '{file_format}' NOT SUPPORTED!\n"
                                            f"CURRENTLY SUPPORTED FORMATS ARE "
                                            f"[DELTA,CSV]")

            if "external_catalog" in task_config.keys():
                for key, value in task_config["external_catalog"].items():
                    for k, v in value.items():
                        for table in v:
                            three_lvl_nm_sp = key.format(**catalog_dict) + "." + k.format(**catalog_dict) + "." + table
                            src_fmt_list.append({"table_name": table, "three_lvl_nm_sp": three_lvl_nm_sp})

            for data_detail in src_fmt_list:
                if "complete_file_path" in data_detail.keys():
                    # Reading data from given location
                    data_frame = self.read_data(
                        file_path=data_detail["complete_file_path"],
                        configs=self.global_config["file.formats"][data_detail["file_format"]]["reader"]
                    )
                else:
                    data_frame = self.engine.read.table(data_detail["three_lvl_nm_sp"])

                # Apply Source Query filters
                if "source_filter" in task_config.keys() and \
                        data_detail["table_name"] in task_config["source_filter"].keys():
                    data_frame = self.apply_filters(
                        data=data_frame,
                        table_name=data_detail["table_name"],
                        filter_props=task_config["source_filter"],
                        task_name=task_config["task_name"]
                    )

                if load_type == "MERGE":
                    self.console_logger(mode="INFO")(f"READ ONLY FILTERED DATA FOR TIMESTAMP")
                    src_tbl_info_timestamp_col_name_list = src_info_tbl_df. \
                        filter(F.upper(F.col("source")) == data_detail["table_name"].upper().replace("-", "_")) \
                        .select("sourceTimestamp").collect()
                    if src_tbl_info_timestamp_col_name_list and \
                            all(row.sourceTimestamp != '' and row.sourceTimestamp is not None
                                for row in src_tbl_info_timestamp_col_name_list):
                        last_processed_date_list = watrmk_tbl_df.filter(F.col("srcTblName") ==
                                                                        data_detail["table_name"].upper()
                                                                        .replace("-", "_")). \
                            select("lastProcessedDate").collect()
                        src_tbl_info_timestamp_col_name = src_tbl_info_timestamp_col_name_list[0][0]
                        if last_processed_date_list:
                            last_processed_date = last_processed_date_list[0][0]
                            data_frame = data_frame. \
                                where(F.col(src_tbl_info_timestamp_col_name) > last_processed_date)
                    else:
                        data_frame = data_frame

                # Converting DataFrame as TempView
                if api == "SQL":
                    if data_detail["table_name"].strip().endswith('.csv'):
                        data_detail["table_name"] = data_detail["table_name"].split('.')[0]

                    self.console_logger(mode="INFO")(
                        f"Creating Temp View {data_detail['table_name']}"
                    )

                    data_frame.createOrReplaceTempView(data_detail["table_name"].replace("-", "_"))
                elif api == "PYTHON":
                    self.console_logger(mode="INFO")(
                        f"CREATING DATAFRAME FOR API = PYTHON : {data_detail['table_name']}"
                    )
                    source_df[data_detail["table_name"]] = data_frame
                    if "validation" in job_config.keys() \
                            and (job_config["validation"]["post_validation"]
                                 or job_config["validation"]["pre_validation"]):
                        if data_detail["table_name"].strip().endswith('.csv'):
                            data_detail["table_name"] = data_detail["table_name"].split('.')[0]

                        data_frame.createOrReplaceTempView(data_detail["table_name"].replace("-", "_"))

            return source_df

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config[self.task_group],
                                           job_config=self.job_config, err_msg=err_desc, kpi=self.task_name)
            raise Exception(f"{err}")

import re
import time
import traceback
import pyspark.sql.functions as F

from sys import exc_info
from udp.support.constants import *
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
from udp.base.logger import LogTransformer
from delta.exceptions import ConcurrentAppendException
from udp.support.utils import custom_logging_exception


class Reader(LogTransformer):
    """
    Generic Reader Class used across program for all sort of reading operations.
    """

    def __init__(self, app_name: str, root_path: str, mode: str, db_workspace: bool):
        LogTransformer.__init__(self,
                                app_name=app_name,
                                root_path=root_path,
                                mode=mode,
                                db_workspace=db_workspace)

    def read_data(self, file_path: str, configs: dict) -> DataFrame:
        """
        Reads data from given path and returns dataframe as output.
        :param file_path: input file path where to read data.
        :param configs: table properties to be used while reading data.
        :return: Spark Dataframe as output.
        """
        try:
            file_format = "csv" if configs["format"] in ['psv', 'tsv'] else configs["format"]

            return self.engine \
                .read \
                .format(file_format) \
                .options(**{key: value
                            for key, value in configs.items()
                            if key not in ["format", "writer"]
                            }) \
                .load(file_path)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc)
            raise Exception(f"{err}")

    def read_sql_file(self, job_name: str, task_config: dict, custom_props: dict, dyn_job_param: dict,
                      catalog_db_name: str, sql_file_path: str):
        """
        Reads SQL file and return it as string
        :param job_name: Name of the job to be find in job_config
        :param task_config: Contains task config of the target table
        :param custom_props
        :param dyn_job_param
        :param catalog_db_name
        :param sql_file_path
        :return: filly transformed SQL statement.
        """
        try:
            root = {"root": self.root_path}
            q_filter = {}
            task_name = task_config["task_name"]
            file_path = sql_file_path
            sql_filters = task_config["query_filter"] if "query_filter" in task_config.keys() else ""
            catalog_dict = self.global_config[self.mode.upper()]["catalogs"]\
                if "catalogs" in self.global_config[self.mode.upper()].keys() else {}

            if custom_props is None:
                self.console_logger(mode="INFO")("READING SQL FILE FROM JOB_CONFIG")
                job_config = [job for job in self.job_config["jobs"] if job["name"] == job_name][0]
                job_filters = job_config["job_props"]

                if "task_props" in job_config.keys() and task_name in job_config["task_props"] \
                        and "dynamic_job_param" not in job_config["job_params"].keys():
                    task_filters = job_config["task_props"][task_name]
                    overrides = {**job_filters, **task_filters}
                elif "task_props" in job_config.keys() and task_name in job_config["task_props"] \
                        and "dynamic_job_param" in job_config["job_params"].keys():
                    task_filters = job_config["task_props"][task_name]
                    overrides = {**task_filters, **dyn_job_param}
                else:
                    if "dynamic_job_param" in job_config["job_params"].keys():
                        overrides = dyn_job_param
                    else:
                        overrides = job_filters

                if sql_filters:
                    q_filter = {k: v.format(**overrides) for k, v in sql_filters.items()}
                q_filter = {**q_filter, **{"Q_FLTR_DB": catalog_db_name}}
                file_path = file_path.format(**root, **overrides)

            if custom_props is not None:
                self.console_logger(mode="INFO")("READING SQL FILE FROM CUSTOM PROPS")
                if "job_props" in custom_props.keys() and "task_props" not in custom_props.keys():
                    job_filters = custom_props["job_props"]
                    overrides = job_filters

                elif "job_props" in custom_props.keys() and "task_props" in custom_props.keys():
                    job_filters = custom_props["job_props"]
                    task_filters = custom_props["task_props"]
                    overrides = {**job_filters, **task_filters}

                if sql_filters:
                    q_filter = {k: v.format(**overrides) for k, v in sql_filters.items()}
                q_filter = {**q_filter, **{"Q_FLTR_DB": catalog_db_name}}
                file_path = file_path.format(**root, **overrides)

            if len(catalog_dict) > 0:
                q_filter = {**q_filter, **catalog_dict}

            if "partition_by" in task_config.keys() and "validation" not in sql_file_path:
                with open(file_path, "r", encoding="utf-8") as fstream:
                    sql_script = fstream.read()
                    for partition_key in task_config["partition_by"].keys():
                        partition_key_lower = partition_key.lower()
                        sql_script = re.sub(r'\b' + re.escape(partition_key) + r'\b', partition_key_lower, sql_script)
                    sql_script = sql_script.format(**q_filter, **overrides)
                    return sql_script
            else:
                with open(file_path, "r", encoding="utf-8") as fstream:
                    sql_script = fstream.read()
                    sql_script = sql_script.format(**q_filter, **overrides)
                    return sql_script
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc)
            raise Exception(f"{err}")


class Writer:
    """
    Writer class used across program for all sort of writing operation.
    """

    def write_delta(self, data_frame: DataFrame, load_type: str,
                    table_name: str, partition_cols: list, db_name: str, replace_where_condition: str):
        """
        Write Method that allows any dataframe to write into delta format on given target location.
        :param data_frame: Spark Dataframe which needs to be persisted into storage.
        :param file_path: File path where we need to store data.
        :param load_type: Specifies the load type like [append, overwrite]
        :param table_name: target table name
        :param partition_cols: data gets written based on these columns
        :param db_name: catalog.schema_name of the app
        :param replace_where_condition: data gets written only for this combination
        :return:
        """
        try:
            if len(partition_cols) != 0 and len(replace_where_condition) != 0:
                data_frame.write.format("delta").mode(load_type).option("overwriteSchema", "true").\
                    option("replaceWhere", replace_where_condition).partitionBy(*partition_cols).\
                    saveAsTable(f"{db_name}.{table_name}")
            elif len(partition_cols) != 0 and len(replace_where_condition) == 0:
                data_frame.write.format("delta").mode(load_type).option("overwriteSchema", "true"). \
                    partitionBy(*partition_cols).saveAsTable(f"{db_name}.{table_name}")
            else:
                data_frame.write.format("delta").mode(load_type).option("overwriteSchema", "true"). \
                    saveAsTable(f"{db_name}.{table_name}")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config={}, task_config={},
                                           job_config={}, err_msg=err_desc)
            raise Exception(f"{err}")

    def write_delta_merge(self, data_frame: DataFrame, check_primary_keys: list, table_in_delta: DeltaTable,
                          partition_condition: str, check_attribute_keys: list):
        try:
            source_columns = data_frame.columns
            target_columns = table_in_delta.toDF().columns

            # TO DO:UPDATE EXPR BASED ON MERGE COLUMNS VALUE - IF PROVIDED USE THAT ELSE AS IS
            matching_columns = [col for col in source_columns if col in target_columns]

            if len(check_attribute_keys) > 0:
                update_expr = {col: f"src.{col}" for col in check_attribute_keys}
                update_expr.update({'processed_date': 'src.processed_date'})
                insert_expr = {col: f"src.{col}" for col in matching_columns}
            else:
                update_expr = {col: f"src.{col}" for col in matching_columns}
                insert_expr = update_expr

            # CONDITION FOR MERGE WITH RESPECT TO PRIMARY KEYS
            condition = " AND ".join([f'src.{str(i)} = tgt.{str(i)}' for i in check_primary_keys])

            # UPDATE CONDITION FOR PARTITION BY RESOLUTION ISSUE
            if len(partition_condition) > 0:
                condition = condition + " AND " + partition_condition

            table_in_delta.alias("tgt").merge(data_frame.alias("src"), condition=condition). \
                whenMatchedUpdate(set=update_expr).whenNotMatchedInsert(values=insert_expr).execute()

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config={}, task_config={},
                                           job_config={}, err_msg=err_desc)
            raise Exception(f"{err}")

    def watermark_table_update(self, delta_table: DeltaTable, job_id: str, each_src: str,
                               target_table_name: str, src_tbl_latest_dt: str):
        try:
            for attempt in range(RETRIES):
                try:
                    delta_table.update(
                        condition=f"jobId = '{job_id}' and srcTblName = '{each_src}' "
                                  f"and targetTblName ='{target_table_name}' ",
                        set={"lastProcessedDate": f'"{src_tbl_latest_dt}"',
                             "runDate": F.current_date()}
                    )
                    break
                except ConcurrentAppendException as err_desc:
                    if attempt == RETRIES - 1:
                        raise Exception(f"ConcurrentAppendException : {err_desc}")
                    else:
                        time.sleep(CONCURRENT_CONFLICT_SLEEP_TIME)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config={}, task_config={},
                                           job_config={}, err_msg=err_desc)
            raise Exception(f"{err}")

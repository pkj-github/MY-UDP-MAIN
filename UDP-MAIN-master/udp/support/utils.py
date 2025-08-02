"""
Utility Module
"""
from datetime import datetime
from pyspark.sql import SparkSession
from udp.support.constants import *
from traceback import StackSummary
from sys import exc_info


def get_run_time(log_format: str, start_time: datetime, end_time: datetime):
    """
    Gives total runtime in min:sec
    :param log_format: format of the message to be print
    :param start_time: start time of the proecss
    :param end_time: end time of the rpocess
    :return: total runtime in sec or min:sec
    """
    try:
        run_time = end_time - start_time
        total_sec = run_time.total_seconds()
        if log_format == "LOG":
            hours = (total_sec / 3600)
            minute = (total_sec % 3600) // 60
            sec = total_sec % 60
            return f"{int(hours)} hr: {int(minute)}: min: {int(sec)} sec"
        elif log_format == "sec":
            return f"{int(total_sec)} seconds"
    except Exception as err_desc:
        raise err_desc


def get_database_name(mode: str, app_name: str, catalog: str, multi_env: bool, sys: bool = False):
    try:
        database = f"{catalog}.{app_name.upper()}"
        if sys:
            database = f"{database}_SYS"
        if mode in ["DEV", "LOCAL", "UNIT-TEST", "UAT"] and multi_env:
            database = f"{database}_{mode.upper()}"
        elif mode in ["PROD", "VPROD"]:
            database = f"{database}"
        return database
    except Exception as err_desc:
        raise err_desc


def prepare_dataframe(data: list, engine: SparkSession):
    """
    Method to create dataframe out of the generated logs
    :param data: list of dictionaries to be created as dataframe
    :param engine: SparkSession Manager as enginer
    :return: Spark Dataframe Object
    """
    try:
        df = engine.createDataFrame(data=data)
        return df.dropDuplicates()
    except Exception as err_desc:
        raise err_desc


def remove_duplicate(list_of_dicts: list, reference_key: str):
    seen_ids = set()
    unique_list_of_dicts = []

    for d in list_of_dicts:
        if d[reference_key] not in seen_ids:
            # Add the id to the set
            seen_ids.add(d[reference_key])
            # Add the dictionary to the unique list
            unique_list_of_dicts.append(d)

    return unique_list_of_dicts


def ordered_list(list_of_dicts: dict, order_key: str, component_key: str):
    ordered_list_of_dicts = sorted(list_of_dicts, key=lambda x: x[order_key])
    # Extract the 'name' values from the ordered list of dictionaries

    ordered_list = [d[component_key] for d in ordered_list_of_dicts]

    return ordered_list


def error_msg(err_desc):
    error_message = next((msg for key, msg in ERROR_MSGS.items() if key.lower() in err_desc.lower()),
                         "UNKNOWN EXCEPTION, PLEASE CHECK LOGS FOR FURTHER DETAILS")
    return error_message


def get_all_keys(data, parent_key=''):
    keys = []
    if isinstance(data, dict):
        for k, v in data.items():
            full_key = f"{parent_key}.{k}" if parent_key else k
            keys.append(full_key)
            keys.extend(get_all_keys(v, full_key))  # Recursive call
    elif isinstance(data, list):
        for index, item in enumerate(data):
            full_key = f"{parent_key}[{index}]"
            keys.extend(get_all_keys(item, full_key))  # Recursive call
    return keys


def custom_logging_exception(traceback_msg: StackSummary, err_msg: Exception, global_config: dict, task_config: dict,
                             job_config: dict, kpi: str = ""):
    """
    Custom logging Message formation
    :param traceback_msg: exception stack summary
    :param err_msg: detailed message
    :param global_config: global_config if it is present.
    :param task_config: task_config if it is present.
    :param job_config: job_config if it is present.
    :param kpi: can be anything to identify the error
    """
    exception_info = exc_info()
    class_exc = str(exception_info[0])
    msg = str(exception_info[1])

    last_frame = traceback_msg[-1]

    filename = last_frame.filename
    line_number = last_frame.lineno
    line_of_code = last_frame.line

    # KeyError, IndexError Only
    conf = ""
    if "FileName :" in str(err_msg):
        return str(err_msg)
    else:
        if "KeyError" in class_exc:
            msg = msg.replace("'", "")
            if msg in str(get_all_keys(data=task_config)):
                conf = "is missing in config: tasks_config"
            elif msg in str(get_all_keys(data=job_config)):
                conf = "is missing in config: jobs_config"
            elif msg in str(get_all_keys(data=global_config)):
                conf = "is missing in config: global_config"

            err_msg = f"Key: {exception_info[1]} {conf}"

        elif "IndexError" in class_exc:
            line_of_code = str(line_of_code).replace("'", "")
            if "task_config" in line_of_code or "tasks_config" in line_of_code:
                conf = "Check keys/values in tasks_config"
            elif "job_config" in line_of_code or "jobs_config" in line_of_code:
                conf = "Check keys/values in jobs_config"
            elif "global_config" in line_of_code:
                conf = "Check keys/values in global_config"

            err_msg = f"EXCEPTION: {exception_info[1]}. {conf}"

        return f"FOR KPI : {kpi} \n {err_msg}, \n FileName : {filename}, LINE NO: {line_number}, CODE: {line_of_code}"

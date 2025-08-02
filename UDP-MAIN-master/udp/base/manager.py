"""
Manager Module
"""
import os
import yaml
import logging
import requests
from datetime import datetime, timedelta
from pyspark.sql.functions import col
from udp.support.utils import get_database_name

# For DBR >= 13.3 Series
from udp.support.constants import *


class LogManager:
    """
    Console Manager Class used to configure Console Logger.
    """

    def __init__(self, mode: str, app_name: str):
        self.mode = mode
        self.formatter = logging.Formatter(LOG_FORMAT)
        self.app_name = app_name.lower()
        self.logger = logging.getLogger(f"{app_name}")
        self.logger.setLevel("INFO")
        self.c_handler = logging.StreamHandler()
        self.c_handler.setFormatter(self.formatter)
        self.logger.addHandler(self.c_handler)
        self.__writer__ = {"INFO": self.logger.info,
                           "WARN": self.logger.warning,
                           "DEBUG": self.logger.debug,
                           "ERROR": self.logger.error}

    def console_logger(self, mode: str = "INFO"):
        """
        Console Logger that return logger output to console based on input log mode
        :param mode: logger mode
        :return: log message in console
        """
        return self.__writer__[mode.upper()]


class ConfigManager(LogManager):
    """
    Config Manager class that reads all types of configs and keep in memory.
    """

    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool):
        try:
            LogManager.__init__(self, mode=mode, app_name=app_name)
            self.root_path = root_path
            self.db_workspace = db_workspace
            self.global_config = self.read_config(config_name="global_config")
            self.job_config = self.read_config(config_name="jobs_config")
            self.tasks_config = self.read_config(config_name="tasks_config")

        except Exception as err_desc:
            raise Exception(f"FAILURE IN CONFIG MANAGER INITIALIZATION : {err_desc}")

    def read_config(self, config_name: str):
        """
        Read Config files from given path, Currently it supports
        YAML configuration and it allows users to
        only read config file from Windows based PC [or] dbfs file location.
        :param config_name: configuration file name like,
        [default, template, global, job, task, etc...]
        :return: config data as dictionary [JSON]
        """
        try:
            self.console_logger(mode="INFO")(f"READING '{config_name}.yml' FILE")
            complete_file_path = f"{self.root_path}/config/{config_name}.yml"

            with open(complete_file_path, "r", encoding="utf-8") as fstream:
                config_data = yaml.safe_load(fstream)

            return config_data
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD read_config : {err_desc}")

    # TODO: Need to check the feasibility of replacing this
    # with read_config for both Framework/User Config.
    def read_system_config(self, file_path: str, config_name: str):
        """
        Reads Configuration given by Application
        :param file_path: File path where the config file is stored
        :param config_name: configuration file name like, [global, job, task, etc...]
        :return: config data as dictionary [JSON]
        """
        try:
            self.console_logger(mode="INFO")(f"READING '{config_name}.yml' FILE")
            file_path = f"{file_path}/{config_name}.yml"
            with open(file_path, "r", encoding="utf-8") as fstream:
                config_data = yaml.safe_load(fstream)
            return config_data
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : read_system_config {err_desc}")


class SparkSessionManager(ConfigManager):
    """
    Spark Session Managed that used to configure Spark session required for the program
    """

    def __init__(self, app_name: str, root_path: str, mode: str, db_workspace: bool):
        try:
            ConfigManager.__init__(self,
                                   app_name=app_name,
                                   root_path=root_path,
                                   mode=mode,
                                   db_workspace=db_workspace)

            self.engine = self.create_spark_session()
            self.dbutils = self.get_dbutils()
            self.tgt_catalog = "hive_metastore"
            self.uc_enabled = self.global_config["global.properties"]['uc_enabled']
            self.multi_env = self.global_config[self.mode]["multi_env"]
            if self.uc_enabled:
                self.tgt_catalog = self.global_config[self.mode]["catalogs"]["tgt_catalog"]

            # THIS BELOW DATABASE_NAME NEEDS TO BE CHANGED
            self.database_name = get_database_name(mode=mode, app_name=app_name, catalog=self.tgt_catalog,
                                                   multi_env=self.multi_env, sys=False)
            self.console_logger(mode="INFO")("APP DATABASE NAME CREATED")

            self.database_sys_name = get_database_name(mode=mode, app_name=app_name, catalog=self.tgt_catalog,
                                                       multi_env=self.multi_env, sys=False)
            self.console_logger(mode="INFO")("APP SYSTEM DATABASE NAME CREATED")

        except Exception as err_desc:
            raise Exception(f"FAILURE IN SPARK SESSION MANAGER INITIALIZATION: {err_desc}")

    def create_spark_session(self):
        """
        Creates Spark Session and returns it as engine.
        :return: Spark Session Created.
        """
        try:
            profile = self.global_config["databricks.conf"]["profile"]
            # Check version
            if float(os.environ['DATABRICKS_RUNTIME_VERSION']) >= DATABRICKS_UC_RUNTIME:
                from databricks.connect import DatabricksSession
                if not self.db_workspace:
                    from databricks.sdk.core import Config
                    cluster = os.environ['DATABRICKS_CLUSTER_ID']
                    config = Config(profile=profile, cluster_id=cluster)
                    return DatabricksSession.builder.sdkConfig(config=config).getOrCreate()
                else:
                    return DatabricksSession.builder.getOrCreate()
            else:
                from pyspark.sql import SparkSession
                return SparkSession.builder.appName("UDP").getOrCreate()
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : create_spark_session : {err_desc}")

    def get_dbutils(self):
        """
        Created DB-Utils instance for both local/databricks workspace.
        :return:
        """
        try:
            # dbutils = None
            if self.engine.conf.get("spark.databricks.service.client.enabled", "true"):
                from pyspark.dbutils import DBUtils
                dbutils = DBUtils(self.engine)
            else:
                import IPython
                dbutils = IPython.get_ipython().user_ns["dbutils"]
            return dbutils
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : get_dbutils : {err_desc}")

    def get_table_list(self, database):
        """
        Method tto fetch existing list of tables in Databricks Dataframe
        :param database: Database name
        :return: list containing table names
        """
        try:
            tables = [row["tableName"].upper() for row in self.engine.sql(f'SHOW TABLES IN {self.database_sys_name}').collect()]
            return tables
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : get_table_list : {err_desc}")

    def check_job_name_and_get_job_id(self, job_name: str):
        try:
            self.console_logger(mode="INFO")(f"FETCHING JOB ID FOR JOB NAME: {job_name}")
            table_name = DEPLOYMENT_JSON_TABLE

            app_dep_status_logging_df = self.engine.table(f"{self.database_sys_name}.{table_name}")\
                .filter((col("jobName") == job_name) & (col('activeFlag') == 'Y'))

            if app_dep_status_logging_df.isEmpty():
                return {"job_id": "NA", "job_flag": False, "deployment_json": "NA"}
            else:
                job_id = app_dep_status_logging_df.select("jobId").collect()
                deployment_json = app_dep_status_logging_df.select("deploymentJson").collect()
                return {"job_id": job_id[0]["jobId"], "job_flag": True,
                        "deployment_json": deployment_json[0]["deploymentJson"]}

        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : fetch_job_id_deployment_table : {err_desc}")

    def configure_job_name(self, job_name: str):
        try:
            self.console_logger("DEBUG")("CONFIGURING JOB NAME")
            configured_job_name = job_name

            if self.multi_env:
                if self.mode.upper() in ['DEV', 'UNIT-TEST', 'UAT']:
                    configured_job_name = self.mode+"-"+job_name
                elif self.mode.upper() in ['PROD', 'VPROD']:
                    configured_job_name = job_name
                else:
                    raise Exception(f"INCORRECT MODE PROVIDED")

            return configured_job_name

        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD: configure_job_name :{err_desc}")

    def client_modified_path(self, file_path: str):
        try:
            self.console_logger("DEBUG")("UPDATING MODE IN PATH")
            new_path = file_path

            if self.multi_env:
                if self.mode.upper() in ['DEV', 'UNIT-TEST', 'UAT']:
                    new_path = file_path.format(app_name=self.app_name, mode=self.mode)
                elif self.mode.upper() in ['PROD', 'VPROD']:
                    new_path = file_path.format(app_name=self.app_name, mode="")
            else:
                new_path = file_path.format(app_name=self.app_name, mode="")

            norm_path = os.path.normpath(new_path)
            norm_path = norm_path.replace("\\", "/")

            return norm_path

        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD: client_modified_path :{err_desc}")

    def get_job_name(self, job_name: str):
        try:
            if job_name.startswith(self.mode):
                new_name = job_name[len(self.mode) + 1:]
            else:
                new_name = job_name

            return new_name

        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : get_job_name : {err_desc}")


class DBSessionManager(SparkSessionManager):
    """
    DBSession manager
    """

    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool):
        SparkSessionManager.__init__(self,
                                     mode=mode,
                                     app_name=app_name,
                                     root_path=root_path,
                                     db_workspace=db_workspace)

        try:
            self.console_logger("INFO")("FETCHING CREDENTIALS")
            # Environment Variables
            self._tenant_id = os.environ["TENANT_ID"]
            self._client_id = os.environ["CLIENT_ID"]
            self._client_name = os.environ["CLIENT_NAME"]
            self._client_secret = os.environ["CLIENT_SECRET"]
            self._db_instance = os.environ["DB_INSTANCE_URI"]

            # Constant & Update Variables
            self._scope = ADB_SCOPE
            self._token_url = AAD_TOKEN_URL.format(self._tenant_id)
            self._response = self.generate_bearer_token()
            self._api_token = self._response["access_token"]
            self._expires = datetime.now() + timedelta(seconds=self._response["expires_in"])
        except Exception as err_desc:
            raise Exception(f"FAILURE IN DB SESSION MANAGER INITIALIZATION:  {err_desc}")

    def generate_bearer_token(self):
        """
        Method that generated bearer token for authentication.
        :return: session response
        """
        try:
            self.console_logger("INFO")("GENERATING ACCESS TOKEN")
            payload = {"client_id": self._client_id,
                       "grant_type": "client_credentials",
                       "scope": self._scope,
                       "client_secret": self._client_secret}

            payload = "&".join([f"{key}={value}" for key, value in payload.items()])

            headers = {"Content-Type": "application/x-www-form-urlencoded"}

            response = requests.request("GET", self._token_url, headers=headers, data=payload)
            if "error" in response.json().keys():
                raise Exception(response.json())
            return response.json()
        except Exception as err_desc:
            raise Exception(f"FAILURE IN METHOD : generate_bearer_token : {err_desc}")

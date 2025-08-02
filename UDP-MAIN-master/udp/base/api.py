import json
import requests
import traceback

from udp.base.manager import DBSessionManager
from udp.support.constants import *
from sys import exc_info
from udp.support.utils import custom_logging_exception


class JobsAPI(DBSessionManager):
    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool):
        DBSessionManager.__init__(self, mode=mode, app_name=app_name, root_path=root_path,
                                  db_workspace=db_workspace)

    def _build_api_url(self, version: float = 2.0):
        try:
            return ADB_API_URL.format(self._db_instance, version)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="BUILD API")
            raise Exception(f"{err}")

    def job_name_exists_in_adb(self, job_name: str):
        try:
            self.console_logger("INFO")("FETCHING JOB_NAME SPECIFIC DETAILS FROM ADB")
            job_exists_flag = False

            api_url = f"{self._build_api_url(version=2.2)}/jobs/list"

            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {self._api_token}"}

            data = {
                "name": job_name
            }

            response = requests.request("GET", api_url, headers=headers, data=json.dumps(data))

            if "jobs" in response.json().keys():
                job_exists_flag = True

            self.console_logger("INFO")(f"JOB : {job_name}, EXISTS in ADB: {job_exists_flag}")
            return job_exists_flag

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def job_config_exists(self, job_name: str):
        try:
            self.console_logger("INFO")(f"CHECKING IN JOB-CONFIG")
            return any(True for job in self.job_config["jobs"] if job["name"] == job_name and job["is_active"] is True)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def get_job_id(self, job_name: str):
        try:
            self.console_logger("INFO")(f"FETCHING JOB ID")
            job_id = None

            api_url = f"{self._build_api_url(version=2.2)}/jobs/list"

            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {self._api_token}"}

            data = {
                "name": job_name
            }

            response = requests.request("GET", api_url, headers=headers, data=json.dumps(data))

            if "jobs" in response.json().keys():
                job_id = response.json()["jobs"][0]["job_id"]

            return job_id
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def check_job_run_status(self, job_name: str):
        try:
            job_id = self.get_job_id(job_name)

            if job_id is not None:
                job_run_config = {"job_id": job_id, "active_only": "true"}
                api_url = f"{self._build_api_url(version=2.2)}/jobs/runs/list"

                headers = {"Content-Type": "application/json",
                           "Authorization": f"Bearer {self._api_token}"}

                data = json.dumps(job_run_config)
                response = requests.request("GET", api_url, headers=headers, data=data)

                if len(response.json()) != 0 and "runs" in response.json().keys():
                    return True
                else:
                    return False
            return False

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def delete_api(self, job_id: str):
        try:
            self.console_logger("INFO")(f"DELETE JOB API TRIGGER STARTED")

            job_id_data = {"job_id": job_id}
            api_url = f"{self._build_api_url(version=2.2)}/jobs/delete"

            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {self._api_token}"}

            data = json.dumps(job_id_data)
            response = requests.request("POST", api_url, headers=headers, data=data)

            if str(response.status_code) == "200":
                self.console_logger("INFO")(f"JOB ID : {job_id} DELETED SUCCESSFULLY!")
            else:
                raise Exception(f"JOB ID : {job_id} DELETE UNSUCCESSFUL :\n{response.json()}")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="DELETE JOB")
            raise Exception(f"{err}")


# TODO : TO BE DEVELOPED FOR ACCESSING DATABRICKS WORKSPACE APIS

class WorkspaceAPI(DBSessionManager):
    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool):
        DBSessionManager.__init__(self, mode=mode, app_name=app_name, root_path=root_path, db_workspace=db_workspace)


# TODO : TO BE DEVELOPED FOR ACCESSING DATABRICKS COMPUTE APIS

class ComputeAPI(DBSessionManager):
    def __init__(self, mode: str, app_name: str, root_path: str, db_workspace: bool):
        DBSessionManager.__init__(self, mode=mode, app_name=app_name, root_path=root_path, db_workspace=db_workspace)

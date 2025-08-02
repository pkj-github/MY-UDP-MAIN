"""
Runner Module
"""
import json
import time
import requests
import traceback

from sys import exc_info
from udp.support.constants import BREAK_POINT_FOR_JOB_RUN_CHECK, SLEEP_TIME
from udp.base.logger import LogJobsRunner
from udp.support.utils import custom_logging_exception


class DBJobsRunner(LogJobsRunner):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str,  db_workspace: bool = True):
        try:
            LogJobsRunner.__init__(self, mode=mode, app_name=app_name, root_path=root_path,
                                   current_user=current_user, db_workspace=db_workspace)

        except Exception as err_desc:
            self.console_logger(mode="ERROR")(f"FAILURE IN DB JOBS RUNNER INITIALIZATION : {err_desc}")
            raise f"FAILURE IN DB JOBS RUNNER INITIALIZATION : {err_desc}"

    def trigger_job(self, job_name: str, job_id: str):
        try:
            job_run_config = {"job_id": job_id}
            api_url = f"{self._build_api_url(version=2.2)}/jobs/run-now"

            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {self._api_token}"}

            data = json.dumps(job_run_config)
            response = requests.request("POST", api_url, headers=headers, data=data)

            if len(response.json()) != 0 and "run_id" in response.json().keys():
                self.console_logger("INFO")(
                    f"JOB '{job_name}' TRIGGERED SUCCESSFULLY WITH RUN_ID : " + str(response.json()['run_id']))
                run_id = str(response.json()['run_id'])
            else:
                raise Exception(f"JOB TRIGGER FAILED DUE TO:\n{response.json()}")

            return run_id

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="TRIGGER JOB")
            raise Exception(f"{err}")

    def run_job(self, job_name: str):
        try:
            self.console_logger("INFO")(f"RUNNING JOB :\n{self.configure_job_name(job_name=job_name)}")
            flag = 0

            job_config_exists = self.job_config_exists(job_name=job_name)
            db_job_exists = self.job_name_exists_in_adb(job_name=self.configure_job_name(job_name=job_name))
            existing_run_status = self.check_job_run_status(job_name=self.configure_job_name(job_name=job_name))
            job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(job_name=self.configure_job_name(
                                                                                 job_name=job_name))

            job_id = job_name_check_and_get_job_id["job_id"]

            if job_name == self.app_name.upper() + "-ADHOC-RUNNER":
                job_config_exists = True

            if not db_job_exists:
                raise Exception(f"JOB '{self.configure_job_name(job_name=job_name)}' DOES NOT EXISTS")

            while existing_run_status:
                self.console_logger(mode="INFO")(f"flag: {flag}, existing_run_status: {existing_run_status}")
                if flag == BREAK_POINT_FOR_JOB_RUN_CHECK:
                    self.console_logger(mode="INFO")("In break time")
                    break
                time.sleep(SLEEP_TIME)
                existing_run_status = self.check_job_run_status(job_name=self.configure_job_name(job_name=job_name))
                flag = flag + 1

            if job_config_exists and db_job_exists and job_name_check_and_get_job_id["job_flag"] and not existing_run_status:
                run_id = self.trigger_job(job_name=self.configure_job_name(job_name=job_name), job_id=job_id)

                self.write_log_job_runner(job_name=self.configure_job_name(job_name=job_name),
                                          run_id=run_id, job_id=job_id,
                                          status="S", message="JOB TRIGGERED SUCCESSFULLY")
            else:
                self.console_logger("INFO")(f"JOB '{self.configure_job_name(job_name=job_name)}'NOT ACTIVE "
                                            f"IN CONFIG (OR) NOT PRESENT IN METADATA")
                raise Exception(f"JOB '{self.configure_job_name(job_name=job_name)}' NOT ACTIVE IN "
                                f"CONFIG (OR) NOT PRESENT IN METADATA")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            self.write_log_job_runner(job_name=self.configure_job_name(job_name=job_name), run_id="NA", job_id="NA",
                                      status="F", message=f"TRIGGER JOB FAILURE:\n{err}")
            raise Exception(f"FAILURE IN run_job:\n MESSAGE: {err_desc}, TRACEBACK_MSG: \n{err}")

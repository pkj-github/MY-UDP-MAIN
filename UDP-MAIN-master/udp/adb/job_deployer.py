import datetime
import json
import time
import requests
import os
import traceback

from udp.support.constants import *
from sys import exc_info
from udp.adb.job_generator import EtlJobGenerator
from udp.support.utils import custom_logging_exception


class DBEtlJobsDeploy(EtlJobGenerator):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str,
                 db_workspace: bool = True):
        EtlJobGenerator.__init__(self, mode=mode, app_name=app_name,
                                 root_path=root_path, current_user=current_user, db_workspace=db_workspace)

    def get_all_job_names(self):
        """
         param : job_config : all the job_config
         returns job names present in the config
        """
        try:
            self.console_logger("INFO")("GETTING ALL JOB NAMES FROM JOB CONFIG")
            job_name_list = [job["name"] for job in self.job_config["jobs"] if job["is_active"]]

            return job_name_list

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc, kpi="ALL JOB NAME METHOD")
            raise Exception(f"{err}")

    def get_task_group(self, job_name: str):
        """
        param : job_name provide job_name
        returns task_group in order to access all task-config in that task-group.
        """
        try:
            self.console_logger("INFO")(f"GETTING TASK GROUP FROM JOB CONFIG for JOB: {job_name}")
            task_group = None
            for job in self.job_config['jobs']:
                if job_name == job['name']:
                    task_group = job['task_group']
            return task_group

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def create_or_reset_job(self, job_name: str, task_group: str, job_id: str, adhoc_task_names: str = None,
                            email_notifications: dict = None, custom_props: str = None, reset: bool = False):
        try:
            if reset:
                job_id = job_id
            else:
                job_id = None

            self.console_logger("INFO")(f"{'RESETTING' if reset else 'CREATING'} "
                                        f"JOB: '{job_id if reset else self.configure_job_name(job_name=job_name)}'")

            if adhoc_task_names is None:
                job_config = self.generate_job_config(job_name=job_name, task_group=task_group)
            else:
                job_config = self.generate_adhoc_job_config(job_name=job_name, task_group=task_group,
                                                            adhoc_task_names=adhoc_task_names,
                                                            email_notifications=email_notifications,
                                                            custom_props=custom_props)
            if reset:
                job_config_updated = {"job_id": job_id,
                                      "new_settings": job_config}
                api_url = f"{self._build_api_url(version=2.2)}/jobs/reset"
            else:
                job_config_updated = job_config
                api_url = f"{self._build_api_url(version=2.2)}/jobs/create"

            headers = {"Content-Type": "application/json",
                       "Authorization": f"Bearer {self._api_token}"}

            data = json.dumps(job_config_updated)

            response = requests.request("POST", api_url, headers=headers, data=data)

            if len(response.json()) != 0 and reset:
                raise Exception(f"{response.json()}")
            elif len(response.json()) != 0 and not reset and "job_id" not in response.json().keys():
                raise Exception(f"{response.json()}")
            else:
                self.console_logger("INFO")(f"JOB '{self.configure_job_name(job_name=job_name)}' "
                                            f"{'RESETTED' if reset else 'CREATED'} SUCCESSFULLY.")
                job_id = response.json()['job_id'] if not reset else job_id

            return {"status": "SUCCESS", "deployment_json": str(data), "job_id": job_id}

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            return {"status": f"FAILURE IN METHOD : create_or_reset_job: {'RESET' if {reset} else 'CREATE'} \n{err}"}

    def deploy_job(self, job_name: str, all_deploy: bool = False):
        try:
            job_name = job_name.strip()
            job_names = job_name.split(",")

            # GET ALL JOB NAMES FOR JOB_CONFIG
            if len(job_names) == 1 and job_names[0].upper() == "ALL":
                # CHECK IF ALL JOB DEPLOY IS PERMITTED OR NOT
                if not all_deploy:
                    raise Exception(f"ALL JOBS DEPLOY IS NOT PERMITTED. PLEASE CHECK WITH PRODUCT LEAD.")
                job_names = self.get_all_job_names()

            # Check if job contains a list of ADHOC similar names
            result = [job_name for job_name in job_names if any(search in job_name for search in ADHOC_CHECK)]

            if len(result) != 0:
                raise Exception(f"JOB NAME CONTAINS RESTRICTED KEYWORDS {ADHOC_CHECK}")

            for _job in job_names:
                flag = 0
                job_name = _job.strip()
                task_group = self.get_task_group(job_name=job_name)

                job_config_exists = self.job_config_exists(job_name=job_name)
                db_job_exists = self.job_name_exists_in_adb(job_name=self.configure_job_name(job_name=job_name))
                existing_status = self.check_job_run_status(job_name=self.configure_job_name(
                    job_name=job_name))
                job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(
                    job_name=self.configure_job_name(job_name=job_name))

                job_id = job_name_check_and_get_job_id["job_id"]

                while existing_status:
                    if flag == BREAK_POINT_FOR_JOB_RUN_CHECK:
                        break
                    time.sleep(SLEEP_TIME)
                    existing_status = self.check_job_run_status(
                        job_name=self.configure_job_name(job_name=job_name))
                    flag = flag + 1

                message = {}
                reset = False
                if job_config_exists and db_job_exists and \
                        job_name_check_and_get_job_id['job_flag'] and not existing_status:
                    reset = True
                    self.console_logger("INFO")(f"job_config_exists: {job_config_exists}, "
                                                f"db_job_exists: {db_job_exists}, "
                                                f"job_name_check_and_get_job_id['job_flag']: "
                                                f"{job_name_check_and_get_job_id['job_flag']}, "
                                                f"existing_running_status: {existing_status}")
                    message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                       job_id=job_id, reset=True)
                elif job_config_exists and not db_job_exists and \
                        not job_name_check_and_get_job_id['job_flag'] and not existing_status:
                    self.console_logger("INFO")(f"job_config_exists: {job_config_exists}, "
                                                f"db_job_exists: {db_job_exists}, "
                                                f"job_name_check_and_get_job_id['job_flag']: "
                                                f"{job_name_check_and_get_job_id['job_flag']}, "
                                                f"existing_running_status: {existing_status}")
                    message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                       job_id=job_id, reset=False)
                elif job_config_exists and not db_job_exists and \
                        job_name_check_and_get_job_id['job_flag'] and not existing_status:
                    self.console_logger("INFO")(f"job_config_exists: {job_config_exists}, "
                                                f"db_job_exists: {db_job_exists}, "
                                                f"job_name_check_and_get_job_id['job_flag']: "
                                                f"{job_name_check_and_get_job_id['job_flag']}, "
                                                f"existing_running_status: {existing_status}")
                    self.reset_metadata_for_job(job_name=self.configure_job_name(job_name=job_name), job_id=job_id
                                                , task_group=task_group)
                    message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                       job_id=job_id, reset=False)
                elif job_config_exists and db_job_exists and \
                        not job_name_check_and_get_job_id['job_flag'] and not existing_status:
                    self.console_logger("INFO")(f"job_config_exists: {job_config_exists}, "
                                                f"db_job_exists: {db_job_exists}, "
                                                f"job_name_check_and_get_job_id['job_flag']: "
                                                f"{job_name_check_and_get_job_id['job_flag']}, "
                                                f"existing_running_status: {existing_status}")
                    message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                       job_id=job_id, reset=False)
                else:
                    self.console_logger("ERROR")(f"FAILURE : JOB IS ALREADY RUNNING IN DATABRICKS (OR)"
                                                 f"JOB DOES NOT EXISTS (OR) JOB NOT ACTIVE IN CONFIG"
                                                 f"(OR) JOB MANUALLY CREATED IN DB ")

                    message['status'] = "FAILURE : JOB IS ALREADY RUNNING IN DATABRICKS (OR)" \
                                        " JOB DOES NOT EXISTS (OR) JOB NOT ACTIVE IN CONFIG (OR)" \
                                        " JOB MANUALLY CREATED IN DB "

                if 'FAILURE' in message['status']:
                    raise Exception(message['status'])
                elif 'SUCCESS' in message['status']:
                    self.console_logger("INFO")(f"JOB '{self.configure_job_name(job_name=job_name)}' DEPLOYED "
                                                f"SUCCESSFULLY.")

                    if reset and str(job_name_check_and_get_job_id['deployment_json']) == str(
                            message['deployment_json']):
                        self.write_log_job_template(table_name=DEPLOYMENT_JSON_TABLE,
                                                    deployment_json=str(message['deployment_json']),
                                                    job_id=message['job_id'], job_name=self.configure_job_name(
                                                        job_name=job_name), task_group=task_group,
                                                    status_message="NO CHANGE IN DEPLOYED JSON")
                    else:
                        self.write_log_job_template(table_name=DEPLOYMENT_JSON_TABLE,
                                                    deployment_json=str(message['deployment_json']),
                                                    job_id=message['job_id'], job_name=self.configure_job_name(
                                                        job_name=job_name),
                                                    task_group=task_group,
                                                    status_message="DEPLOYED SUCCESSFULLY")

                    self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status='S',
                                                  job_id=message['job_id'], message=message['status'],
                                                  job_name=self.configure_job_name(job_name=job_name),
                                                  task_group=task_group)
                else:
                    raise Exception(f"JOB ERROR FOR : {self.configure_job_name(job_name=job_name)}\n"
                                    f" WITH MESSAGE: {message['status']}")

            return True

        except Exception as err_desc:
            self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status='F',
                                          job_id="NA", message=f"DEPLOY JOB FAILURE:\n{err_desc}",
                                          job_name=self.configure_job_name(job_name=job_name),
                                          task_group="NA")
            raise Exception(f"{err_desc}")

    def deploy_adhoc_job(self, task_group: str, adhoc_task_names: str,
                         app_name: str, email_notifications: str, custom_props: str):
        """
        A method to deploy adhoc jobs
        """
        try:
            flag = 0
            self.console_logger("INFO")(f"IN DEPLOY ADHOC JOB PROCESS")

            job_name = app_name + "-ADHOC-RUNNER"

            email_notifications = json.loads(email_notifications.replace("'", "\""))

            db_job_exists = self.job_name_exists_in_adb(job_name=self.configure_job_name(job_name=job_name))

            existing_status = self.check_job_run_status(job_name=self.configure_job_name(job_name=job_name))
            job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(
                job_name=self.configure_job_name(job_name=job_name))
            job_id = job_name_check_and_get_job_id["job_id"]

            while existing_status:
                if flag == BREAK_POINT_FOR_JOB_RUN_CHECK:
                    break
                time.sleep(SLEEP_TIME)
                existing_status = self.check_job_run_status(
                    job_name=self.configure_job_name(job_name=job_name))
                flag = flag + 1

            message = {}
            reset = False

            if db_job_exists and job_name_check_and_get_job_id['job_flag'] and not existing_status:
                reset = True
                self.console_logger("INFO")(f"db_job_exists: {db_job_exists}, "
                                            f"job_name_check_and_get_job_id['job_flag']: "
                                            f"{job_name_check_and_get_job_id['job_flag']}, "
                                            f"existing_running_status: {existing_status}")
                message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                   job_id=job_id, adhoc_task_names=adhoc_task_names,
                                                   email_notifications=email_notifications,
                                                   custom_props=custom_props, reset=True)
            elif not db_job_exists and not job_name_check_and_get_job_id['job_flag'] and not existing_status:
                self.console_logger("INFO")(f"db_job_exists: {db_job_exists}, "
                                            f"job_name_check_and_get_job_id['job_flag']: "
                                            f"{job_name_check_and_get_job_id['job_flag']}, "
                                            f"existing_running_status: {existing_status}")

                message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                   job_id=job_id, adhoc_task_names=adhoc_task_names,
                                                   email_notifications=email_notifications,
                                                   custom_props=custom_props,
                                                   reset=False)
            elif not db_job_exists and job_name_check_and_get_job_id['job_flag'] and not existing_status:
                self.console_logger("INFO")(f"db_job_exists: {db_job_exists}, "
                                            f"job_name_check_and_get_job_id['job_flag']: "
                                            f"{job_name_check_and_get_job_id['job_flag']}, "
                                            f"existing_running_status: {existing_status}")

                self.reset_metadata_for_job(job_name=self.configure_job_name(job_name=job_name), job_id=job_id
                                            , task_group=task_group)
                message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                   job_id=job_id, adhoc_task_names=adhoc_task_names,
                                                   email_notifications=email_notifications,
                                                   custom_props=custom_props,
                                                   reset=False)
            elif db_job_exists and not job_name_check_and_get_job_id['job_flag'] and not existing_status:
                self.console_logger("INFO")(f"db_job_exists: {db_job_exists}, "
                                            f"job_name_check_and_get_job_id['job_flag']: "
                                            f"{job_name_check_and_get_job_id['job_flag']}, "
                                            f"existing_running_status: {existing_status}")

                message = self.create_or_reset_job(job_name=job_name, task_group=task_group,
                                                   job_id=job_id, adhoc_task_names=adhoc_task_names,
                                                   email_notifications=email_notifications,
                                                   custom_props=custom_props,
                                                   reset=False)
            else:
                self.console_logger("INFO")(f"FAILURE : JOB ALREADY RUNNING (OR) JOB DOES NOT EXISTS IN"
                                            f" DB (OR) JOB MANUALLY CREATED IN DB")
                message['status'] = f"FAILURE : JOB ALREADY RUNNING (OR) JOB DOES NOT EXISTS IN " \
                                    f"DB (OR) JOB MANUALLY CREATED IN DB"

            if 'FAILURE' in message['status']:
                raise Exception(message['status'])
            elif 'SUCCESS' in message['status']:
                self.console_logger("INFO")(f"JOB '{self.configure_job_name(job_name=job_name)}' DEPLOYED SUCCESSFULLY.")

                if reset and str(job_name_check_and_get_job_id['deployment_json']) == str(message['deployment_json']):
                    self.write_log_job_template(table_name=DEPLOYMENT_JSON_TABLE,
                                                deployment_json=str(message['deployment_json']),
                                                job_id=message['job_id'], job_name=self.configure_job_name(
                                                    job_name=job_name),
                                                task_group=task_group,
                                                status_message="NO CHANGE IN DEPLOYED JSON")
                else:
                    self.write_log_job_template(table_name=DEPLOYMENT_JSON_TABLE,
                                                deployment_json=str(message['deployment_json']),
                                                job_id=message['job_id'], job_name=self.configure_job_name(
                                                    job_name=job_name),
                                                task_group=task_group,
                                                status_message="DEPLOYED SUCCESSFULLY")

                self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status='S',
                                              job_id=message['job_id'], message=message['status'],
                                              job_name=self.configure_job_name(job_name=job_name),
                                              task_group=task_group)
            else:
                raise Exception(f"DEPLOY ADHOC JOB ERROR FOR : {self.configure_job_name(job_name=job_name)}\n "
                                f"WITH MESSAGE: {message['status']}")

            return True

        except Exception as err_desc:
            self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status='F',
                                          job_id="NA", message=f"DEPLOY ADHOC JOB FAILURE:\n{err_desc}",
                                          job_name=self.configure_job_name(job_name=app_name + "-ADHOC-RUNNER"),
                                          task_group=task_group)
            raise Exception(f"{err_desc}")

    def set_permission(self, job_name: str, permission_required: str, user_group: str):
        try:
            self.console_logger("INFO")(f"SET JOB PERMISSION STARTED:")
            job_name = job_name.strip()
            job_names = job_name.split(",")

            # GET ALL JOB NAMES FOR JOB_CONFIG
            if len(job_names) == 1 and job_names[0].upper() == "ALL":
                job_names = self.get_all_job_names()

            for _job in job_names:
                job_name = _job.strip()

                # JOB DETAILS FROM METADATA TABLE
                job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(job_name=self.configure_job_name(
                    job_name=job_name))

                # JOB ID
                job_id = job_name_check_and_get_job_id["job_id"]

                api_url = f"{self._build_api_url()}/permissions/jobs/{job_id}"

                headers = {"Content-Type": "application/json",
                           "Authorization": f"Bearer {self._api_token}"}

                job_config_updated = {
                    "access_control_list": [
                        {
                            "service_principal_name": os.environ["CLIENT_ID"],
                            "permission_level": "IS_OWNER"
                        },
                        {
                            "group_name": user_group,
                            "permission_level": permission_required
                        }
                    ]
                }

                data = json.dumps(job_config_updated)

                response = requests.request("PUT", api_url, headers=headers, data=data)

                self.console_logger("INFO")(response.status_code)

                self.console_logger("INFO")(f"response.status_code: {response.status_code} . "
                                            f"job_names: {job_name} . job_id: {job_id}")
                self.console_logger("INFO")(f"SET JOB PERMISSION COMPLETED")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f" FAILURE IN METHOD: set_permission {err}")

    def delete_job(self, job_name: str):
        try:
            job_name = job_name.strip()
            job_names = job_name.split(",")

            job_id_list = []

            # GET ALL JOB NAMES FOR JOB_CONFIG
            if len(job_names) == 1 and job_names[0].upper() == "ALL":
                job_names = self.get_all_job_names()

            for _job in job_names:
                self.console_logger("INFO")(f"DELETE JOB STARTED:")
                job_name = _job.strip()
                task_group = self.get_task_group(job_name=job_name)

                # JOB DETAILS FROM METADATA TABLE
                job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(job_name=self.configure_job_name(
                    job_name=job_name))

                # JOB ID
                job_id = job_name_check_and_get_job_id["job_id"]

                if job_id != "NA":
                    self.delete_api(job_id=job_id)
                    self.metadata_update_for_delete_job(job_name=self.configure_job_name(
                        job_name=job_name), job_id=job_id, task_group=task_group)
                    job_id_list.append(job_id)

            self.console_logger("INFO")(f"JOBS DELETED:\n{job_id_list}")

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config={},
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            self.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE, status='F',
                                          job_id="NA", message=f"DELETE JOB FAILURE:\n{err_desc}",
                                          job_name=self.configure_job_name(job_name=job_name),
                                          task_group="NA")
            raise Exception(f"FAILURE IN METHOD : delete_job : {err}")


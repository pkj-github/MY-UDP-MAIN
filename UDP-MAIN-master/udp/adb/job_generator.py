"""
engine class
"""
import os
import copy
import traceback
from sys import exc_info
from udp.base.logger import LogJobsDeployer
from udp.support.utils import custom_logging_exception


class ClusterGenerator(LogJobsDeployer):
    """
    Cluster Generator will be used across program to generate cluster config for the job.
    """

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str, db_workspace: bool):
        try:

            path = os.path.abspath(__file__)
            dir_path = os.path.dirname(path)
            LogJobsDeployer.__init__(self,
                                     mode=mode,
                                     app_name=app_name,
                                     root_path=root_path,
                                     current_user=current_user,
                                     db_workspace=db_workspace)
            self.defaults = self.read_system_config(file_path=f"{dir_path}/../../config",
                                                    config_name="defaults")
            self.templates = self.read_system_config(file_path=f"{dir_path}/../../config",
                                                     config_name="templates")
            self.info = self.read_system_config(file_path=f"{dir_path}/../../config", config_name="info")

        except Exception as err_desc:
            raise Exception(f"FAILURE IN CLUSTER GENERATOR INITIALIZATION:  {err_desc}")

    def get_job_configuration(self, job_name: str):
        """
        Gets job configuration
        :param job_name: Input job name for which config needs to be generated
        :return: job configuration as dictionary
        """
        try:
            job_config = [job for job in self.job_config["jobs"] if job["name"] == job_name][0]
            return job_config
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def get_default(self, default_group: str, key: str):
        """
        Get Config defaults from VISION defaults
        :param default_group: name of the default group.
        :param key: Key that fetches default configuration from the group.
        :return: default config as dictionary
        """
        try:
            defaults = [default[key] for default in self.defaults[default_group]
                        if key in default.keys()][0]

            return defaults
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="FETCHING DEFAULT TEMPLATE")
            raise Exception(f"{err}")

    def generate_cluster_defaults(self, job_name: str, adhoc_task_names: str):
        """
        Method that generates Cluster defaults for the job
        :param job_name: Input job name for which config needs to be generated
        :return: cluster defaults as dictionary
        """
        try:
            self.console_logger(mode="INFO")(f"GENERATING CLUSTER DEFAULTS: {job_name}")

            # Read Cluster Defaults
            if adhoc_task_names is None:
                job_config = self.get_job_configuration(job_name=job_name)
                cluster_defaults = self.get_default(default_group="clusters_default",
                                                    key=job_config["job_clusters"]["template"])
                cluster_defaults = copy.deepcopy(cluster_defaults)

                # Prepare Overrides
                overrides = {
                    "udp_job_name": self.configure_job_name(job_name=job_name),
                    "app-run-group": job_config["tags"]["run_group"]
                }
                # Throws error if defaults not found for given job type.
                if not cluster_defaults:
                    raise TypeError(f"GIVEN CLUSTER TYPE '{job_config['job_clusters']['template']}' "
                                    f"NOT FOUND IN DEFAULTS, SUPPORTED ARE "
                                    "['shared_job_cluster']")

            else:
                cluster_defaults = self.get_default(default_group="clusters_default",
                                                    key='shared_job_cluster')
                cluster_defaults = copy.deepcopy(cluster_defaults)

                # Prepare Overrides
                overrides = {
                    "udp_job_name": self.configure_job_name(job_name=job_name),
                    "app-run-group": "ADHOC-JOB"
                }

            sys_props = {f"{k}".replace("_", "-"): v
                         for k, v in self.global_config["system.properties"]["tags"].items()}

            overrides = {**overrides, **sys_props}

            # Replace Dynamic Values
            spark_properties = {}
            spark_properties.update(cluster_defaults["spark_conf"])
            spark_properties.update(self.global_config["spark.conf"])

            cluster_defaults["cluster_name"] = cluster_defaults["cluster_name"].format(**overrides)
            cluster_defaults["custom_tags"] = overrides
            cluster_defaults["spark_conf"] = spark_properties

            if adhoc_task_names is None and "job_cluster_config" in job_config.keys():
                cluster_defaults["spark_version"] = job_config["job_cluster_config"]["spark_version"] \
                    if "spark_version" in job_config["job_cluster_config"].keys() \
                    else self.global_config["global.properties"]["job_cluster_config"]["spark_version"]
                cluster_defaults["node_type_id"] = job_config["job_cluster_config"]["node_type_id"] \
                    if "node_type_id" in job_config["job_cluster_config"].keys() \
                    else self.global_config["global.properties"]["job_cluster_config"]["node_type_id"]
                cluster_defaults["driver_node_type_id"] = job_config["job_cluster_config"]["driver_node_type_id"] \
                    if "driver_node_type_id" in job_config["job_cluster_config"].keys() \
                    else self.global_config["global.properties"]["job_cluster_config"]["driver_node_type_id"]
                cluster_defaults["autoscale"] = job_config["job_cluster_config"]["autoscale"] \
                    if "autoscale" in job_config["job_cluster_config"].keys() \
                    else self.global_config["global.properties"]["job_cluster_config"]["autoscale"]
            else:
                cluster_defaults["spark_version"] = self.global_config["global.properties"]["job_cluster_config"]["spark_version"] \
                    if "spark_version" in self.global_config["global.properties"]["job_cluster_config"].keys() \
                    else cluster_defaults["spark_version"]
                cluster_defaults["node_type_id"] = self.global_config["global.properties"]["job_cluster_config"]["node_type_id"] \
                    if "node_type_id" in self.global_config["global.properties"]["job_cluster_config"].keys() \
                    else cluster_defaults["node_type_id"]
                cluster_defaults["driver_node_type_id"] = self.global_config["global.properties"]["job_cluster_config"]["driver_node_type_id"] \
                    if "driver_node_type_id" in self.global_config["global.properties"]["job_cluster_config"].keys() \
                    else cluster_defaults["driver_node_type_id"]
                cluster_defaults["autoscale"] = self.global_config["global.properties"]["job_cluster_config"]["autoscale"] \
                    if "autoscale" in self.global_config["global.properties"]["job_cluster_config"].keys() \
                    else cluster_defaults["autoscale"]

            return cluster_defaults
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def prepare_cluster_config(self, template: dict, actuals: dict, defaults: dict):
        """
        Method that prepared cluster config from template & defaults.
        :param template: config template as dictionary
        :param actuals: actual values from VISION client
        :param defaults: default values as dictionary from VISION main.
        :return: filled template as Dictionary.
        """
        try:
            self.console_logger(mode="INFO")("PREPARING CLUSTER CONFIG")

            if len(actuals) != 0:
                for prop, value in template.items():
                    if not prop == "new_cluster":
                        overrides = {**actuals,
                                     **{k: v for k, v in defaults.copy().items()
                                        if k not in actuals.keys()}}
                        template[prop] = value.format(**overrides)
                    elif prop == "new_cluster":
                        for sub_prop, sub_value in template[prop].items():
                            if "new_cluster" in actuals.keys():
                                sub_overrides = {**actuals["new_cluster"],
                                                 **{k: v for k, v in defaults["new_cluster"].items()
                                                    if k not in actuals["new_cluster"].keys()}}
                            else:
                                sub_overrides = defaults

                            if not isinstance(sub_overrides[sub_prop], dict):
                                template[prop][sub_prop] = sub_value.format(**sub_overrides)
                            else:
                                template[prop][sub_prop] = sub_overrides[sub_prop]
            else:
                for prop, value in template.items():
                    if not prop == "new_cluster":
                        overrides = {**{k: v for k, v in defaults.copy().items()}}
                        template[prop] = value.format(**overrides)
                    elif prop == "new_cluster":
                        for sub_prop, sub_value in template[prop].items():
                            if "new_cluster" in actuals.keys():
                                sub_overrides = {**{k: v for k, v in defaults["new_cluster"].items()}}
                            else:
                                sub_overrides = defaults

                            if not isinstance(sub_overrides[sub_prop], dict):
                                template[prop][sub_prop] = sub_value.format(**sub_overrides)
                            else:
                                template[prop][sub_prop] = sub_overrides[sub_prop]

            return template
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="PREPARE CLUSTER CONFIG")
            raise Exception(f"{err}")

    def generate_cluster_config(self, job_name: str, adhoc_task_names: str = None):
        """
        Method that generates Cluster config for the job
        :param job_name: Input job name for which config needs to be generated
        :return: cluster config as dictionary
        """
        try:
            self.console_logger(mode="INFO")("GENERATING CLUSTER PROPERTIES")

            # Prepare Actual/Defaults/Templates
            cluster_defaults = self.generate_cluster_defaults(job_name=job_name, adhoc_task_names=adhoc_task_names)

            # Fetch Cluster template from templates.yml.
            if adhoc_task_names is None:
                # Fetches the job config for given Job name.
                job_config = self.get_job_configuration(job_name=job_name)

                cluster_template = [template[job_config["job_clusters"]["template"]]
                                    for template in self.templates["clusters_template"]
                                    if job_config["job_clusters"]["template"] in template.keys()][0]

                # Throws error if given template not found in templates.yml
                if not cluster_template:
                    raise TypeError(f"GIVEN CLUSTER TYPE '{job_config['job_clusters']['template']}' "
                                    f"NOT FOUND IN TEMPLATES, SUPPORTED ARE"
                                    "['shared_job_cluster']")

                cluster_actual = job_config["job_clusters"] \
                    if "job_clusters" in job_config.keys() else {}

            else:
                # FOR ADHOC JOB IT WILL ALWAYS BE SHARED JOB CLUSTER
                cluster_template = [template['shared_job_cluster']
                                    for template in self.templates["clusters_template"]
                                    if 'shared_job_cluster' in template.keys()][0]
                cluster_actual = {}

            # Prepare deep copy of the template, inorder to avoid accidental update to original template.
            cluster_template = copy.deepcopy(cluster_template)

            # Prepare Cluster Config
            cluster_config = self.prepare_cluster_config(template=cluster_template,
                                                         actuals=cluster_actual,
                                                         defaults=cluster_defaults)

            result = list()
            result.append(cluster_config)
            return result
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")


class TaskGenerator(ClusterGenerator):
    """
    Task Generator class which generates TASK template required for the job.
    """

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str, db_workspace: bool):
        ClusterGenerator.__init__(self,
                                  mode=mode,
                                  app_name=app_name,
                                  root_path=root_path,
                                  current_user=current_user,
                                  db_workspace=db_workspace)

    def generate_libraries(self, library_name: str, library_type: str):
        """
        Method that generates dependent library required for the job.
        :param library_name: name of the library required
        :param library_type: library type generally it could be pypi, maven, whl and etc..
        :return:
        """
        try:
            if library_type.lower() == "pypi":
                return {
                    "pypi": {
                        "package": library_name
                    }
                }
            elif library_type.lower() == "maven":
                return {
                    "maven": {
                        "coordinates": library_name
                    }
                }
            elif library_type.lower() == "whl":
                if "{name}" in library_name:
                    library_name = library_name.format(
                        name=self.info["name"],
                        version=str(self.info["version"]),
                        python_version=self.info["python_version"],
                        abi=self.info["abi"],
                        platform=self.info["platform"])

                    return {
                        "whl": f"{self.global_config['global.properties']['udp_wheel_file_path']}/"
                               f"{str(self.info['version'])}/wheel/{library_name}"
                    }
                else:
                    return {
                        "whl": f"{self.client_modified_path(self.global_config['global.properties']['app_path'])}/wheel/"
                               f"{library_name}"
                    }

            else:
                raise TypeError(f"GIVEN '{library_type}' NOT FOUND."
                                f"SUPPORTED TYPES ARE ['pypi', 'maven', 'whl']")
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="GENERATING LIBRARY")
            raise Exception(f"{err}")

    def get_log_task(self, job_name: str, task_group: str, adhoc_task_names: str):
        try:
            self.console_logger(mode="INFO")("GENERATING LOG TASK")

            # Get List of Tasks in TaskGroup
            tasks_items = [task for task in self.tasks_config[task_group] if task["is_active"]]

            if adhoc_task_names is None:
                self.console_logger(mode="INFO")("ALL TASKS IN THE TASK GROUP")
                # Get Job Configuration
                job_config = self.get_job_configuration(job_name=job_name)
            else:
                self.console_logger(mode="INFO")("MENTIONED TASK NAMES IN THE TASK GROUP")
                tasks_items = self.generate_adhoc_tasks(tasks_items=tasks_items, adhoc_task_names=adhoc_task_names)

            # Get Defaults
            cluster_defaults = self.generate_cluster_defaults(job_name=job_name,
                                                              adhoc_task_names=adhoc_task_names)

            # Generate task_list
            child_task_list = [elem["task_name"] for elem in tasks_items]

            # Remove non child elements
            for task_config in tasks_items:
                if "depends_on" in task_config["task_props"].keys():
                    for task_name in task_config["task_props"]["depends_on"]:
                        if task_name in child_task_list:
                            child_task_list.remove(task_name)

            # Prepare the task_config for this Notebook task
            # Get Task Template & Defaults
            task_template = [template["notebook_task"]
                             for template in self.templates["tasks_template"]
                             if "notebook_task" in template.keys()][0]
            task_template = copy.deepcopy(task_template)

            # Get Task Defaults
            task_defaults = self.get_default(default_group="tasks_default",
                                             key="notebook_task")
            task_template["task_key"] = "WRITE-LOG"
            task_template["depends_on"] = [{"task_key": elem} for elem in child_task_list]

            # Add Libraries to Task
            libraries = list()
            if adhoc_task_names is None:
                for library, lib_type in job_config["dependent_libraries"].items():
                    libraries.append(self.generate_libraries(library_name=library,
                                                             library_type=lib_type))
            else:
                wheel_file_name = '{name}-{version}-{python_version}-{abi}-{platform}.whl'.format(
                    name=self.info["name"],
                    version=str(self.info["version"]),
                    python_version=self.info["python_version"],
                    abi=self.info["abi"],
                    platform=self.info["platform"])

                adhoc_library = {"pypi": {
                    "package": "pyyaml"

                }
                }, {"whl": f"{self.global_config['global.properties']['udp_wheel_file_path']}/"
                           f"{str(self.info['version'])}/wheel/{wheel_file_name}"}

                libraries = adhoc_library

            # Add Base Parameters
            # TODO: Need to work on this to read from yaml file.
            base_parameters = {
                "mode": self.mode,
                "app_name": self.app_name,
                # Job Params
                "job_id": "{{job.id}}",
                "job_runid": "{{job.run_id}}",
                "task_runid": "{{task.run_id}}",
                "trigger_type": "{{job.trigger.type}}",
                "trigger_time": "{{job.trigger.time.timestamp_ms}}",
                "is_weekday": "{{job.start_time.is_weekday}}"
            }

            # TODO: Need to enhance this for Adopting Client Wheel installation.
            if adhoc_task_names is None:
                notebook_path = self.global_config["global.properties"]["log_notebook_path"] \
                    .format(app_name=self.app_name, version=self.info["version"],
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]))
                base_parameters["root_path"] = self.client_modified_path(job_config["job_params"]["app_path"]) \
                    if "app_path" in job_config["job_params"].keys() \
                    else self.client_modified_path(self.global_config["global.properties"]["app_path"])

            else:
                notebook_path = self.global_config["global.properties"]["log_notebook_path"] \
                    .format(app_name=self.app_name, version=self.info["version"],
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]))
                base_parameters["root_path"] = self.client_modified_path(
                    self.global_config["global.properties"]["app_path"])

            task_template["notebook_task"]["notebook_path"] = notebook_path
            task_template["notebook_task"]["source"] = "WORKSPACE"
            task_template["notebook_task"]["base_parameters"] = base_parameters
            task_template["job_cluster_key"] = cluster_defaults["cluster_name"]
            task_template["libraries"] = libraries
            task_template["max_retries"] = task_defaults["max_retries"]
            task_template["min_retry_interval_millis"] = task_defaults["min_retry_interval_millis"]
            task_template["retry_on_timeout"] = task_defaults["retry_on_timeout"]
            task_template["timeout_seconds"] = task_defaults["timeout_seconds"]
            task_template["email_notifications"] = task_defaults["email_notifications"]

            return task_template
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def get_notification_trigger_task(self, job_name: str, task_group: str, adhoc_task_names: str):
        try:
            self.console_logger("INFO")("GENERATING NOTIFICATION JOB TASK!")

            if adhoc_task_names is None:
                self.console_logger(mode="INFO")("ALL TASKS IN THE TASK GROUP")
                # Get Job Configuration
                job_config = self.get_job_configuration(job_name=job_name)

            # Get Defaults
            cluster_defaults = self.generate_cluster_defaults(job_name=job_name,
                                                              adhoc_task_names=adhoc_task_names)

            # Prepare the task_config for this Notebook task
            # Get Task Template & Defaults
            task_template = [template["notebook_task"]
                             for template in self.templates["tasks_template"]
                             if "notebook_task" in template.keys()][0]
            task_template = copy.deepcopy(task_template)

            # Get Task Defaults
            task_defaults = self.get_default(default_group="tasks_default",
                                             key="notebook_task")

            if adhoc_task_names is None and "validation" in job_config.keys() \
                    and job_config["validation"]["post_validation"]:
                task_template["depends_on"] = [{'task_key': 'POST-VALIDATION'}]
            else:
                task_template["depends_on"] = [{'task_key': 'WRITE-LOG'}]

            task_template["task_key"] = "SEND-SUMMARY-EMAIL"

            # Add Libraries to Task
            libraries = list()
            if adhoc_task_names is None:
                for library, lib_type in job_config["dependent_libraries"].items():
                    libraries.append(self.generate_libraries(library_name=library,
                                                             library_type=lib_type))
            else:
                wheel_file_name = '{name}-{version}-{python_version}-{abi}-{platform}.whl'.format(
                    name=self.info["name"],
                    version=str(self.info["version"]),
                    python_version=self.info["python_version"],
                    abi=self.info["abi"],
                    platform=self.info["platform"])

                adhoc_library = {"pypi": {
                    "package": "pyyaml"

                }
                }, {
                    "whl": f"{self.global_config['global.properties']['udp_wheel_file_path']}/"
                           f"{str(self.info['version'])}/wheel/{wheel_file_name}"}

                libraries = adhoc_library

            # Add Base Parameters
            # TODO: Need to work on this to read from yaml file.
            base_parameters = {
                "mode": self.mode,
                "app_name": self.app_name,
                "job_id": "{{job.id}}",
                "job_runid": "{{job.run_id}}",
                "job_name": self.configure_job_name(job_name=job_name),
                "is_weekday": "{{job.start_time.is_weekday}}"
            }

            # CHECK ON THIS : NEED TO HANDLE IN CASE OF EXCEPTION.
            graceful_job_exit = self.global_config["global.properties"]["graceful_job_exit"]

            # TODO: Need to enhance this for Adopting Client Wheel installation.
            if adhoc_task_names is None:
                notebook_path = self.global_config["global.properties"]["email_notebook_path"] \
                    .format(app_name=self.app_name, version=self.info["version"],
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]))
                base_parameters["root_path"] = \
                    self.client_modified_path(self.global_config["global.properties"]["app_path"])
                if "graceful_job_exit" in job_config.keys():
                    graceful_job_exit = job_config["graceful_job_exit"]
            else:
                notebook_path = self.global_config["global.properties"]["email_notebook_path"] \
                    .format(app_name=self.app_name, version=self.info["version"],
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]))
                base_parameters["root_path"] = \
                    self.client_modified_path(self.global_config["global.properties"]["app_path"])

            if graceful_job_exit:
                task_template["max_retries"] = self.global_config["email.properties"]["max_retries"]

            task_template["min_retry_interval_millis"] = \
                self.global_config["email.properties"]["min_retry_interval_millis"]
            task_template["retry_on_timeout"] = self.global_config["email.properties"]["retry_on_timeout"]

            task_template["notebook_task"]["notebook_path"] = notebook_path
            task_template["notebook_task"]["source"] = "WORKSPACE"
            task_template["notebook_task"]["base_parameters"] = base_parameters
            task_template["job_cluster_key"] = cluster_defaults["cluster_name"]
            task_template["libraries"] = libraries
            task_template["timeout_seconds"] = task_defaults["timeout_seconds"]
            task_template["email_notifications"] = task_defaults["email_notifications"]

            return task_template

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def get_validation_task(self, job_name: str, task_group: str, validation_type: str):
        try:
            self.console_logger(mode="INFO")(f"GENERATING VALIDATION TASK: {validation_type}")

            # Get Job Configuration
            job_config = self.get_job_configuration(job_name=job_name)

            # Get Defaults
            cluster_defaults = self.generate_cluster_defaults(job_name=job_name, adhoc_task_names=None)

            # Prepare the task_config for this Notebook task
            # Get Task Template & Defaults
            task_template = [template["notebook_task"]
                             for template in self.templates["tasks_template"]
                             if "notebook_task" in template.keys()][0]
            task_template = copy.deepcopy(task_template)

            # Get Task Defaults
            task_defaults = self.get_default(default_group="tasks_default",
                                             key="notebook_task")

            if validation_type == "pre_validation":
                task_template["task_key"] = "PRE-VALIDATION"
                del task_template["depends_on"]
            elif validation_type == "post_validation":
                task_template["task_key"] = "POST-VALIDATION"
                task_template["depends_on"] = [{'task_key': 'WRITE-LOG'}]
            else:
                raise Exception("INCORRECT VALIDATION TYPE")

            # Add Libraries to Task
            libraries = list()

            for library, lib_type in job_config["dependent_libraries"].items():
                libraries.append(self.generate_libraries(library_name=library,
                                                         library_type=lib_type))
            # Add Base Parameters
            # TODO: Need to work on this to read from yaml file.
            base_parameters = {
                "mode": self.mode,
                "app_name": self.app_name,
                "job_id": "{{job.id}}",
                "job_runid": "{{job.run_id}}",
                "job_name": self.configure_job_name(job_name=job_name),
                "is_weekday": "{{job.start_time.is_weekday}}",
                "task_group": task_group,
                "validation_type": validation_type
            }

            notebook_path = self.global_config["global.properties"]["qc_notebook_path"] \
                .format(app_name=self.app_name, version=self.info["version"])
            base_parameters["root_path"] = \
                self.client_modified_path(self.global_config["global.properties"]["app_path"])

            task_template["notebook_task"]["notebook_path"] = notebook_path
            task_template["notebook_task"]["source"] = "WORKSPACE"
            task_template["notebook_task"]["base_parameters"] = base_parameters
            task_template["job_cluster_key"] = cluster_defaults["cluster_name"]
            task_template["libraries"] = libraries
            task_template["max_retries"] = task_defaults["max_retries"]
            task_template["min_retry_interval_millis"] = task_defaults["min_retry_interval_millis"]
            task_template["retry_on_timeout"] = task_defaults["retry_on_timeout"]
            task_template["timeout_seconds"] = task_defaults["timeout_seconds"]
            task_template["email_notifications"] = task_defaults["email_notifications"]

            return task_template
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def dependent_jobs_addition(self, task_group: str, job_config: dict, job_name: str):
        try:
            self.console_logger("INFO")("APPENDING QC VALIDATION JOB")
            list_of_dependent_jobs = job_config["dependent_jobs"]
            dependent_jobs = list()

            for job in list_of_dependent_jobs:
                job_depend_actual = {}
                # FETCH JOB_ID FROM METADATA FOR DEPENDENT VALIDATION JOB
                job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(
                    job_name=self.configure_job_name(job_name=job))

                job_id = job_name_check_and_get_job_id["job_id"]

                if not job_name_check_and_get_job_id["job_flag"]:
                    raise Exception(f"\nPLEASE DEPLOY DEPENDENT JOB: {job}")

                # GET JOB TASK DEFAULTS
                job_task_defaults = self.get_default(default_group="tasks_default",
                                                     key="run_job_task")

                job_task_defaults = copy.deepcopy(job_task_defaults)

                # GET JOB TASK TEMPLATE
                job_task_template = [template["run_job_task"]
                                     for template in self.templates["tasks_template"]
                                     if "run_job_task" in template.keys()][0]

                job_task_template = copy.deepcopy(job_task_template)

                for k, v in job_task_template.items():
                    if k in job_task_defaults.keys():
                        job_task_template[k] = job_task_defaults[k]

                job_conf = self.get_job_configuration(job_name=job)

                if "config_group" in job_conf["job_props"].keys():
                    job_conf["job_props"]["config_group"] = task_group
                    job_conf["job_props"]["market_name"] = job_config["job_props"]["GPRM_MARKET"]
                    job_conf["job_props"]["job_name"] = self.configure_job_name(job_name=job_name)

                run_job_task = {
                    "job_id": job_id,
                    "job_parameters": job_conf["job_props"]
                }

                job_depend_actual["task_key"] = self.configure_job_name(job_name=job)
                job_depend_actual["depends_on"] = [{'task_key': 'ALL-TASK-STATUS-CHECK', "outcome": "true"}]
                job_depend_actual["run_if"] = job_task_template["run_if"]
                job_depend_actual["run_job_task"] = run_job_task
                job_depend_actual["timeout_seconds"] = job_task_template["timeout_seconds"]
                job_depend_actual["email_notifications"] = job_task_template["email_notifications"]
                dependent_jobs.append(job_depend_actual)

            return dependent_jobs

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def condition_check_task(self):
        try:
            self.console_logger(mode="INFO")(f" IF/ELSE CONDITION CHECK: ")

            condition_check_dict = {"task_key": "ALL-TASK-STATUS-CHECK",
                                    "depends_on": [{'task_key': 'SEND-SUMMARY-EMAIL'}], "run_if": "ALL_SUCCESS",
                                    "condition_task": {
                                        "op": "EQUAL_TO",
                                        "left": "{{tasks.`SEND-SUMMARY-EMAIL`.values.trigger_dependent_job}}",
                                        "right": "True"
                                    },
                                    "timeout_seconds": 0}
            return condition_check_dict

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc,
                                           kpi="CONDITION CHECK DEPENDENT JOB")
            raise Exception(f"{err}")

    def generate_etl_notebook_task(self, job_name: str, task_group: str,
                                   custom_props: str = None, adhoc_task_names: str = None):
        """
        Method that generated Notebook task required for the job
        :param job_name: Input job name for which config needs to be generated
        :param task_group: Task group for which we need to generate task config.
        :return: task template as dictionary.
        """
        try:
            self.console_logger(mode="INFO")("GENERATING TASKS ELEMENTS")

            # Constants
            task_result = list()
            job_config = {}

            # GET LIST OF ACTIVE TASKS IN TASK GROUP
            tasks_items = [task for task in self.tasks_config[task_group] if task["is_active"]]

            if adhoc_task_names is None:
                self.console_logger(mode="INFO")("GENERATING DEFAULT TASKS ELEMENTS ")
                # Get Job Configuration
                job_config = self.get_job_configuration(job_name=job_name)
            else:
                self.console_logger(mode="INFO")("Generating Adhoc Default Tasks Elements")
                tasks_items = self.generate_adhoc_tasks(tasks_items=tasks_items, adhoc_task_names=adhoc_task_names)

            # Get Defaults
            cluster_defaults = self.generate_cluster_defaults(job_name=job_name, adhoc_task_names=adhoc_task_names)

            for task_config in tasks_items:
                task_config = task_config.copy()

                # Get Task Template & Defaults
                task_template = [template[task_config["task_props"]["task_type"]]
                                 for template in self.templates["tasks_template"]
                                 if task_config["task_props"]["task_type"] in template.keys()][0]
                # task_template = task_template[task_config["task_props"]["task_type"]]
                task_template = copy.deepcopy(task_template)

                task_defaults = self.get_default(default_group="tasks_default",
                                                 key=task_config["task_props"]["task_type"])

                # Update Task template with actual
                task_template["task_key"] = task_config["task_name"]
                if "depends_on" in task_config["task_props"].keys():
                    task_template["depends_on"] = \
                        [{"task_key": elem} for elem in
                         task_config["task_props"]["depends_on"]]
                elif "depends_on" not in task_config["task_props"].keys() and "validation" in job_config.keys() \
                        and "pre_validation" in job_config["validation"].keys() \
                        and job_config["validation"]["pre_validation"]:
                    task_template["depends_on"] = [{"task_key": "PRE-VALIDATION-CHECK", "outcome": "true"}]
                else:
                    del task_template["depends_on"]

                # Add Libraries to Task
                libraries = list()

                if adhoc_task_names is None:
                    for library, lib_type in job_config["dependent_libraries"].items():
                        libraries.append(self.generate_libraries(library_name=library, library_type=lib_type))
                else:
                    wheel_file_name = '{name}-{version}-{python_version}-{abi}-{platform}.whl'.format(
                        name=self.info["name"],
                        version=str(self.info["version"]),
                        python_version=self.info["python_version"],
                        abi=self.info["abi"],
                        platform=self.info["platform"])

                    libraries.append({"pypi": {
                        "package": "pyyaml"
                    }
                    })
                    libraries.append({"whl": f"{self.global_config['global.properties']['udp_wheel_file_path']}/"
                                             f"{str(self.info['version'])}/wheel/{wheel_file_name}"})

                    libraries.append(
                        {"whl": f"{self.client_modified_path(self.global_config['global.properties']['app_path'])}"
                                f"/wheel/{self.global_config['global.properties']['app_wheel_name']}"})\
                        if "app_wheel_name" in self.global_config['global.properties'].keys() else libraries

                # Add Base Parameters
                # TODO: Need to work on this to read from yaml file.
                base_parameters = {
                    "mode": self.mode,
                    "app_name": self.app_name,
                    "job_name": self.configure_job_name(job_name=job_name),
                    "task_group": task_group,
                    "task_name": task_config["task_name"],

                    # Job Params
                    "job_id": "{{job.id}}",
                    "job_runid": "{{job.run_id}}",
                    "task_runid": "{{task.run_id}}",
                    "trigger_type": "{{job.trigger.type}}",
                    "trigger_time": "{{job.trigger.time.timestamp_ms}}",
                    "is_weekday": "{{job.start_time.is_weekday}}",
                    "custom_props": custom_props
                }

                # TODO: Need to enhance this for Adopting Client Wheel installation.
                if adhoc_task_names is None:
                    if "etl_notebook_path" in task_config["task_props"].keys():
                        notebook_path = task_config["task_props"]["etl_notebook_path"] \
                            .format(
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]),
                            version=str(self.info["version"]))
                    elif "etl_notebook_path" in job_config["job_params"].keys():
                        notebook_path = job_config["job_params"]["etl_notebook_path"] \
                            .format(app_name=self.app_name, version=self.info['version'])
                    else:
                        notebook_path = self.global_config["global.properties"]["etl_notebook_path"] \
                            .format(app_name=self.app_name, version=self.info['version'])
                    base_parameters['root_path'] = self.client_modified_path(job_config["job_params"]["app_path"]) \
                        if "app_path" in job_config["job_params"].keys() \
                        else self.client_modified_path(self.global_config["global.properties"]["app_path"])
                else:
                    if "etl_notebook_path" in task_config["task_props"].keys():
                        notebook_path = task_config["task_props"]["etl_notebook_path"] \
                            .format(
                            app_path=self.client_modified_path(self.global_config["global.properties"]["app_path"]),
                            version=str(self.info["version"]))
                        base_parameters['root_path'] = self.client_modified_path(
                            self.global_config["global.properties"]["app_path"])
                    else:
                        notebook_path = self.global_config["global.properties"]["etl_notebook_path"] \
                            .format(app_name=self.app_name, version=self.info['version'])
                        base_parameters['root_path'] = self.client_modified_path(
                            self.global_config["global.properties"]["app_path"])

                task_template["notebook_task"]["notebook_path"] = notebook_path
                task_template["notebook_task"]["source"] = "WORKSPACE"
                task_template["notebook_task"]["base_parameters"] = base_parameters

                if "existing_cluster_id" in task_config.keys():
                    existing_cluster_id = self.dbutils.secrets.get(
                        scope=self.global_config["databricks.conf"]["scope"]
                        if "scope" in self.global_config["databricks.conf"].keys()
                        else self.global_config[self.mode]["adb_scope"],
                        key=task_config["existing_cluster_id"])
                    task_template["existing_cluster_id"] = existing_cluster_id
                    del task_template["job_cluster_key"]
                else:
                    task_template["job_cluster_key"] = cluster_defaults["cluster_name"]
                    task_template["libraries"] = libraries

                if "max_retries" in task_config["task_props"].keys():
                    task_template["max_retries"] = task_config["task_props"]["max_retries"]
                else:
                    task_template["max_retries"] = task_defaults["max_retries"]

                if "min_retry_interval_millis" in task_config["task_props"].keys():
                    task_template["min_retry_interval_millis"] = \
                        task_config["task_props"]["min_retry_interval_millis"]
                else:
                    task_template["min_retry_interval_millis"] = \
                        task_defaults["min_retry_interval_millis"]

                if "retry_on_timeout" in task_config["task_props"].keys():
                    task_template["retry_on_timeout"] = \
                        task_config["task_props"]["retry_on_timeout"]
                else:
                    task_template["retry_on_timeout"] = task_defaults["retry_on_timeout"]

                if "timeout_seconds" in task_config["task_props"].keys():
                    task_template["timeout_seconds"] = task_config["task_props"]["timeout_seconds"]
                else:
                    task_template["timeout_seconds"] = task_defaults["timeout_seconds"]

                if "email_notifications" in task_config["task_props"].keys():
                    task_template["email_notifications"] = \
                        task_config["task_props"]["email_notifications"]
                else:
                    task_template["email_notifications"] = task_defaults["email_notifications"]

                task_result.append(copy.deepcopy(task_template))

            # append-log task to task_config
            task_result.append(self.get_log_task(job_name=job_name, task_group=task_group,
                                                 adhoc_task_names=adhoc_task_names))

            if adhoc_task_names is None and "validation" in job_config.keys() and job_config["validation"]["post_validation"]:
                task_result.append(self.get_validation_task(job_name=job_name, task_group=task_group,
                                                            validation_type="post_validation"))

            # append-email-summary to task_config
            task_result.append(self.get_notification_trigger_task(job_name=job_name, task_group=task_group,
                                                                  adhoc_task_names=adhoc_task_names))

            if adhoc_task_names is None and "dependent_jobs" in job_config.keys():
                job_list = self.dependent_jobs_addition(task_group=task_group,
                                                        job_config=job_config,
                                                        job_name=job_name)
                if len(job_list) > 0:
                    task_result.append(self.condition_check_task())
                    for job_detail in job_list:
                        task_result.append(job_detail)

            if adhoc_task_names is None and "validation" in job_config.keys() and job_config["validation"]["pre_validation"]:
                task_result.insert(0, self.get_validation_task(job_name=job_name, task_group=task_group,
                                                               validation_type="pre_validation"))

                # APPEND THE IF/ELSE CLAUSE
                pre_validation_check = {"task_key": "PRE-VALIDATION-CHECK",
                                        "depends_on": [{'task_key': 'PRE-VALIDATION'}], "run_if": "ALL_SUCCESS",
                                        "condition_task": {
                                            "op": "EQUAL_TO",
                                            "left": "{{tasks.`PRE-VALIDATION`.values.safe_to_trigger_tasks}}",
                                            "right": "True"
                                        },
                                        "timeout_seconds": 0}
                task_result.insert(1, pre_validation_check)

            return task_result

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def generate_orchestration_tasks(self, job_config: dict, task_group: str):
        try:
            self.console_logger(mode="INFO")("GENERATING ORCHESTRATING TASKS ")

            oc_task_result = list()

            # Get List of Tasks in TaskGroup
            oc_tasks_items = self.tasks_config[task_group]

            for task_config in oc_tasks_items:
                job_name_check_and_get_job_id = {}
                task_config = task_config.copy()

                # Get Task Template & Defaults
                task_template = [template[task_config["task_props"]["task_type"]]
                                 for template in self.templates["tasks_template"]
                                 if task_config["task_props"]["task_type"] in template.keys()][0]
                task_template = copy.deepcopy(task_template)

                task_defaults = self.get_default(default_group="tasks_default",
                                                 key=task_config["task_props"]["task_type"])

                job_name_check_and_get_job_id = self.check_job_name_and_get_job_id(
                    job_name=self.configure_job_name(job_name=task_config["task_name"]))

                job_id = job_name_check_and_get_job_id["job_id"]

                if not job_name_check_and_get_job_id["job_flag"]:
                    raise Exception(f"\nPLEASE DEPLOY DEPENDENT JOB: "
                                    f"{self.configure_job_name(job_name=task_config['task_name'])}")

                # Update Task template with actual
                if task_config["task_props"]["task_type"] == "run_job_task":
                    task_template["run_job_task"] = {"job_id": job_id}
                else:
                    raise Exception(f"ONLY run_job_task IS ALLOWED IN ORCHESTRATION!")

                task_template["task_key"] = self.configure_job_name(job_name=task_config["task_name"])

                if "depends_on" in task_config["task_props"].keys():
                    task_template["depends_on"] = \
                        [{"task_key": self.configure_job_name(elem)} for elem in
                         task_config["task_props"]["depends_on"]]
                else:
                    del task_template["depends_on"]

                if "timeout_seconds" in task_config["task_props"].keys():
                    task_template["timeout_seconds"] = task_config["task_props"]["timeout_seconds"]
                else:
                    task_template["timeout_seconds"] = task_defaults["timeout_seconds"]

                if "email_notifications" in task_config["task_props"].keys():
                    task_template["email_notifications"] = \
                        task_config["task_props"]["email_notifications"]
                else:
                    task_template["email_notifications"] = task_defaults["email_notifications"]

                if "run_if" in task_config["task_props"].keys():
                    task_template["run_if"] = task_config["task_props"]["run_if"]
                else:
                    task_template["run_if"] = task_defaults["run_if"]

                oc_task_result.append(copy.deepcopy(task_template))

            return oc_task_result

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="ORCHESTRATION")
            raise Exception(f"{err}")

    def generate_adhoc_tasks(self, tasks_items: list, adhoc_task_names: str):
        """
        Method that generated Notebook adhoc task required for the job
        :param task_items: Input items available in the task_group
        :param task_name: Task names for which we have to generate the task config
        :param adhoc_task_names: Task names to be deployed.
        :return: task items as dictionary.
        """
        try:
            self.console_logger(mode="INFO")("GENERATING ADHOC TASKS ELEMENTS")

            list_temp = list()

            task_name_list = adhoc_task_names.split(',')

            for task_nm in task_name_list:
                task_name_config = [task for task in tasks_items if task['task_name'] == task_nm][0]
                if "depends_on" in task_name_config["task_props"].keys():
                    task_name_list += task_name_config["task_props"]['depends_on']

            task_name_list = set(task_name_list)

            for task_nm in task_name_list:
                task_name_config = [task for task in tasks_items if task['task_name'] == task_nm][0]
                list_temp.append(task_name_config)

            tasks_items = list_temp

            return tasks_items

        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="ADHOC TASK NAME ADDITION")
            raise Exception(f"{err}")


class EtlJobGenerator(TaskGenerator):
    """
    Job Generator class which generated job config and merge all parts together.
    """

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str, db_workspace: bool = True):
        TaskGenerator.__init__(self, mode=mode, app_name=app_name,
                               root_path=root_path, current_user=current_user, db_workspace=db_workspace)

    def generate_job_config(self, job_name: str, task_group: str):
        """
        Generated complete job config with task & cluster config.
        :param job_name: Input job name for which config needs to be generated
        :param task_group: Task group for which we need to generate task config.
        :return: job config as dictionary.
        """
        try:
            # Get Job Configuration
            job_config = self.get_job_configuration(job_name=job_name)

            if job_config["job_type"] == "db_etl_job":
                # Generate Cluster Config
                cluster_config = self.generate_cluster_config(job_name=job_name)

                # Generate Tasks Config
                tasks_config = self.generate_etl_notebook_task(job_name=job_name, task_group=task_group)

            elif job_config["job_type"] == "orchestration":
                # DEVELOPMENT
                tasks_config = self.generate_orchestration_tasks(job_config=job_config, task_group=task_group)
            else:
                tasks_config = {}

            # Get Jobs Template
            job_template = [template for template in self.templates["jobs_template"]
                            if job_config["job_type"] in template.keys()][0]
            job_template = copy.deepcopy(job_template)

            if not job_template:
                raise TypeError(f"GIVEN JOB TYPE '{job_config['job_type']}' "
                                f"NOT FOUND IN TEMPLATES, SUPPORTED ARE "
                                "['db_etl_job','orchestration']")

            job_template = job_template[job_config["job_type"]]

            # Get Jobs Defaults
            job_default = [default for default in self.defaults["jobs_default"]
                           if job_config["job_type"] in default.keys()][0]

            if not job_default:
                raise TypeError(f"GIVEN JOB TYPE '{job_config['job_type']}' "
                                f"NOT FOUND IN TEMPLATES, SUPPORTED ARE "
                                "['db_etl_job','orchestration']")

            job_default = job_default[job_config["job_type"]]
            job_default = copy.deepcopy(job_default)

            # Prepare Overrides
            overrides = {
                "job_name": self.configure_job_name(job_name=job_name),
                "app_name": self.app_name,
                "short_name": self.global_config["system.properties"]["tags"]["app_name"],
                "task_group": task_group,
                "version": str(self.info["version"])
            }

            # OverRide Default Params
            for def_k, def_v in job_default.items():
                if isinstance(def_v, str):
                    job_default[def_k] = def_v.format(**overrides)
                elif isinstance(def_v, dict):
                    for sub_k, sub_v in def_v.items():
                        if isinstance(sub_v, str):
                            job_default[def_k][sub_k] = sub_v.format(**overrides)

            # Prepare Actual
            job_actual = {
                "name": self.configure_job_name(job_name=job_name),

                "email_notifications": job_config["email_notifications"]
                if "email_notifications" in job_config.keys()
                else job_default["email_notifications"],

                "timeout_seconds": job_config["timeout_seconds"]
                if "timeout_seconds" in job_config.keys() else job_default["timeout_seconds"],

                "schedule": job_config["schedule"] if "schedule" in job_config.keys() else {},
                "tags": job_default["tags"],

                "max_concurrent_runs": job_config["max_concurrent_runs"]
                if "max_concurrent_runs" in job_config.keys()
                else job_default["max_concurrent_runs"]
            }

            # OVERRIDE SCHEDULE TRIGGER
            if "pause_status" in job_actual["schedule"].keys() \
                    and "pause_schedule" in self.global_config[self.mode.upper()].keys() \
                    and self.global_config[self.mode.upper()]["pause_schedule"]:
                job_actual["schedule"]["pause_status"] = "PAUSED"

            if "trigger" in job_config.keys():
                job_actual["trigger"] = job_config["trigger"]

            final_overrides = {**job_actual, **{k: v for k, v in job_default.items() if k not in job_actual.keys()}}

            # Override Template Params
            final_template = {}
            for k, v in job_template.items():
                if k == "tasks":
                    final_template["tasks"] = tasks_config
                elif k == "job_clusters":
                    final_template["job_clusters"] = cluster_config
                elif k in final_overrides.keys() and isinstance(final_overrides[k], str):
                    final_template[k] = v.format(**final_overrides)
                elif k in final_overrides.keys():
                    final_template[k] = final_overrides[k]

            # TO BE REMOVED POST PR-CHECK UPDATE
            if "email_notifications" in job_config.keys():
                if ("on_duration_warning_threshold_exceeded" in job_config["email_notifications"].keys()) & \
                        ('health' in job_config.keys()):
                    final_template["health"] = job_config["health"]

            # job_param_check = True if any(search in job_name for search in JOB_PARAMETERS_ENABLE) else False
            job_param_check = True if "dynamic_job_param" in job_config["job_params"].keys() else False

            if job_param_check:
                parameters = []
                for j in job_config["job_props"]:
                    param = {
                        "name": j,
                        "default": job_config["job_props"][j]
                    }
                    parameters.append(param)

                final_template["parameters"] = parameters

            if "schedule" not in job_config.keys():
                final_template.pop("schedule")

            return final_template
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

    def generate_adhoc_job_config(self, job_name: str, task_group: str, adhoc_task_names: str,
                                  email_notifications: dict, custom_props: str = None):
        """

        """
        try:
            cluster_config = self.generate_cluster_config(job_name=job_name, adhoc_task_names=adhoc_task_names)

            # Generate Tasks Config
            tasks_config = self.generate_etl_notebook_task(job_name=job_name, task_group=task_group,
                                                           custom_props=custom_props,
                                                           adhoc_task_names=adhoc_task_names)

            # Get Jobs Template
            job_template = [template for template in self.templates["jobs_template"]
                            if 'db_etl_job' in template.keys()][0]
            job_template = copy.deepcopy(job_template)

            job_template = job_template['db_etl_job']

            # Get Jobs Defaults
            job_default = [default for default in self.defaults["jobs_default"]
                           if 'db_etl_job' in default.keys()][0]

            job_default = job_default['db_etl_job']

            # Prepare Overrides
            overrides = {
                "job_name": self.configure_job_name(job_name=job_name),
                "app_name": self.app_name,
                "short_name": self.global_config["system.properties"]["tags"]["app_name"],
                "task_group": task_group,
                "version": str(self.info["version"])
            }

            # OverRide Default Params
            for def_k, def_v in job_default.items():
                if isinstance(def_v, str):
                    job_default[def_k] = def_v.format(**overrides)
                elif isinstance(def_v, dict):
                    for sub_k, sub_v in def_v.items():
                        if isinstance(sub_v, str):
                            job_default[def_k][sub_k] = sub_v.format(**overrides)

            # Prepare Actual

            job_actual = {
                "name": self.configure_job_name(job_name=job_name),

                "email_notifications": email_notifications
                if email_notifications is not None
                else job_default["email_notifications"],

                "timeout_seconds": job_default["timeout_seconds"],

                "max_concurrent_runs": job_default["max_concurrent_runs"],

                "format": job_default["format"],
                "tags": job_default["tags"]
            }

            final_overrides = {**job_actual, **{k: v for k, v in job_default.items()
                                                if k not in job_actual.keys()}}

            # Override Template Params
            for k, v in job_template.items():
                if k == "tasks":
                    job_template["tasks"] = tasks_config
                elif k == "job_clusters":
                    job_template["job_clusters"] = cluster_config
                elif isinstance(final_overrides[k], str):
                    job_template[k] = v.format(**final_overrides)
                else:
                    job_template[k] = final_overrides[k]

            job_template.pop('schedule')

            return job_template
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config={}, err_msg=err_desc, kpi=job_name)
            raise Exception(f"{err}")

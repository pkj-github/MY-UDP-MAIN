from udp.adb.job_deployer import DBEtlJobsDeploy
import pytest
import json

from udp.adb.job_runner import DBJobsRunner

MODE = "DEV"
APP_NAME = "CDM"
ROOT_PATH = "C:\\Users\\as075724\\gsk_repository\\UDP-MAIN\\udp\\test"
DB_WORKSPACE = False
TASK_GROUP = "UDP-CDM-REGION-INGESTION"
ADHOC_TASK_NAMES = "D-COUNTRY-VEEVA"
EMAIL_NOTIFICATIONS = "{'on_failure':['Anuj.8.shishu@GSK.com']}"
CUSTOM_PROPS = "{'job_props':{'GPRM_REGION':'BIGEU','GPRM_CC':'DE','GPRM_MARKET':'GBR','GPRM_COUNRTY_NAME':'Germany'}}"
SUCCESS_JOB_NAME = APP_NAME+"-ADHOC-RUNNER"
FAILURE_JOB_NAME = "ABC-ADHOC-RUNNER"
FAILURE_TASK_GROUP = "GLOBAL-INGEST"
FAILURE_ADHOC_TASK_NAME = "COUNT-ALL"
FAILURE_EM_NOTIFICATIONS = EMAIL_NOTIFICATIONS + "-AD"


def _init_db_etl_jobs_deploy():
    deployer = DBEtlJobsDeploy(mode=MODE, app_name=APP_NAME, root_path=ROOT_PATH, db_workspace=DB_WORKSPACE)

    return deployer


def test_success_adhoc_create_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=SUCCESS_JOB_NAME,
                                              task_group=TASK_GROUP,
                                              adhoc_task_names=ADHOC_TASK_NAMES,
                                              reset=False)

    assert return_val == "SUCCESS", "CREATE JOB FAILURE"


def test_success_adhoc_reset_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=SUCCESS_JOB_NAME,
                                              task_group=TASK_GROUP,
                                              adhoc_task_names=ADHOC_TASK_NAMES,
                                              reset=True)

    assert return_val == "SUCCESS", "RESET JOB FAILURE"


def test_failure_adhoc_reset_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=FAILURE_JOB_NAME,
                                              task_group=FAILURE_TASK_GROUP,
                                              adhoc_task_names=ADHOC_TASK_NAMES,
                                              reset=True)

    assert "FAILURE" in return_val, "RESET JOB FAILURE"


def test_failure_adhoc_create_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=FAILURE_JOB_NAME,
                                              task_group=FAILURE_TASK_GROUP,
                                              adhoc_task_names=ADHOC_TASK_NAMES,
                                              reset=False)

    assert "FAILURE" in return_val, "CREATE JOB FAILURE"


def test_success_adhoc_check_job_run_status():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.check_job_run_status(job_name=SUCCESS_JOB_NAME)

    assert return_val, "CHECK JOB RUN STATUS FAILURE"


def test_success_generate_adhoc_job_config():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_adhoc_job_config(job_name=SUCCESS_JOB_NAME,
                                                    task_group=TASK_GROUP,
                                                    adhoc_task_names=ADHOC_TASK_NAMES,
                                                    email_notifications=json.loads(EMAIL_NOTIFICATIONS.replace("'", "\"")),
                                                    custom_props=CUSTOM_PROPS)

    assert bool(return_val), "GENERATE JOB CONFIG FAILURE"


def test_failure_generate_adhoc_job_config():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.generate_adhoc_job_config(job_name=FAILURE_JOB_NAME,
                                           task_group=FAILURE_TASK_GROUP,
                                           adhoc_task_names=ADHOC_TASK_NAMES,
                                           email_notifications=json.loads(EMAIL_NOTIFICATIONS.replace("'", "\"")),
                                           custom_props=CUSTOM_PROPS)


def test_success_adhoc_generate_cluster_config():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_cluster_config(job_name=SUCCESS_JOB_NAME,
                                                  adhoc_task_names=ADHOC_TASK_NAMES)

    assert len(return_val) > 0, "GENERATE CLUSTER CONFIG FAILURE"


def test_failure_adhoc_generate_cluster_config():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_cluster_config(job_name=FAILURE_JOB_NAME,
                                                  adhoc_task_names=FAILURE_ADHOC_TASK_NAME)
    assert len(return_val) > 0, "GENERATE CLUSTER CONFIG FAILURE"


def test_success_adhoc_generate_etl_notebook_task():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_etl_notebook_task(job_name=SUCCESS_JOB_NAME,
                                                     task_group=TASK_GROUP,
                                                     custom_props=CUSTOM_PROPS,
                                                     adhoc_task_names=ADHOC_TASK_NAMES)

    assert len(return_val) > 1, "GENERATE ETL NOTEBOOK TASK FAILURE"


def test_failure_adhoc_generate_etl_notebook_task():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.generate_etl_notebook_task(job_name=FAILURE_JOB_NAME,
                                            task_group=FAILURE_TASK_GROUP,
                                            custom_props=CUSTOM_PROPS,
                                            adhoc_task_names=FAILURE_ADHOC_TASK_NAME)


def test_failure_adhoc_check_job_run_status():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.check_job_run_status(job_name=FAILURE_JOB_NAME)

    assert not return_val, "CHECK JOB RUN STATUS FAILURE"


def test_adhoc_job_deployment_success_without_email_notifications_custom_props():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_adhoc_job(task_group=TASK_GROUP,
                                           adhoc_task_names=ADHOC_TASK_NAMES,
                                           app_name=APP_NAME,
                                           email_notifications=None,
                                           custom_props=None)

    assert return_val == "SUCCESS", "ADHOC JOB DEPLOYED FAILED"


def test_adhoc_job_deployment_success_with_email_notifications_only():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_adhoc_job(task_group=TASK_GROUP,
                                           adhoc_task_names=ADHOC_TASK_NAMES,
                                           app_name=APP_NAME,
                                           email_notifications=EMAIL_NOTIFICATIONS,
                                           custom_props=None)

    assert return_val == "SUCCESS", "ADHOC JOB DEPLOYED FAILED"


def test_adhoc_job_deployment_success_with_email_notifications_and_custom_props():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_adhoc_job(task_group=TASK_GROUP,
                                           adhoc_task_names=ADHOC_TASK_NAMES,
                                           app_name=APP_NAME,
                                           email_notifications=EMAIL_NOTIFICATIONS,
                                           custom_props=CUSTOM_PROPS)

    assert return_val == "SUCCESS", "ADHOC JOB DEPLOYED FAILED"


def test_adhoc_job_deployment_failure_incorrect_task_group():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()
        deployer.deploy_adhoc_job(task_group=FAILURE_TASK_GROUP,
                                  adhoc_task_names=ADHOC_TASK_NAMES,
                                  app_name=APP_NAME,
                                  email_notifications=EMAIL_NOTIFICATIONS,
                                  custom_props=CUSTOM_PROPS)


def test_adhoc_job_deployment_failure_incorrect_adhoc_task_names():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()
        deployer.deploy_adhoc_job(task_group=TASK_GROUP,
                                  adhoc_task_names=FAILURE_ADHOC_TASK_NAME,
                                  app_name=APP_NAME,
                                  email_notifications=EMAIL_NOTIFICATIONS,
                                  custom_props=CUSTOM_PROPS)


def test_adhoc_job_deployment_failure_incorrect_email_notifications_format():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()
        deployer.deploy_adhoc_job(task_group=TASK_GROUP,
                                  adhoc_task_names=ADHOC_TASK_NAMES,
                                  app_name=APP_NAME,
                                  email_notifications=FAILURE_EM_NOTIFICATIONS,
                                  custom_props=CUSTOM_PROPS)



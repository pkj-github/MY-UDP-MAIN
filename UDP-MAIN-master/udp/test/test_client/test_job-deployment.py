from udp.adb.job_deployer import DBEtlJobsDeploy
from udp.support.constants import *
import pytest

from udp.adb.job_runner import DBJobsRunner

MODE = "DEV"
APP_NAME = "CDM"
ROOT_PATH = "C:\\Users\\as075724\\gsk_repository\\UDP-MAIN\\udp\\test"
DB_WORKSPACE = False
SUCCESS_COMMA_SEP_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TST-AS,VEEVA-BIGEU-JOB"
SUCCESS_SINGLE_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TST-AS"
FAILURE_SINGLE_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TS"
FAILURE_ADHOC_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-AS-ADHOC"
FAILURE_COMMA_SEP_FIRST_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-AS-LOG0,CDM-BIGEU-GLOBAL-TABLES-TST-AS"
FAILURE_COMMA_SEP_SEC_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TST-AS,CDM-BIGEU-GLOBAL-TABLES-AS-LOG0"
SUCCESS_TASK_GROUP = "GLOBAL-INGESTION"
FAILURE_TASK_GROUP = "GLOBAL-INGEST"
SUCCESS_DIFFERENT_JOB_NAME_STATUS_CHECK = "CDM-BIGEU-GLOBAL-TABLES-TST-AS"


def _init_db_etl_jobs_deploy():
    deployer = DBEtlJobsDeploy(mode=MODE, app_name=APP_NAME, root_path=ROOT_PATH, db_workspace=DB_WORKSPACE)

    return deployer


def test_success_create_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=SUCCESS_SINGLE_JOB_NAME,
                                              task_group=SUCCESS_TASK_GROUP,
                                              reset=False)

    assert return_val, "CREATE JOB FAILURE"


def test_get_all_job_names():
    deployer = _init_db_etl_jobs_deploy()
    return_val = deployer.get_all_job_names()

    assert len(return_val) > 1, "GET ALL JOB FAILURE"


def test_success_get_task_group():
    deployer = _init_db_etl_jobs_deploy()
    return_val = deployer.get_task_group(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert return_val is not None, "GET TASK GROUP FAILURE"


def test_failure_get_task_group():
    deployer = _init_db_etl_jobs_deploy()
    return_val = deployer.get_task_group(job_name=FAILURE_SINGLE_JOB_NAME)

    assert return_val is None, "GET TASK GROUP FAILURE"


def test_success_with_job_config_exists():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.job_config_exists(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert return_val, "JOB CONFIG EXISTS FAILURE"


# NEED TO TEST THIS
def test_failure_with_job_config_exists():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.job_config_exists(job_name=FAILURE_SINGLE_JOB_NAME)

    assert not return_val, "JOB CONFIG EXISTS FAILURE"


def test_failure_check_job_run_status():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.check_job_run_status(job_name=FAILURE_SINGLE_JOB_NAME)

    assert not return_val, "JOB CHECK RUN FAILURE"


def test_success_get_job_id():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.get_job_id(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert return_val is not None, "GET JOB ID FAILURE"


def test_failure_get_job_id():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.get_job_id(job_name=FAILURE_SINGLE_JOB_NAME)

    assert return_val is None, "GET JOB ID FAILURE"


def test_success_generate_job_config_check():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_job_config(job_name=SUCCESS_SINGLE_JOB_NAME,
                                              task_group=SUCCESS_TASK_GROUP)

    assert bool(return_val), "GENERATE JOB CONFIG FAILURE"


def test_failure_generate_job_config_check():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.generate_job_config(job_name=FAILURE_SINGLE_JOB_NAME,
                                     task_group=SUCCESS_TASK_GROUP)


def test_success_generate_cluster_config():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_cluster_config(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert len(return_val) > 0, "GENERATE CLUSTER CONFIG FAILURE"


def test_success_generate_etl_notebook_task():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_etl_notebook_task(job_name=SUCCESS_SINGLE_JOB_NAME,
                                                     task_group=SUCCESS_TASK_GROUP)
    assert len(return_val) > 1, "GENERATE ETL NOTEBOOK TASK FAILURE"


def test_failure_generate_etl_notebook_task():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.generate_etl_notebook_task(job_name=FAILURE_SINGLE_JOB_NAME,
                                            task_group=SUCCESS_TASK_GROUP)


def test_failure_generate_cluster_config():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.generate_cluster_config(job_name=FAILURE_SINGLE_JOB_NAME)


def test_success_generate_cluster_defaults():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.generate_cluster_defaults(job_name=SUCCESS_SINGLE_JOB_NAME,
                                                    adhoc_task_names=None)

    assert bool(return_val), "GENERATE CLUSTER DEFAULT FAILURE"


def test_success_get_job_configuration():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.get_job_configuration(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert bool(return_val), "GET JOB CONFIGURATION FAILURE"


def test_failure_get_job_configuration():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.get_job_configuration(job_name=FAILURE_SINGLE_JOB_NAME)


def test_success_reset_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=SUCCESS_SINGLE_JOB_NAME,
                                              task_group=SUCCESS_TASK_GROUP,
                                              reset=True)

    assert return_val, "RESET JOB FAILURE"


def test_failure_reset_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=SUCCESS_SINGLE_JOB_NAME,
                                              task_group=FAILURE_TASK_GROUP,
                                              reset=True)

    assert "FAILURE" in return_val, "RESET JOB FAILURE"


def test_failure_create_job():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.create_or_reset_job(job_name=FAILURE_SINGLE_JOB_NAME,
                                              task_group=FAILURE_TASK_GROUP,
                                              reset=False)

    assert "FAILURE" in return_val, "CREATE JOB FAILURE"


def test_success_write_log_deployment():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.write_log_job_deployment(table_name=DEPLOYMENT_STATUS_TABLE,
                                                   status='SUCCESS',
                                                   message="UNIT TESTING VALUE",
                                                   job_name=SUCCESS_SINGLE_JOB_NAME,
                                                   task_group=SUCCESS_TASK_GROUP)

    assert return_val is None, "WRITE LOG DEPLOYMENT FAILURE"


def test_failure_write_log_deployment():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        return_val = deployer.write_log_job_deployment(table_name='APP_DEPLOYMENT_STATUS',
                                                       status='FAILURE',
                                                       message="UNIT TESTING VALUE",
                                                       job_name=FAILURE_SINGLE_JOB_NAME,
                                                       task_group=FAILURE_TASK_GROUP)


def test_success_write_log_job_template():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.write_log_job_template(table_name=DEPLOYMENT_JSON_TABLE,
                                                 deployment_json="PYTEST UNIT TESTING VALUE",
                                                 job_name=SUCCESS_SINGLE_JOB_NAME,
                                                 task_group=SUCCESS_TASK_GROUP)

    assert return_val is None, "WRITE LOG JOB TEMPLATE FAILURE"


def test_failure_write_log_job_template():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        return_val = deployer.write_log_job_template(table_name="APP_DEPLOYMENT_METADATA",
                                                     deployment_json="PYTEST UNIT TESTING VALUE",
                                                     job_name=FAILURE_SINGLE_JOB_NAME,
                                                     task_group=SUCCESS_TASK_GROUP)


def test_job_deployment_success_with_all_jobs():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_job(job_name="ALL")

    assert return_val, "JOB DEPLOYMENT FAILED"


def test_job_deployment_success_with_all_lower_case_jobs():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_job(job_name="all")

    assert return_val, "JOB DEPLOYMENT FAILED"


def test_job_deployment_success_with_multiple_comma_sep_jobs():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_job(job_name=SUCCESS_COMMA_SEP_JOB_NAME)

    assert return_val, "JOB DEPLOYMENT FAILED"


def test_job_deployment_success_with_single_job_name():
    deployer = _init_db_etl_jobs_deploy()

    return_val = deployer.deploy_job(job_name=SUCCESS_SINGLE_JOB_NAME)

    assert return_val, "JOB DEPLOYMENT FAILED"


def test_job_deployment_failure_with_incorrect_job_name():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.deploy_job(job_name=FAILURE_SINGLE_JOB_NAME)


def test_job_deployment_failure_with_job_name_as_adhoc():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        return_val = deployer.deploy_job(job_name=FAILURE_ADHOC_JOB_NAME)


def test_job_deployment_failure_with_first_incorrect_job_name_comma_sep():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.deploy_job(job_name=FAILURE_COMMA_SEP_FIRST_JOB_NAME)


def test_job_deployment_failure_with_second_incorrect_job_name_comma_sep():
    with pytest.raises(Exception):
        deployer = _init_db_etl_jobs_deploy()

        deployer.deploy_job(job_name=FAILURE_COMMA_SEP_SEC_JOB_NAME)


def test_success_check_job_run_status():
    deployer = _init_db_etl_jobs_deploy()

    runner = DBJobsRunner(mode=MODE, app_name=APP_NAME, root_path=ROOT_PATH,
                          db_workspace=DB_WORKSPACE)

    runner.run_job(job_name=SUCCESS_DIFFERENT_JOB_NAME_STATUS_CHECK)

    return_val = deployer.check_job_run_status(job_name=SUCCESS_DIFFERENT_JOB_NAME_STATUS_CHECK)

    assert return_val, "JOB CHECK RUN FAILURE"

from udp.adb.job_runner import DBJobsRunner
import pytest

MODE = "DEV"
APP_NAME = "CDM"
ROOT_PATH = "C:\\Users\\as075724\\gsk_repository\\VISION-CLIENT"
DB_WORKSPACE = False
SUCCESS_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TST-AS"
FAILURE_JOB_NAME = "CDM-BIGEU-GLOBAL-TABLES-TS"


def _init_db_etl_job_run():
    runner = DBJobsRunner(mode=MODE, app_name=APP_NAME, root_path=ROOT_PATH, db_workspace=DB_WORKSPACE)

    return runner


def test_job_run_trigger_success():
    runner = _init_db_etl_job_run()
    runner.run_job(job_name=SUCCESS_JOB_NAME)


def test_job_run_trigger_already_running():
    with pytest.raises(Exception):
        runner = _init_db_etl_job_run()
        runner.run_job(job_name=SUCCESS_JOB_NAME)


def test_job_run_trigger_failure():
    with pytest.raises(Exception):
        runner = _init_db_etl_job_run()
        runner.run_job(job_name=FAILURE_JOB_NAME)

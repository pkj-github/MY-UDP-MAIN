from uuid import uuid4
from argparse import ArgumentParser
from udp.adb.env_deployer import AppDeployer
import datetime
import os
from unittest.mock import MagicMock, patch
from udp.adb.env_generator import prepare_dataframe
import pytest
from udp.support.constants import DEPLOY_SUMMARY_TABLE, DEPLOY_COLUMNS_TABLE, DEPLOY_TABLE_DETAILS, \
    DEFAULT_TBL_PROPERTIES

client_path = os.environ['CLIENT_PATH']
app = AppDeployer(mode='DEV',
                           app_name='CDM',
                           root_path=client_path,
                           current_user='xyz',
                           db_workspace='db_workspace',
                           run_date='run_date',
                           table_select='ALL')

def test_app_deployer_init_success():
    # Mocks
    app.get_database_tables = MagicMock(return_value=[])
    app.get_create_query = MagicMock(return_value="CREATE TABLE test_db.orders (id INT, item STRING)")
    app.compare_default_properties = MagicMock(return_value={"delta.autoOptimize.optimizeWrite": "true"})
    app.console_logger = MagicMock(return_value=lambda x: None)
    app.engine = MagicMock()
    app.engine.sql = MagicMock()
    app.global_config = {
        "global.properties": {"base_path": "/mnt/{app_name}/data/"}
    }
    app.uc_enabled = False
    app.env_mode = "dev"

    mock_database_config = {
        "database_name": "test_db",
        "config_data": {
            "orders": {
                "schema": [{"name": "id", "type": "int"}, {"name": "item", "type": "string"}],
                "primary": ["id"],
                "partition_by": ["item"],
                "table_properties": {"delta.autoOptimize.optimizeWrite": "true"},
                "location": "/mnt/{app_name}/tables/"
            }
        }
    }

    records = app.create_tables(database_config=mock_database_config, use_case="CLIENT")

    assert isinstance(records, list)
    assert len(records) == 1
    assert records[0]["tableName"] == "ORDERS"
    assert records[0]["status"] == "SUCCESS"
    assert records[0]["numberOfAffectedColumns"] == 2
    assert records[0]["tableType"] == "CLIENT"

def test_app_deployer_create_table_failure_invalid_schema():
    # Mocks
    app.get_database_tables = MagicMock(return_value=[])
    app.get_create_query = MagicMock(side_effect=Exception("Invalid schema"))
    app.console_logger = MagicMock(return_value=lambda x: None)
    app.engine = MagicMock()
    app.engine.sql = MagicMock()
    app.global_config = {
        "global.properties": {"base_path": "/mnt/{app_name}/data/"}
    }
    app.uc_enabled = False
    app.env_mode = "dev"

    mock_database_config_invalid = {
        "database_name": "test_db",
        "config_data": {
            "orders": {
                "schema": None,  # Invalid
                "primary": ["id"],
                "partition_by": ["item"],
                "table_properties": {"delta.autoOptimize.optimizeWrite": "true"},
                "location": "/mnt/{app_name}/tables/"
            }
        }
    }

    records = app.create_tables(database_config=mock_database_config_invalid, use_case="CLIENT")

    assert isinstance(records, list)
    assert len(records) == 1
    assert records[0]["tableName"] == "ORDERS"
    assert records[0]["status"] == "FAILURE"
    assert "Invalid schema" in records[0]["errorMsg"]
    assert records[0]["numberOfAffectedColumns"] == 0

def test_create_env_success():
    # Mock required attributes
    app.database_sys_name = "sys_db"
    app.database_name = "client_db"
    app.system_config_data = {"sys_table": {"schema": [], "primary": [], "partition_by": [], "table_properties": {}, "location": ""}}
    app.client_config_data = {"client_table": {"schema": [], "primary": [], "partition_by": [], "table_properties": {}, "location": ""}}
    app.column_dict = [{"name": "col1", "type": "string"}]

    app.console_logger = MagicMock(return_value=lambda msg: None)
    app.create_tables = MagicMock(side_effect=[
        [{"tableName": "SYS_TABLE", "numberOfAffectedColumns": 1}],
        [{"tableName": "CLIENT_TABLE", "numberOfAffectedColumns": 2}]
    ])
    app.source_table_info = MagicMock()
    app.write_log_detail = MagicMock()
    app.write_log_summary = MagicMock()
    app.write_log_column = MagicMock()

    mock_df = MagicMock()
    mock_df.drop_duplicates = MagicMock(return_value=mock_df)

    with patch("udp.adb.env_generator.prepare_dataframe", return_value=mock_df):
        app.engine = MagicMock()
        app.create_env()

    # Assertions
    app.create_tables.assert_called()
    app.write_log_detail.assert_called_once()
    app.write_log_summary.assert_called_once()
    app.write_log_column.assert_called_once()

@patch("udp.adb.env_generator.prepare_dataframe")
def test_create_env_failure(mock_prepare_df):
    # Setup mocks
    app.console_logger = MagicMock(return_value=MagicMock())
    app.write_log_summary = MagicMock()
    app.write_log_detail = MagicMock()
    app.write_log_column = MagicMock()
    app.database_sys_name = "sys_db"
    app.run_id = "RUN001"
    app.run_date = "2025-07-17"
    app.column_dict = []  # Ensure column log is skipped
    app.create_tables = MagicMock(side_effect=Exception("Simulated failure in create_tables"))
    app.source_table_info = MagicMock()

    # Setup prepare_dataframe mock (only one call will happen in this test)
    mock_summary_df = MagicMock(name="summary_df")
    mock_prepare_df.side_effect = [mock_summary_df]

    # Act
    with pytest.raises(Exception) as exc_info:
        app.create_env()

    # Assert exception raised
    assert "Simulated failure in create_tables" in str(exc_info.value)

    # Assert summary was written with expected args
    app.write_log_summary.assert_called_once()
    call_args = app.write_log_summary.call_args.kwargs  # .kwargs for named arguments
    assert call_args["table_name"] == DEPLOY_SUMMARY_TABLE
    assert call_args["database"] == app.database_sys_name
    # assert call_args["data"] == mock_summary_df

    # Ensure no call to column logging (column_dict was empty)
    app.write_log_column.assert_not_called()
    app.write_log_detail.assert_not_called()
    # assert mock_prepare_df.call_count == 1


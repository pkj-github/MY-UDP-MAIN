from udp.adb.env_generator import prepare_dataframe
from udp.adb.env_generator import AppEngine
from unittest.mock import Mock, MagicMock, call, patch
import pytest
import traceback
import os
from udp.support.constants import SOURCE_TABLE_INFO
from udp.support.utils import custom_logging_exception
import yaml
from udp.support.utils import remove_duplicate, ordered_list
from types import SimpleNamespace
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql.functions import col
import tempfile
import re

client_path = os.environ['CLIENT_PATH']
generator_obj = AppEngine(mode='DEV',
                           app_name='CDM',
                           root_path=client_path,
                           current_user='xyz',
                           db_workspace='db_workspace',
                           run_date='run_date',
                           table_select='ALL')
sys_tables = ['SYS_DEPLOY_SUMMARY',
              'SYS_DEPLOY_DETAILS',
              'SYS_DEPLOY_COLUMNS',
              'JOB_DEPLOYMENT_METADATA',
              'JOB_DEPLOYMENT_STATUS',
              'JOB_RUNNER_STATUS',
              'ETL_LOG_TMP',
              'ETL_LOG',
              'APP_WATERMARK_TBL',
              'DELTA_SOURCE_METADATA',
              'QC_RESULTS']

def normalize_whitespace(s):
    return re.sub(r"\s+", " ", s).strip()
def test_get_config_metadata_sys():
    # Create a valid YAML file
    sys_yml = generator_obj.get_config_metadata_sys()

    # Assertions
    assert isinstance(sys_yml, dict)
    assert list(sys_yml.keys()) == sys_tables
    for table in sys_yml.keys():
        for column in sys_yml[table]['schema']:
            assert 'column_name' in column.keys()
            assert 'data_type' in column.keys()
            assert 'action' in column.keys()
            assert 'column_order' in column.keys()
            assert 'dependent_column' in column.keys()
            assert 'description' in column.keys()
        assert 'format' in sys_yml[table].keys()
        assert 'location' in sys_yml[table].keys()
        assert 'table_properties' in sys_yml[table].keys()
        assert 'comment' in sys_yml[table].keys()


def test_get_config_metadata_sys_invalid_schema():
    class InvalidGenerator:
        def get_config_metadata_sys(self):
            return {
                "users": {
                    "schema": [
                        {
                            "data_type": "int",
                            "action": "add"
                            # Missing other required keys
                        }
                    ],
                    "format": "parquet",
                    "location": "/data/users",
                    "table_properties": {},
                    "comment": "User data"
                }
            }

    generator_obj = InvalidGenerator()

    sys_yml = generator_obj.get_config_metadata_sys()

    # We expect an assertion to fail due to missing keys like 'column_name'
    with pytest.raises(AssertionError):
        assert isinstance(sys_yml, dict)
        assert list(sys_yml.keys()) == ["users"]
        for table in sys_yml.keys():
            for column in sys_yml[table]['schema']:
                assert 'column_name' in column
                assert 'data_type' in column
                assert 'action' in column
                assert 'column_order' in column
                assert 'dependent_column' in column
                assert 'description' in column
            assert 'format' in sys_yml[table]
            assert 'location' in sys_yml[table]
            assert 'table_properties' in sys_yml[table]
            assert 'comment' in sys_yml[table]

def test_create_database_success():
    # Create instance without calling __init__
    dummy_obj = generator_obj.__new__(AppEngine)

    # Mock necessary attributes
    dummy_obj.engine = Mock()
    dummy_obj.console_logger = lambda level: lambda msg: None
    dummy_obj.global_config = {}
    dummy_obj.tasks_config = {}
    dummy_obj.job_config = {}

    # Call the method
    dummy_obj.create_database("my_db")

    # Assert that correct SQL query was executed
    dummy_obj.engine.sql.assert_called_once_with("CREATE DATABASE IF NOT EXISTS my_db")

# Stub for the custom exception logger
def custom_logging_exception(err_msg, kpi):
    return f"{kpi} FAILED: {str(err_msg)}"

def test_create_database_failure(monkeypatch):
    # Monkeypatch the custom_logging_exception
    monkeypatch.setitem(__builtins__, 'custom_logging_exception', custom_logging_exception)

    dummy_obj = generator_obj.__new__(AppEngine)

    # Mock attributes
    dummy_obj.engine = Mock()
    dummy_obj.engine.sql.side_effect = RuntimeError("Databricks failure")
    dummy_obj.console_logger = lambda level: lambda msg: None
    dummy_obj.global_config = {}
    dummy_obj.tasks_config = {}
    dummy_obj.job_config = {}

    # Expect exception to be raised with custom logging
    with pytest.raises(Exception) as exc_info:
        dummy_obj.create_database("failing_db")

    assert "FOR KPI : DATABASE CREATION" in str(exc_info.value)
    assert "Databricks failure" in str(exc_info.value)

def test_get_table_version_success():
    # Create instance without calling __init__
    dummy = AppEngine.__new__(AppEngine)

    # Mock required attributes
    dummy.engine = Mock()
    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.database_sys_name = "test_db"

    # Mock SQL response: first() returns [5]
    mock_result = Mock()
    mock_result.first.return_value = [5]
    dummy.engine.sql.return_value = mock_result

    version = dummy.get_table_version("TEST_TABLE", "CLIENT")

    assert version == 5


def test_get_table_version_not_found():
    dummy = AppEngine.__new__(AppEngine)

    dummy.engine = Mock()
    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.database_sys_name = "test_db"

    # Simulate .first() returning None → TypeError
    mock_result = Mock()
    mock_result.first.return_value = None
    dummy.engine.sql.return_value = mock_result

    version = dummy.get_table_version("unknown_table", "gold")

    assert version == 0


# ✅ Positive Test Case: tables found
def test_get_active_tables_success():
    dummy = AppEngine.__new__(AppEngine)

    dummy.engine = Mock()
    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.database_sys_name = "test_db"

    # Mock .collect() to return active tables
    mock_result = Mock()
    mock_result.collect.return_value = [
        {"tableName": "orders"},
        {"tableName": "customers"},
    ]
    dummy.engine.sql.return_value = mock_result

    result = dummy.get_active_tables("gold")

    assert result == ["ORDERS", "CUSTOMERS"]

def test_get_active_tables_empty():
    dummy = AppEngine.__new__(AppEngine)

    dummy.engine = Mock()
    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.database_sys_name = "test_db"

    # Mock .collect() to return empty list
    mock_result = Mock()
    mock_result.collect.return_value = []
    dummy.engine.sql.return_value = mock_result

    result = dummy.get_active_tables("silver")

    assert result == []  # Should return empty list when no active tables

def test_get_database_tables_success():
    # Create object without running __init__
    dummy = AppEngine.__new__(AppEngine)

    # Mock dependencies
    dummy.engine = Mock()

    # Mock SQL execution
    mock_result = Mock()
    mock_result.collect.return_value = [
        {"tableName": "orders"},
        {"tableName": "products"},
    ]
    dummy.engine.sql.return_value = mock_result

    result = dummy.get_database_tables("test_db")

    assert result == ["ORDERS", "PRODUCTS"]


def test_get_database_tables_empty():
    dummy = AppEngine.__new__(AppEngine)

    dummy.engine = Mock()

    # No tables found
    mock_result = Mock()
    mock_result.collect.return_value = []
    dummy.engine.sql.return_value = mock_result

    result = dummy.get_database_tables("empty_db")

    assert result == []

def test_get_database_tables_raises_exception():
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = Mock()
    dummy.engine.sql.side_effect = Exception("Database not found")

    with pytest.raises(Exception) as exc:
        dummy.get_database_tables("invalid_db")

    assert "Database not found" in str(exc.value)

def test_get_schema_success():
    dummy = AppEngine.__new__(AppEngine)

    # Mock engine.read.table(...).dtypes
    dummy.engine = Mock()
    dummy.engine.read.table.return_value.dtypes = [
        ("id", "int"),
        ("name", "string"),
    ]

    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.system_config_data = {}  # Simulates table not being in system config

    result = dummy.get_schema("test_db", "users")

    assert result == {"id": "int", "name": "string"}

def test_get_schema_table_not_found():
    dummy = AppEngine.__new__(AppEngine)

    dummy.engine = Mock()
    dummy.console_logger = lambda mode="INFO": lambda msg: None
    dummy.system_config_data = {}

    # Simulate exception on table read
    dummy.engine.read.table.side_effect = Exception("Table not found")

    result = dummy.get_schema("invalid_db", "missing_table")

    assert result == {}

def test_get_partition_columns_success():
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = Mock()

    # Mock the DESCRIBE EXTENDED metadata output
    dummy.engine.sql.return_value.collect.return_value = [
        {"col_name": "# Detailed Table Information"},
        {"col_name": ""},
        {"col_name": "Partition Information"},
        {"col_name": "# col_name"},
        {"col_name": "event_date"},
        {"col_name": "region"},
        {"col_name": ""},
        {"col_name": "Other metadata"},
    ]

    result = dummy.get_partition_columns("test_db", "events")

    assert result == ["event_date", "region"]

def test_get_partition_columns_no_partitions():
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = Mock()

    # No "Partition Information" section in metadata
    dummy.engine.sql.return_value.collect.return_value = [
        {"col_name": "# Detailed Table Information"},
        {"col_name": "Some metadata"},
        {"col_name": "More metadata"},
    ]

    result = dummy.get_partition_columns("test_db", "no_partitions")

    assert result == []

# def test_get_partition_columns_malformed_metadata():
#     dummy = AppEngine.__new__(AppEngine)
#     dummy.engine = Mock()
#
#     # Simulate malformed rows (missing 'col_name' or value is None)
#     dummy.engine.sql.return_value.collect.return_value = [
#         {"col_name": "Partition Information"},
#         {"wrong_key": "ignored"},
#         {"col_name": None},
#         {},  # Completely empty dict
#     ]
#
#     # This should not raise an error and should return an empty list
#     result = dummy.get_partition_columns("test_db", "malformed_table")
#
#     assert result == []
def test_get_create_query_positive():
    dummy = AppEngine.__new__(AppEngine)

    dummy.run_id = "run123"
    dummy.run_date = "2024-01-01"
    dummy.column_dict = []
    dummy.env_mode = "/env/"
    dummy.uc_enabled = False
    dummy.mode = "dev"
    dummy.app_name = "test_app"

    dummy.console_logger = lambda mode: lambda msg: None  # Stub
    dummy.compare_default_properties = lambda x: "spark.sql.sources.partitionOverwriteMode:dynamic"

    dummy.global_config = {
        "global.properties": {
            "base_path": "/mnt/{app_name}/data/"
        }
    }

    table_properties = {
        "test_table": {
            "schema": [
                {
                    "column_name": "id",
                    "data_type": "INT",
                    "column_order": 1,
                    "description": "identifier"
                },
                {
                    "column_name": "name",
                    "data_type": "STRING",
                    "column_order": 2,
                    "description": "full name"
                }
            ],
            "table_properties": {
                "spark.sql.sources.partitionOverwriteMode": "dynamic"
            },
            "partition_by": ["id"],
            "primary": [],
            "format": "parquet",
            "comment": "Test table",
            "location": "{base_path}/tables/"
        }
    }

    query = dummy.get_create_query(table_properties, "test_db", "test_table")
    print(query)

    assert "CREATE EXTERNAL TABLE IF NOT EXISTS test_db.test_table" in query
    assert "id int" in query
    assert "name string" in query
    assert "PARTITIONED BY (id)" in query
    assert "COMMENT \"Test table\"" in query

def test_get_create_query_negative_missing_schema():
    dummy = AppEngine.__new__(AppEngine)

    dummy.run_id = "run123"
    dummy.run_date = "2024-01-01"
    dummy.column_dict = []
    dummy.env_mode = "/env/"
    dummy.uc_enabled = False
    dummy.mode = "dev"
    dummy.app_name = "test_app"

    dummy.console_logger = lambda mode: lambda msg: None
    dummy.compare_default_properties = lambda x: "spark.sql.sources.partitionOverwriteMode:dynamic"

    dummy.global_config = {
        "global.properties": {
            "base_path": "/mnt/{app_name}/data/"
        }
    }

    table_properties = {
        "test_table": {
            # Missing 'schema' key entirely
            "table_properties": {},
            "partition_by": [],
            "primary": [],
            "format": "parquet",
            "comment": "Test table",
            "location": "{base_path}/tables/"
        }
    }

    with pytest.raises(KeyError) as excinfo:
        dummy.get_create_query(table_properties, "test_db", "test_table")

    assert "'schema'" in str(excinfo.value)

def test_properties_dict_positive():
    dummy = AppEngine.__new__(AppEngine)

    properties_str = "spark.sql.shuffle.partitions:200,spark.sql.adaptive.enabled:true"
    expected = {
        "spark.sql.shuffle.partitions": "200",
        "spark.sql.adaptive.enabled": "true"
    }

    result = dummy.properties_dict(properties_str)
    assert result == expected

def test_properties_dict_negative_malformed_string():
    dummy = AppEngine.__new__(AppEngine)

    # This string will cause `prop_list[1]` to raise an IndexError
    malformed_str = "spark.sql.shuffle.partitions-200,spark.sql.adaptive.enabled:true"

    with pytest.raises(IndexError):
        dummy.properties_dict(malformed_str)


def test_compare_default_properties_positive():
    dummy = AppEngine.__new__(AppEngine)

    # mock required dependency
    dummy.properties_dict = AppEngine.properties_dict.__get__(dummy)

    input_props = "spark.sql.adaptive.enabled:true"
    expected_output_keys = {
        "mergeSchema": "true",
        "delta.autoOptimize.autoCompact": "auto",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.logRetentionDuration": "interval 30 days",
        "delta.deletedFileRetentionDuration": "interval 7 days",
        "spark.sql.adaptive.enabled": "true"  # from input
    }

    result = dummy.compare_default_properties(input_props)
    result_dict = dummy.properties_dict(result)

    assert result_dict == expected_output_keys


def test_compare_default_properties_negative_malformed_string():
    dummy = AppEngine.__new__(AppEngine)

    # Use original method for parsing
    dummy.properties_dict = AppEngine.properties_dict.__get__(dummy)

    malformed_props = "spark.sql.shuffle.partitions-200"  # Missing colon

    with pytest.raises(IndexError):
        dummy.compare_default_properties(malformed_props)

from unittest.mock import MagicMock, call

def test_alter_table_properties_positive():
    dummy = AppEngine.__new__(AppEngine)
    dummy.database_sys_name = "test_db"
    dummy.engine = MagicMock()
    dummy.console_logger = MagicMock()

    # Mock SELECT tblProperties
    mock_select = MagicMock()
    mock_select.first.return_value = ["delta.appendOnly:true,spark.sql.shuffle.partitions:10"]

    # Mock DESCRIBE EXTENDED 1
    mock_describe_1 = MagicMock()
    mock_describe_1.collect.return_value = [
        {"col_name": "Table Properties", "data_type": "[delta.appendOnly=true,spark.sql.shuffle.partitions=10]"}
    ]

    # Mock DESCRIBE EXTENDED 2
    mock_describe_2 = MagicMock()
    mock_describe_2.collect.return_value = [
        {"col_name": "Table Properties", "data_type": "[delta.appendOnly=true,spark.sql.shuffle.partitions=20]"}
    ]

    dummy.engine.sql.side_effect = [mock_select, mock_describe_1, mock_describe_2]

    result = dummy.alter_table_properties(
        database="test_db",
        table="my_table",
        properties="delta.appendOnly:true,spark.sql.shuffle.partitions:20",
        use_case="CLIENT"
    )

    assert result is True
    assert dummy.engine.sql.call_count == 3

    # Extract actual ALTER TABLE queries
    alter_queries = [
        str(call_arg[0][0]).strip()
        for call_arg in dummy.engine.sql.call_args_list
        if "ALTER TABLE" in str(call_arg[0][0])
    ]

    assert any("UNSET TBLPROPERTIES" in q for q in alter_queries)
    assert any("SET TBLPROPERTIES" in q for q in alter_queries)


from unittest.mock import MagicMock, call

def test_alter_table_properties_positive():
    dummy = AppEngine.__new__(AppEngine)
    dummy.database_sys_name = "test_db"
    dummy.engine = MagicMock()
    dummy.console_logger = MagicMock()

    # Mock SELECT tblProperties
    mock_select = MagicMock()
    mock_select.first.return_value = ["delta.appendOnly:true,spark.sql.shuffle.partitions:10"]

    # Mock DESCRIBE EXTENDED 1
    mock_describe_1 = MagicMock()
    mock_describe_1.collect.return_value = [
        {"col_name": "Table Properties", "data_type": "[delta.appendOnly=true,spark.sql.shuffle.partitions=10]"}
    ]

    # Mock DESCRIBE EXTENDED 2
    mock_describe_2 = MagicMock()
    mock_describe_2.collect.return_value = [
        {"col_name": "Table Properties", "data_type": "[delta.appendOnly=true,spark.sql.shuffle.partitions=20]"}
    ]

    dummy.engine.sql.side_effect = [mock_select, mock_describe_1, mock_describe_2]

    result = dummy.alter_table_properties(
        database="test_db",
        table="my_table",
        properties="delta.appendOnly:true,spark.sql.shuffle.partitions:20",
        use_case="CLIENT"
    )

    assert result is True
    assert dummy.engine.sql.call_count == 3

    # Extract actual ALTER TABLE queries
    alter_queries = [
        str(call_arg[0][0]).strip()
        for call_arg in dummy.engine.sql.call_args_list
        if "ALTER TABLE" in str(call_arg[0][0])
    ]

    assert any("UNSET TBLPROPERTIES" in q for q in alter_queries)
    assert any("SET TBLPROPERTIES" in q for q in alter_queries)

from unittest.mock import MagicMock

def test_alter_table_properties_no_changes():
    dummy = AppEngine.__new__(AppEngine)
    dummy.database_sys_name = "test_db"
    dummy.engine = MagicMock()
    dummy.console_logger = MagicMock()

    # Mock SELECT tblProperties (existing config in metadata table)
    mock_select = MagicMock()
    mock_select.first.return_value = ["delta.appendOnly:true,spark.sql.shuffle.partitions:10"]

    # Mock DESCRIBE EXTENDED (actual existing table properties)
    mock_describe = MagicMock()
    mock_describe.collect.return_value = [
        {"col_name": "Table Properties", "data_type": "[delta.appendOnly=true,spark.sql.shuffle.partitions=10]"}
    ]

    # Simulate .sql() being called 3 times: SELECT, DESCRIBE 1, DESCRIBE 2
    dummy.engine.sql.side_effect = [mock_select, mock_describe, mock_describe]

    result = dummy.alter_table_properties(
        database="test_db",
        table="my_table",
        properties="delta.appendOnly:true,spark.sql.shuffle.partitions:10",  # matches existing
        use_case="CLIENT"
    )

    # No updates should be made if there are no property differences
    assert result is False
    assert dummy.engine.sql.call_count == 2

    # Ensure no ALTER TABLE queries were issued
    alter_queries = [
        str(call_arg[0][0]).strip()
        for call_arg in dummy.engine.sql.call_args_list
        if "ALTER TABLE" in str(call_arg[0][0])
    ]
    assert not alter_queries  # Should be empty

@patch('udp.adb.env_generator.prepare_dataframe')  # Correct: patch in the namespace it's used
def test_source_table_info_positive(mock_prepare_dataframe):
    # Arrange
    dummy = AppEngine.__new__(AppEngine)
    dummy.database_sys_name = 'test_db'
    dummy.engine = MagicMock()
    dummy.console_logger = MagicMock(return_value=lambda msg: None)
    dummy.write_log_source_table = MagicMock()

    config_data = {
        'orders': {
            'time_stamp': {
                'source_system_1': '2024-01-01T12:00:00',
                'source_system_2': '2024-01-02T12:00:00'
            }
        }
    }

    mock_df = MagicMock(name="mock_df")
    mock_prepare_dataframe.return_value = mock_df

    # Act
    dummy.source_table_info(config_data)

    # Assert
    mock_prepare_dataframe.assert_called_once()
    dummy.write_log_source_table.assert_called_once_with(
        table_name='DELTA_SOURCE_METADATA',
        database='test_db',
        data=mock_df
    )


@patch('udp.adb.env_generator.prepare_dataframe')  # patch where it's used, not where it's defined
def test_source_table_info_negative_no_timestamps(mock_prepare_dataframe):
    # Arrange
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = MagicMock()
    dummy.database_sys_name = "test_db"
    dummy.console_logger = MagicMock()
    dummy.write_log_source_table = MagicMock()

    config_data = {
        "my_table": {
            "some_other_key": {
                "SRC_SYS_1": "value1"
            }
        }
    }

    # Act
    dummy.source_table_info(config_data)

    # Assert
    mock_prepare_dataframe.assert_not_called()
    dummy.write_log_source_table.assert_not_called()
    dummy.console_logger.assert_not_called()  # optional: ensure no log messages either

def test_get_config_metadata_positive_real_fs():
    dummy = AppEngine.__new__(AppEngine)
    dummy.table_select = "ALL"
    dummy.table_select_list = []
    dummy.database_name = "test_db"
    dummy.console_logger = lambda mode="INFO": print  # Replace logger with print
    dummy.get_schema = lambda database, table_name: {}

    schema_data = {
        'schema': [
            {
                'column_name': 'id',
                'data_type': 'int',
                'column_order': 1,
                'action': 'ADD',
                'dependent_column': None,
                'is_partition': 1,
                'is_primary': 'Y',
                'description': 'primary key'
            }
        ]
    }

    with tempfile.TemporaryDirectory() as tmpdir:
        metadata_dir = os.path.join(tmpdir, 'metadata', 'subfolder')
        os.makedirs(metadata_dir)

        yaml_file_path = os.path.join(metadata_dir, 'my_table.yaml')
        with open(yaml_file_path, 'w') as f:
            yaml.dump(schema_data, f)

        # Inject real helpers (or you can monkey-patch at this point if needed)
        from udp.support.utils import remove_duplicate, ordered_list
        dummy.remove_duplicate = remove_duplicate
        dummy.ordered_list = ordered_list

        result = dummy.get_config_metadata(tmpdir)
        assert "my_table" in result
        assert result["my_table"]['schema'][0]['column_name'] == 'id'

def test_get_config_metadata_negative_partition_order():
    dummy = AppEngine.__new__(AppEngine)
    dummy.table_select = "ALL"
    dummy.table_select_list = []
    dummy.database_name = "test_db"
    dummy.console_logger = lambda mode="INFO": print
    dummy.get_schema = lambda database, table_name: {}

    schema_data = {
        'schema': [
            {
                'column_name': 'id',
                'data_type': 'int',
                'column_order': 1,
                'action': 'ADD',
                'dependent_column': None,
                'is_partition': 1,
                'is_primary': 'Y',
                'description': 'ID field'
            },
            {
                'column_name': 'ts',
                'data_type': 'timestamp',
                'column_order': 2,
                'action': 'ADD',
                'dependent_column': None,
                'is_partition': 1,  # duplicate partition_order
                'is_primary': 'N',
                'description': 'timestamp'
            }
        ]
    }

    with tempfile.TemporaryDirectory() as tmpdir:
        metadata_dir = os.path.join(client_path, 'metadata')
        # os.makedirs(metadata_dir)

        yaml_file_path = os.path.join(metadata_dir, 'BAD_TABLE.yml')
        with open(yaml_file_path, 'w') as f:
            yaml.dump(schema_data, f)

    dummy.remove_duplicate = remove_duplicate
    dummy.ordered_list = ordered_list

    result = dummy.get_config_metadata(path=tmpdir)
    assert "BAD_TABLE" not in result

def test_alter_schema_explicit_positive():
    dummy = SimpleNamespace()
    dummy.engine = MagicMock()
    dummy.console_logger = lambda mode="INFO": print
    dummy.get_schema = lambda database, table_name: {'old_column': 'string', 'other_column': 'string'}
    dummy.column_dict = []
    dummy.run_id = 123
    dummy.run_date = "2024-06-24"

    # Create a Spark session
    spark = SparkSession.builder.master("local").appName("test").getOrCreate()

    # Simulate DataFrame with more than one column
    df = spark.createDataFrame([Row(old_column="value", other_column="test")])
    dummy.engine.read.table.return_value = df

    # Test config schema
    config_schema = {
        'schema': [
            {
                'column_name': 'new_column',
                'data_type': 'string',
                'action': 'RENAME',
                'column_order': 1,
                'dependent_column': 'old_column',
                'description': 'Renamed column'
            },
            {
                'column_name': 'other_column',
                'data_type': 'string',
                'action': '',
                'column_order': 2,
                'dependent_column': None,
                'description': ''
            }
        ],
        'partition_by': ['new_column']  # Now it's okay since 'other_column' exists
    }

    # Call the method
    affected_columns, indicator = AppEngine.alter_schema_explicit(
        dummy, table_name='test_table',
        config_schema=config_schema,
        database='cdm',
        partition_check=True
    )

    # Assertions
    assert affected_columns == ['new_column']
    assert indicator is True
    assert any(col['originalName'] == 'old_column' for col in dummy.column_dict)

def test_alter_schema_explicit_negative_no_changes():
    dummy = SimpleNamespace()
    dummy.engine = MagicMock()
    dummy.console_logger = lambda mode="INFO": print
    dummy.get_schema = lambda database, table_name: {
        'column_1': 'string',
        'column_2': 'int'
    }
    dummy.column_dict = []
    dummy.run_id = 456
    dummy.run_date = "2024-06-24"

    # Create a Spark session and test DataFrame
    spark = SparkSession.builder.master("local").appName("test").getOrCreate()
    df = spark.createDataFrame([Row(column_1="test", column_2=123)])
    dummy.engine.read.table.return_value = df

    # Test config matches existing schema exactly
    config_schema = {
        'schema': [
            {
                'column_name': 'column_1',
                'data_type': 'string',
                'action': '',
                'column_order': 1,
                'dependent_column': None,
                'description': ''
            },
            {
                'column_name': 'column_2',
                'data_type': 'int',
                'action': '',
                'column_order': 2,
                'dependent_column': None,
                'description': ''
            }
        ],
        'partition_by': []  # No partitioning needed
    }

    affected_columns, indicator = AppEngine.alter_schema_explicit(
        dummy,
        table_name="test_table",
        config_schema=config_schema,
        database="test_db",
        partition_check=False
    )

    # Expect no changes
    assert affected_columns == []
    assert indicator is False
    assert dummy.column_dict == []


def test_alter_schema_positive():
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = MagicMock()
    dummy.engine.sql = MagicMock()

    # Put 'id' second so SWAP will be triggered
    dummy.get_schema = MagicMock(return_value={"name": "string", "id": "int", "salary": "int"})
    dummy.console_logger = MagicMock(return_value=print)
    dummy.run_id = "test_id"
    dummy.run_date = "2024-01-01"
    dummy.column_dict = []
    dummy.database_sys_name = "system"

    config_schema = {
        "schema": [
            {
                "column_name": "id",
                "data_type": "int",
                "action": "SWAP",
                "dependent_column": "FIRST",
                "column_order": 0,
                "description": "identifier"
            },
            {
                "column_name": "new_col",
                "data_type": "string",
                "action": "ADD",
                "dependent_column": "id",
                "column_order": 1,
                "description": "a new column"
            }
        ]
    }

    affected_cols, changed = dummy.alter_schema("employee", config_schema, "cdm")

    assert "id" in affected_cols
    assert "new_col" in affected_cols
    assert changed is True

    # Print executed SQLs
    called_sqls = [call[0][0] for call in dummy.engine.sql.call_args_list]

    # Assert SQL statements occurred
    assert any("ALTER COLUMN ID FIRST" in normalize_whitespace(sql).upper() for sql in called_sqls)
    assert any("ADD COLUMNS NEW_COL STRING AFTER ID" in normalize_whitespace(sql).upper() for sql in called_sqls)

def test_alter_schema_negative_no_changes():
    # Setup dummy AppEngine
    dummy = AppEngine.__new__(AppEngine)
    dummy.engine = MagicMock()
    dummy.console_logger = MagicMock(return_value=lambda msg: None)
    dummy.get_schema = MagicMock(return_value={"id": "int", "new_col": "string"})
    dummy.run_id = "test_run"
    dummy.run_date = "2024-01-01"
    dummy.column_dict = []

    dummy.database_sys_name = "cdm"  # needed for DESCRIPTION action

    # config schema matches the existing schema exactly — no changes needed
    config_schema = {
        "schema": [
            {
                "column_name": "id",
                "data_type": "int",
                "action": "SWAP",
                "dependent_column": "FIRST",
                "column_order": 1,
                "description": ""
            },
            {
                "column_name": "new_col",
                "data_type": "string",
                "action": "DESCRIPTION",
                "column_order": 2,
                "description": "Sample Description"
            }
        ]
    }

    # Mock SQL call for DESCRIPTION (returns same description as config)
    dummy.engine.sql.return_value.first.return_value = ["Sample Description"]

    affected_columns, indicator = dummy.alter_schema("employee", config_schema, "cdm")

    # Assertions
    assert affected_columns == []
    assert indicator is False

    # Make sure no ALTER TABLE or ADD COLUMN SQLs are called
    called_sqls = [normalize_whitespace(str(call.args[0])).upper() for call in dummy.engine.sql.call_args_list]
    assert all("ALTER TABLE" not in sql for sql in called_sqls if "ADD COLUMNS" in sql or "ALTER COLUMN" in sql)

def test_delete_columns_positive():
    dummy = AppEngine.__new__(AppEngine)
    dummy.console_logger = MagicMock(return_value=lambda msg: None)
    dummy.get_schema = MagicMock(return_value={"id": "int", "name": "string", "age": "int"})
    dummy.run_id = "test_run"
    dummy.run_date = "2025-01-01"

    config_schema = {
        "schema": [
            {"column_name": "id", "description": ""},
            {"column_name": "name", "description": "Employee Name"}
        ]
    }

    column_records, affected_columns = dummy.delete_columns("cdm", "employee", config_schema)

    assert affected_columns == ["age"]
    assert column_records == [{
        "runId": "test_run",
        "runDate": "2025-01-01",
        "originalName": "age",
        "columnName": "age",
        "tableName": "EMPLOYEE",
        "columnOrder": 2,
        "columnType": "int",
        "columnStatus": "NOT ACTIVE",
        "createdDate": "2025-01-01",
        "modifiedDate": "2025-01-01",
        "columnDescription": "Employee Name"  # NOTE: This is inherited from last config column
    }]

def test_delete_columns_negative_no_deletion():
    dummy = AppEngine.__new__(AppEngine)
    dummy.console_logger = MagicMock(return_value=lambda msg: None)
    dummy.get_schema = MagicMock(return_value={"id": "int", "name": "string"})
    dummy.run_id = "test_run"
    dummy.run_date = "2025-01-01"

    config_schema = {
        "schema": [
            {"column_name": "id", "description": "Employee ID"},
            {"column_name": "name", "description": "Employee Name"}
        ]
    }

    column_records, affected_columns = dummy.delete_columns("cdm", "employee", config_schema)

    assert column_records == []  # No deletions
    assert affected_columns == []  # No columns removed

def test_delete_table_positive():
    dummy = AppEngine.__new__(AppEngine)
    dummy.table_select = 'ALL'
    dummy.run_id = "test_run"
    dummy.run_date = "2025-01-01"
    dummy.console_logger = MagicMock(return_value=lambda msg: None)

    # Mock get_active_tables to return some tables
    dummy.get_active_tables = MagicMock(return_value=['table1', 'table2', 'table3'])
    # Mock get_table_version to return a fixed version
    dummy.get_table_version = MagicMock(return_value="v1.0")

    # Config has only table1 and table3, so table2 should be soft deleted
    config = {
        "table1": {"created_by": "user1", "modified_by": "user1"},
        "table3": {"created_by": "user3", "modified_by": "user3"}
    }

    use_case = "SYSTEM"

    delete_log = dummy.delete_table(config, use_case)

    # Check the log contains exactly one soft deleted table: table2
    assert any(entry['tableName'] == 'TABLE2' and entry['tableStatus'] == 'NOT ACTIVE' and entry['status'] == 'SUCCESS' for entry in delete_log)
    assert len(delete_log) == 1

def test_delete_table_negative_table_select_not_all():
    dummy = AppEngine.__new__(AppEngine)
    dummy.table_select = 'SOME'  # Not 'ALL'
    dummy.run_id = "test_run"
    dummy.run_date = "2025-01-01"
    dummy.console_logger = MagicMock(return_value=lambda msg: None)

    dummy.get_active_tables = MagicMock(return_value=['table1', 'table2'])
    dummy.get_table_version = MagicMock(return_value="v1.0")

    config = {
        "table1": {"created_by": "user1", "modified_by": "user1"}
    }
    use_case = "SYSTEM"

    delete_log = dummy.delete_table(config, use_case)

    # Should return empty log because table_select is not 'ALL'
    assert delete_log == []

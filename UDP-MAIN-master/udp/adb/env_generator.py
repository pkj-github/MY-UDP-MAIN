import os
import datetime
import glob
import yaml
import traceback

from sys import exc_info
from pathlib import Path
from udp.support.utils import custom_logging_exception, prepare_dataframe
from pyspark.sql.functions import col
from udp.base.logger import LogAppDeployer
from udp.support.utils import remove_duplicate, ordered_list
from udp.support.constants import DEFAULT_TBL_PROPERTIES, SOURCE_TABLE_INFO, \
    DEPLOY_COLUMNS_TABLE, DEPLOY_TABLE_DETAILS


class AppEngine(LogAppDeployer):

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str,
                 db_workspace: bool, run_date: str, table_select: str):
        """
        System Generator Class used to read config and create databricks schema and tables.
        """
        try:
            LogAppDeployer.__init__(self,
                                    app_name=app_name,
                                    root_path=root_path,
                                    mode=mode,
                                    current_user=current_user,
                                    db_workspace=db_workspace,
                                    run_date=run_date)
            path = os.path.abspath(__file__)
            dir_path = os.path.dirname(path)

            # Read Config containing table schema and props
            # System Config is an .yml file
            if self.multi_env:
                if self.mode in ["PROD", "VPROD"]:
                    self.env_mode = ""
                else:
                    self.env_mode = self.mode + '/'
            else:
                self.env_mode = ""
            self.table_select = table_select
            self.table_select_list = table_select.split(',')
            self.complete_system_config = self.read_system_config(file_path=f'{dir_path}/../../system_config',
                                                                  config_name='sys_metadata')
            self.get_config_metadata_sys()
            self.console_logger(mode="INFO")("APP SYSTEM CONFIG CREATED")
            self.client_config_data = self.get_config_metadata(path=root_path)
            self.console_logger(mode="INFO")("APP CLIENT TABLES CONFIG CREATED")

            # Initating a blank list to append the column details record
            self.column_dict = list()
        except Exception as err:
            err_desc = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                                global_config=self.global_config, task_config=self.tasks_config,
                                                job_config=self.job_config, err_msg=err, kpi="GENERATOR INITIALIZATION")
            raise Exception(f"{err_desc}")

    def get_config_metadata_sys(self):
        self.system_config_data = {}
        if len(self.engine.sql(f"SHOW DATABASES LIKE '{self.database_sys_name.split('.')[1]}'").collect()) == 0:
            self.system_config_data = self.complete_system_config
        elif len(self.engine.sql(f"SHOW TABLES IN {self.database_sys_name.split('.')[1]}").collect()) == 0:
            self.system_config_data = self.complete_system_config
        elif self.table_select.upper() == 'ALL':
            self.system_config_data = self.complete_system_config
        else:
            for table in self.complete_system_config.keys():
                if table in self.table_select_list:
                    self.system_config_data[table] = self.complete_system_config[table]
        return self.system_config_data

    def get_table_version(self, table_name: str, use_case: str):
        """
        Method to get databricks table version.
        :param database: Database name
        :param table_name: Table name
        :return version: Delta version of provided table
        """
        try:
            self.console_logger(mode="INFO")(f"GETTING TABLE VERSION for {table_name}")
            version = self.engine.sql(
                f"""SELECT version FROM {self.database_sys_name}.{DEPLOY_TABLE_DETAILS} WHERE tableName='{table_name.upper()}' 
                AND tableType = '{use_case}'""").first()[0]
            return version
        except Exception as err_desc:
            if str(err_desc) == "'NoneType' object is not subscriptable":
                self.console_logger(mode="INFO")(f"TABLE VERSION FOR {table_name} NOT FOUND: {err_desc}")
                return 0

    def create_database(self, db_name: str):
        """
        Method to create database in Databricks
        :param db_name: Database name
        """
        try:
            # TODO: Add checkpoint to check the database exists
            # TODO: Use Catalog
            self.console_logger("INFO")(f"CREATING DATABASE: '{db_name}'")
            query_string = f"CREATE DATABASE IF NOT EXISTS {db_name}"
            self.engine.sql(query_string)
        except Exception as err_desc:
            err = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                           global_config=self.global_config, task_config=self.tasks_config,
                                           job_config=self.job_config, err_msg=err_desc, kpi="DATABASE CREATION")
            raise Exception(f"{err}")

    def get_active_tables(self, use_case):
        """
        Method to fetch existing list of tables in Databricks Database
        :param use_case: Use case name
        :return: list containing table names
        """
        # TODO: Use spark catalog
        tables = [row["tableName"].upper() for row in
                  self.engine.sql(f"""SELECT * FROM {self.database_sys_name}.{DEPLOY_TABLE_DETAILS} 
                  WHERE tableType='{use_case}' and tableStatus='ACTIVE'""").collect()]
        return tables

    def get_database_tables(self, database):
        """
        Method to fetch existing list of tables in Databricks Database
        :param database: Database name
        :return: list containing table names
        """
        # TODO: Use spark catalog
        tables = [row["tableName"].upper() for row in self.engine.sql(f'SHOW TABLES IN {database}').collect()]
        return tables

    def get_schema(self, database, table_name):
        """
        Method to fetch to schema of existing Databricks Table
        :param database: Database name
        :param table_name: Table name
        :return existing_columns: Table schema as dictionary, where column name and type
                                  are dictionary key and value respectively
        """
        try:
            existing_schema = self.engine.read.table(f"{database.lower()}.{table_name.lower()}").dtypes

            # Extract the column names from the existing schema
            if table_name.upper() not in self.system_config_data.keys():
                existing_columns = {row[0].lower(): row[1].lower() for row in existing_schema}
            else:
                existing_columns = {row[0]: row[1].lower() for row in existing_schema}

            return existing_columns
        except Exception as err_desc:
            self.console_logger(mode="INFO")(f"TABLE {table_name} NOT FOUND in SCHEMA {database}")
            return {}

    def get_partition_columns(self, database_name: str, table_name: str):
        """Method to fetch partition columns of given table in Databricks
        :param database_name: Database name
        :param table_name: Table name
        :return partition_columns: List of partition columns
        """
        metadata = self.engine.sql(f"DESCRIBE EXTENDED {database_name}.{table_name}").collect()
        # Find the start and end indices of the Partition Information section
        start_index = None
        end_index = None
        for i, row in enumerate(metadata):
            if "PARTITION INFORMATION".lower() in row['col_name'].lower():
                start_index = i + 2  # Skip the header lines
            elif start_index is not None and not row['col_name'].strip():
                end_index = i
                break
        if start_index is not None:
            # Extract the partition columns from the metadata
            partition_columns = [row['col_name'].strip() for row in metadata[start_index:end_index]]
        else:
            partition_columns = list()

        return partition_columns

    def get_create_query(self, table_properties: dict, database_name: str, table_name: str):
        """
        Method that generated bearer token for authentication.
        :param table_properties: table config containing schema and props
        :param database_name: Database name
        :param table_name: Table name
        :return create_query: String of the Create External Table query
        """
        column_string = ""
        for column in table_properties[table_name]['schema']:
            column_string = column_string + f"{column['column_name']} {column['data_type'].lower()},"
            if column['description']:
                column_description = column['description']
            else:
                column_description = ""
            self.column_dict.append({"runId": self.run_id,
                                     "runDate": self.run_date,
                                     "originalName": str(column['column_name']),
                                     "columnName": column['column_name'],
                                     "tableName": table_name.upper(),
                                     "columnOrder": int(column['column_order']),
                                     "columnType": column['data_type'].lower(),
                                     "columnStatus": "ACTIVE",
                                     "createdDate": self.run_date,
                                     "modifiedDate": self.run_date,
                                     "columnDescription": column_description})
        if table_properties[table_name]['table_properties']:
            tbl_props = self.compare_default_properties(table_properties[table_name]['table_properties'])
            self.console_logger(mode="INFO")(f"USED CONFIG PARAMETERS FOR {table_name}")
        else:
            tbl_props = DEFAULT_TBL_PROPERTIES
            self.console_logger(mode="INFO")(f"USED DEFAULT PARAMETERS FOR {table_name}")
        options_string = "TBLPROPERTIES ("
        for options in tbl_props.split(','):
            option = options.split(':')
            options_string = options_string + f"'{option[0]}'='{option[1]}',"
        options_string = options_string[:-1] + ")"
        if len(table_properties[table_name]['partition_by']) > 0:
            partition_string = f"PARTITIONED BY ({','.join(table_properties[table_name]['partition_by'])})"
        else:
            partition_string = ""
        if len(table_properties[table_name]['primary']) > 0:
            primary_string = f", PRIMARY KEY ({','.join(table_properties[table_name]['primary'])})"
        else:
            primary_string = ""
        storage_paths = dict()
        if self.uc_enabled:
            storage_paths = self.global_config[self.mode]['storage_accounts']
            storage_paths['tgt_stog_acc'] = self.global_config[self.mode]["catalogs"]["tgt_stog_acc"]
            storage_paths['app_name'] = self.app_name.upper()
            storage_paths['base_path'] = self.global_config['global.properties']['base_path']. \
                format(**storage_paths)
        else:
            storage_paths['app_name'] = self.app_name.upper()
            storage_paths['base_path'] = self.global_config['global.properties']['base_path']. \
                format(**storage_paths)
        create_query = f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {database_name}.{table_name}
        ({column_string[:-1]})
        USING {table_properties[table_name]['format'].lower()}
        COMMENT "{table_properties[table_name]['comment']}"
        {options_string}
        {partition_string}
        LOCATION '{table_properties[table_name]['location'].format(**storage_paths)}{self.env_mode}{table_name.upper()}'"""
        
        return create_query

    def properties_dict(self, properties: str):
        """
        Method to convert properties string to dictionary.
        :param properties: String of table properties
        :return prop_dict: Dictionary of table properties
        """
        config_prop = properties.split(',')
        prop_dict = {}
        for prop in config_prop:
            prop_list = prop.split(':')
            prop_dict[prop_list[0]] = prop_list[1]

        return prop_dict

    def compare_default_properties(self, properties: str):
        """
        Method to compare config properties to default properties.
        :param properties: String of table properties
        :return String of table properties
        """
        properties_dict = self.properties_dict(properties)
        default_config = self.properties_dict(DEFAULT_TBL_PROPERTIES)
        for prop in default_config.keys():
            if prop not in properties_dict.keys():
                properties_dict[prop] = default_config[prop]

        property_list = list()
        for key, value in properties_dict.items():
            property_list.append(f"{key}:{value}")
        return ','.join(property_list)

    def alter_table_properties(self, database: str, table: str, properties: str, use_case: str):
        """
        Method to change and add existing table properties
        :param database: Database name
        :param table: Table name
        :param properties: Delta Table properties
        """
        # DELETE Properties
        del_prop = list()
        config_properties = list()
        indicator = False
        for options in properties.split(','):
            config_properties.append(options.replace(":", "="))
        try:
            logged_properties = self.engine.sql(
                f"""SELECT tblProperties FROM {self.database_sys_name}.{DEPLOY_TABLE_DETAILS} WHERE tableName='{table.upper()}' 
                AND tableType = '{use_case}'""").first()[
                0]
        except:
            for row in self.engine.sql(f"DESCRIBE EXTENDED {database}.{table}").collect():
                if "Table Properties".lower() in row['col_name'].lower():
                    logged_properties = ','.join(row['data_type'].replace('=', ':')[1:-1].split(','))
        databricks_properties = list()
        for options in logged_properties.split(','):
            databricks_properties.append(options.replace(":", "="))
        if len(list(set(databricks_properties) - set(config_properties))) > 0:
            indicator = True
            for i in list(set(databricks_properties) - set(config_properties)):
                del_prop.append("'" + i.split("=")[0] + "'")

            query = f"""ALTER TABLE {database}.{table} UNSET TBLPROPERTIES (
                {','.join(del_prop)}
            )"""
            self.engine.sql(query)

        # ADD/EDIT Properties
        for row in self.engine.sql(f"DESCRIBE EXTENDED {database}.{table}").collect():
            if "Table Properties".lower() in row['col_name'].lower():
                databricks_properties = row['data_type'][1:-1].split(',')

        new_prop = list()
        if len(list(set(config_properties) - set(databricks_properties))) > 0:
            indicator = True
            for i in list(set(config_properties) - set(databricks_properties)):
                new_prop.append("'" + i.replace("=", "'='") + "'")

            query = f"""ALTER TABLE {database}.{table} SET TBLPROPERTIES (
                {','.join(new_prop)}
            )"""
            self.engine.sql(query)
        return indicator

    def source_table_info(self, config_data):
        """
        Method overwrite the source system table.
        """
        df_list = list()
        for table, properties in config_data.items():
            if 'time_stamp' in properties.keys():
                for source, timestamp in properties['time_stamp'].items():
                    df_list.append({'target': table, 'source': source,
                                    'sourceTimestamp': timestamp})
        if len(df_list) > 0:
            df = prepare_dataframe(data=df_list, engine=self.engine)
            self.write_log_source_table(table_name=SOURCE_TABLE_INFO, database=self.database_sys_name, data=df)
            self.console_logger(mode="INFO")(f"SOURCE TIMESTAMP DETAILS UPDATED FOR TABLE : {table}")

    def get_config_metadata(self, path):
        """Method to get client table schema and props present in xlsx file
        :return table_properties: Dictionary of the client tables properties
                                  whose structure is the same as that of system config
        """
        # Get the information from table properties.xlsx
        folders = list()
        table_properties = dict()
        corrupted_table = list()
        all_folders = [p for p in Path(path + "/metadata").rglob("*") if p.is_dir()]
        lowest_folders = [folder for folder in all_folders if
                          not any(subfolder.is_dir() for subfolder in folder.iterdir())]
        if len(lowest_folders) > 0:
            for folder in lowest_folders:
                folder_name = str(folder).split('metadata')[1]
                folders.append('/metadata' + folder_name)
        else:
            folders.append('/metadata')
        used_files = list()
        for folder in folders:
            files = glob.glob(os.path.join(f"{path}/{folder}", '*'))
            for file in files:
                if os.path.isfile(file):
                    file_name = os.path.basename(file)
                    file_name = file_name.split('.')[0]
                    if self.table_select.upper() == 'ALL':
                        existing_columns = self.get_schema(database=self.database_name, table_name=file_name)
                        self.console_logger(mode="INFO")(f"READING CONFIG FILE FOR {file_name}")
                        with open(file, "r", encoding="utf-8") as fstream:
                            config_data = yaml.safe_load(fstream)
                        used_files.append(file_name)
                    else:
                        if file_name in self.table_select_list:
                            existing_columns = self.get_schema(database=self.database_name, table_name=file_name)
                            self.console_logger(mode="INFO")(f"READING CONFIG FILE FOR {file_name}")
                            with open(file, "r", encoding="utf-8") as fstream:
                                config_data = yaml.safe_load(fstream)
                            used_files.append(file_name)
                        else:
                            continue
                partition_dict = list()
                column_name_list = list()
                primary_list = list()
                column_order_list = list()
                attribute_list = list()
                for column in config_data['schema']:
                    column_name_list.append(column['column_name'].lower())
                    column_order_list.append(column['column_order'])
                    column['column_name'] = column['column_name'].lower()
                    if column['dependent_column']:
                        column['dependent_column'] = column['dependent_column'].lower()
                    if 'is_partition' in column.keys():
                        if column['action'] == 'RENAME':
                            if existing_columns == {}:
                                partition_dict.append({'column_name': column['column_name'].strip().lower(),
                                                       'partition_order': int(column['is_partition'])})
                            elif column['column_name'].strip().lower() not in list(existing_columns.keys()):
                                partition_dict.append({'column_name': column['column_name'],
                                                       'partition_order': int(column['is_partition'])})
                            else:
                                partition_dict.append({'column_name': column['column_name'].strip().lower(),
                                                       'partition_order': int(column['is_partition'])})
                        else:
                            partition_dict.append({'column_name': column['column_name'].strip().lower(),
                                                   'partition_order': int(column['is_partition'])})
                    if 'is_primary' in column.keys():
                        if column['is_primary'] == 'Y':
                            primary_list.append(column['column_name'].strip().lower())
                    if "is_attribute" in column.keys():
                        if column['is_attribute'] =='Y':
                            attribute_list.append(column['column_name'].strip().lower())

                schema_list = config_data['schema']
                schema_list = remove_duplicate(list_of_dicts=schema_list, reference_key='column_name')
                partition_dict = remove_duplicate(list_of_dicts=partition_dict, reference_key='column_name')
                partition_list = ordered_list(list_of_dicts=partition_dict, order_key='partition_order',
                                              component_key='column_name')
                if 'processed_date' not in column_name_list:
                    schema_list.append({"column_name": 'processed_date',
                                        "data_type": 'timestamp',
                                        "action": None,
                                        "column_order": column_order_list[len(column_order_list) - 1] + 1,
                                        "dependent_column": None,
                                        "description": "Column to maintain Processed Date"})
                if len(partition_list) == len(remove_duplicate(list_of_dicts=partition_dict,
                                                               reference_key='partition_order')):
                    self.console_logger(mode="INFO")(f"CONFIG PARTITION CHECKED FOR TABLE : {file_name}")
                    config_data['schema'] = schema_list
                    config_data['partition_by'] = partition_list
                    config_data['primary'] = primary_list
                    config_data['attribute_key'] = attribute_list
                    table_properties[file_name.strip()] = config_data
                else:
                    self.console_logger(mode="ERROR")(f"ERROR IN CONFIG PARTITION ORDER FOR TABLE: {file_name}")
                    corrupted_table.append(file_name.strip().upper())
        self.console_logger(mode="INFO")(f"CORRUPTED TABLES: {str(corrupted_table)}")
        for error_table in corrupted_table:
            del table_properties[error_table]
        self.console_logger(mode="INFO")("COLLECTED CLIENT TABLE PROPERTIES")
        if self.table_select.upper() != 'ALL':
            unused_files = list(set(self.table_select_list) - set(used_files))
            self.console_logger(mode="INFO")(f"TABLE METADATA NOT FOUND FOR: {str(unused_files)}")
        return table_properties

    def alter_schema_explicit(self, table_name: str, config_schema: str, database: str, partition_check: bool):
        """
        Method to change column type and change partition columns
        :param table_name: Table Name
        :param config_schema: Schema present in config file
        :param database: Database name
        :param column_type: Boolean parameter to ensure column type change
                      If false partition columns will be altered
        """
        existing_schema = self.get_schema(database=database, table_name=table_name)
        df = self.engine.read.table(f"{database}.{table_name}")
        affected_columns = list()
        # if column_type:
        indicator = False
        for column in config_schema['schema']:
            if column['action'] == 'RENAME':
                if column['column_name'] not in existing_schema.keys():
                    indicator = True
                    # self.engine.sql(f"ALTER TABLE {database}.{table_name} RENAME COLUMN \
                    #     {column['dependent_column']} TO {column['column_name']}")
                    df = df.withColumnRenamed(f"{column['dependent_column']}",
                                              f"{column['column_name']}")
                    df = df.withColumn(f"{column['column_name']}",
                                       col(f"{column['column_name']}").cast(f"{column['data_type'].lower()}"))
                    affected_columns.append(column['column_name'])
                    if column['description']:
                        column_description = column['description']
                    else:
                        column_description = ""
                    self.console_logger(mode="INFO")(
                        f"{column['dependent_column']} TO BE RENAMED TO {column['column_name']} \
                                                                             FOR TABLE {table_name}")
                    self.column_dict.append({"runId": self.run_id,
                                             "runDate": self.run_date,
                                             "originalName": column['dependent_column'],
                                             "columnName": column['column_name'],
                                             "tableName": table_name.upper(),
                                             "columnOrder": int(column["column_order"]),
                                             "columnType": column['data_type'].lower(),
                                             "columnStatus": "ACTIVE",
                                             "createdDate": self.run_date,
                                             "modifiedDate": self.run_date,
                                             "columnDescription": column_description})
                else:
                    if column['data_type'].lower() != existing_schema[column['column_name']].lower():
                        indicator = True
                        self.console_logger(mode="INFO")(
                            f"Type changed from {existing_schema[column['column_name']]} \
                                            to {column['data_type']} for Column {column['column_name']} in Table {table_name}")
                        df = df.withColumn(f"{column['column_name']}",
                                           col(f"{column['column_name']}").cast(f"{column['data_type'].lower()}"))
                        affected_columns.append(column['column_name'])
                        if column['description']:
                            column_description = column['description']
                        else:
                            column_description = ""
                        self.column_dict.append({"runId": self.run_id,
                                                 "runDate": self.run_date,
                                                 "originalName": column['column_name'],
                                                 "columnName": column['column_name'],
                                                 "tableName": table_name.upper(),
                                                 "columnOrder": int(column["column_order"]),
                                                 "columnType": column['data_type'].lower(),
                                                 "columnStatus": "ACTIVE",
                                                 "createdDate": self.run_date,
                                                 "modifiedDate": self.run_date,
                                                 "columnDescription": column_description})
            else:
                if column['data_type'].lower() != existing_schema[column['column_name']].lower():
                    indicator = True
                    self.console_logger(mode="INFO")(f"Type changed from {existing_schema[column['column_name']]} \
                    to {column['data_type']} for Column {column['column_name']} in Table {table_name}")
                    df = df.withColumn(f"{column['column_name']}",
                                       col(f"{column['column_name']}").cast(f"{column['data_type'].lower()}"))
                    affected_columns.append(column['column_name'])
                    if column['description']:
                        column_description = column['description']
                    else:
                        column_description = ""
                    self.column_dict.append({"runId": self.run_id,
                                             "runDate": self.run_date,
                                             "originalName": column['column_name'],
                                             "columnName": column['column_name'],
                                             "tableName": table_name.upper(),
                                             "columnOrder": int(column["column_order"]),
                                             "columnType": column['data_type'].lower(),
                                             "columnStatus": "ACTIVE",
                                             "createdDate": self.run_date,
                                             "modifiedDate": self.run_date,
                                             "columnDescription": column_description})
        if len(config_schema['partition_by']) > 0:
            if indicator:
                df.write.mode("overwrite").partitionBy(*config_schema['partition_by']). \
                    option("overwriteSchema", "true").saveAsTable(f"{database}.{table_name}")
                self.console_logger(mode="INFO")(
                    f"EXPLICIT SCHEMA CHANGED FOR TABLE {table_name} WITH PARTITION BY")
            else:
                if partition_check:
                    indicator = True
                    df.write.mode("overwrite").partitionBy(*config_schema['partition_by']). \
                        option("overwriteSchema", "true").saveAsTable(f"{database}.{table_name}")
                    self.console_logger(mode="INFO")(f"EXPLICIT PARTITION CHANGED FOR TABLE {table_name}")
        else:
            if indicator:
                df.write.mode("overwrite"). \
                    option("overwriteSchema", "true").saveAsTable(f"{database}.{table_name}")
                self.console_logger(mode="INFO")(
                    f"EXPLICIT SCHEMA CHANGED FOR TABLE {table_name}")
            else:
                if partition_check:
                    indicator = True
                    df.write.mode("overwrite"). \
                        option("overwriteSchema", "true").saveAsTable(f"{database}.{table_name}")
                    self.console_logger(mode="INFO")(
                        f"EXPLICIT PARTITION CHANGED FOR TABLE {table_name}")
        return affected_columns, indicator

    def alter_schema(self, table_name, config_schema, database):
        """
        Method to rename, add and swap columns
        :param table_name: Table name
        :param config_schema: table schema from config file
        :param database: Database name
        """
        # Extract the column names from the existing schema
        existing_columns = list(self.get_schema(database=database, table_name=table_name).keys())
        add_commands = list()
        affected_columns = list()
        indicator = False
        for index, column in enumerate(config_schema['schema']):
            if column['column_name'] in existing_columns:
                if column['action'] == 'SWAP':
                    if column['dependent_column'].strip() == 'FIRST':
                        if existing_columns.index(column['column_name']) != 0:
                            indicator = True
                            self.engine.sql(f"ALTER TABLE {database}.{table_name} ALTER COLUMN \
                                {column['column_name']} {column['dependent_column']}")
                            affected_columns.append(column['column_name'])
                            self.console_logger(mode="INFO")(
                                f"{column['column_name']} SWAPPED {column['dependent_column']} \
                                                             FOR TABLE {table_name}")
                        else:
                            self.console_logger(mode="INFO")(
                                f"{column['column_name']} ALREADY SWAPPED {column['dependent_column']} \
                                                                                         FOR TABLE {table_name}")
                    else:
                        if existing_columns[existing_columns.index(column['column_name']) - 1] != \
                                column['dependent_column']:
                            indicator = True
                            self.engine.sql(f"ALTER TABLE {database}.{table_name} ALTER COLUMN \
                                                            {column['column_name']} AFTER {column['dependent_column']}")
                            affected_columns.append(column['column_name'])
                            self.console_logger(mode="INFO")(
                                f"{column['column_name']} SWAPPED AFTER {column['dependent_column']} \
                                                                                         for TABLE {table_name}")
                        else:
                            self.console_logger(mode="INFO")(
                                f"{column['column_name']} ALREADY SWAPPED AFTER {column['dependent_column']} \
                                                                                         FOR TABLE {table_name}")
                    if column['description']:
                        column_description = column['description']
                    else:
                        column_description = ""
                    self.column_dict.append({"runId": self.run_id,
                                             "runDate": self.run_date,
                                             "originalName": str(column['column_name']),
                                             "columnName": column['column_name'],
                                             "tableName": table_name.upper(),
                                             "columnOrder": int(column["column_order"]),
                                             "columnType": column['data_type'].lower(),
                                             "columnStatus": "ACTIVE",
                                             "createdDate": self.run_date,
                                             "modifiedDate": self.run_date,
                                             "columnDescription": column_description})
                if column['action'] == 'DESCRIPTION':
                    description = self.engine.sql(f"""SELECT columnDescription FROM
                    {self.database_sys_name}.{DEPLOY_COLUMNS_TABLE} WHERE tableName='{table_name.upper()}'
                    AND columnName = '{column['column_name']}'""").first()[0]
                    # if column['description'] == description:
                    #     column_description = column['description']
                    if column['description'] != description:
                        column_description = column['description']
                        self.console_logger(mode="INFO")(f"{column['column_name']} description changed")
                        self.column_dict.append({"runId": self.run_id,
                                                 "runDate": self.run_date,
                                                 "originalName": str(column['column_name']),
                                                 "columnName": column['column_name'],
                                                 "tableName": table_name.upper(),
                                                 "columnOrder": int(column["column_order"]),
                                                 "columnType": column['data_type'].lower(),
                                                 "columnStatus": "ACTIVE",
                                                 "createdDate": self.run_date,
                                                 "modifiedDate": self.run_date,
                                                 "columnDescription": column_description})
            else:
                if column['action'] == 'RENAME':
                    if column['column_name'] not in existing_columns:
                        continue
                else:
                    if index == 0:
                        add_commands.append(f"{column['column_name']} {column['data_type'].lower()} FIRST")
                        if column['description']:
                            column_description = column['description']
                        else:
                            column_description = ""
                        self.column_dict.append({"runId": self.run_id,
                                                 "runDate": self.run_date,
                                                 "originalName": str(column['column_name']),
                                                 "columnName": column['column_name'],
                                                 "tableName": table_name.upper(),
                                                 "columnOrder": int(column["column_order"]),
                                                 "columnType": column['data_type'].lower(),
                                                 "columnStatus": "ACTIVE",
                                                 "createdDate": self.run_date,
                                                 "modifiedDate": self.run_date,
                                                 "columnDescription": column_description})
                        affected_columns.append(column['column_name'])
                        self.console_logger(mode="INFO")(
                            f"{column['column_name']} ADDED TO TABLE {table_name}")
                    else:
                        if config_schema['schema'][index - 1]['action'] == 'RENAME':
                            if config_schema['schema'][index - 1]['dependent_column'].lower() in existing_columns:
                                add_commands.append(
                                    f"{column['column_name']} {column['data_type'].lower()} AFTER \
                                    {config_schema['schema'][index - 1]['dependent_column']}")
                            else:
                                add_commands.append(
                                    f"{column['column_name']} {column['data_type'].lower()} AFTER \
                                    {config_schema['schema'][index - 1]['column_name']}")
                        else:
                            add_commands.append(
                                f"{column['column_name']} {column['data_type'].lower()} AFTER \
                                {config_schema['schema'][index - 1]['column_name']}")
                        if column['description']:
                            column_description = column['description']
                        else:
                            column_description = ""
                        self.column_dict.append({"runId": self.run_id,
                                                 "runDate": self.run_date,
                                                 "originalName": str(column['column_name']),
                                                 "columnName": column['column_name'],
                                                 "tableName": table_name.upper(),
                                                 "columnOrder": int(column["column_order"]),
                                                 "columnType": column['data_type'].lower(),
                                                 "columnStatus": "ACTIVE",
                                                 "createdDate": self.run_date,
                                                 "modifiedDate": self.run_date,
                                                 "columnDescription": column_description})
                        affected_columns.append(column['column_name'])
                        self.console_logger(mode="INFO")(
                            f"{column['column_name']} ADDED TO TABLE {table_name}")

        if len(add_commands) > 0:
            indicator = True
            self.engine.sql(f"ALTER TABLE {database}.{table_name} ADD COLUMNS " + ','.join(add_commands))
            self.console_logger(mode="INFO")(f"COLUMNS ADDED TO {table_name}: " + ','.join(add_commands))

        return affected_columns, indicator

    def delete_columns(self, database, table_name, config_schema):
        """
        Method to soft delete columns, column status will change to 'NOT ACTIVE'
        :param database: Database Name
        :param table_name: Table Name
        :param config_schema: Table schema obtained from config file
        """
        self.console_logger(mode="INFO")(f"Columns being deleted from {table_name}")
        config_columns = list()
        column_records = list()
        existing_schema = self.get_schema(database=database, table_name=table_name)
        existing_columns = set(list(existing_schema.keys()))
        affected_columns = list()

        for column in config_schema["schema"]:
            config_columns.append(column['column_name'])
            if column['description']:
                column_description = column['description']
            else:
                column_description = ""

        delete_columns = list(existing_columns - set(config_columns))
        if len(delete_columns) > 0:
            for column in delete_columns:
                # self.engine.sql(f"ALTER TABLE {database}.{table_name} DROP COLUMNS {','.join(delete_columns)}")
                affected_columns.append(column)
                column_records.append({"runId": self.run_id,
                                       "runDate": self.run_date,
                                       "originalName": column,
                                       "columnName": column,
                                       "tableName": table_name.upper(),
                                       "columnOrder": list(existing_schema).index(column),
                                       "columnType": existing_schema[column].lower(),
                                       "columnStatus": "NOT ACTIVE",
                                       "createdDate": self.run_date,
                                       "modifiedDate": self.run_date,
                                       "columnDescription": column_description})
            self.console_logger(mode="INFO")(f"{','.join(delete_columns)} COLUMNS DEACTIVATED FROM {table_name}")
        return column_records, affected_columns

    def delete_table(self, config, use_case):
        """
        Method to soft delete table, table status will change to 'NOT ACTIVE'
        :param database: Database Name
        :param config: Config Schema
        :param use_case: Table Type 'SYSTEM' or 'CLIENT'
        """
        if self.table_select.upper() == 'ALL':
            existing_tables = set(self.get_active_tables(use_case))
            config_tables = set(list(config.keys()))
            delete_log = list()
            start_time = datetime.datetime.now()
            delete_tables = list(existing_tables - config_tables)
            if len(delete_tables) > 0:
                for table in delete_tables:
                    try:
                        delete_log.append({
                            "runId": self.run_id,
                            "runDate": self.run_date,
                            "version": self.get_table_version(table_name=table,
                                                              use_case=use_case),
                            "tableName": table.upper(),
                            "tableType": use_case,
                            "tableStatus": "NOT ACTIVE",
                            "numberOfAffectedColumns": 0,
                            "startTime": start_time,
                            "endTime": datetime.datetime.now(),
                            "status": "SUCCESS",
                            "errorMsg": 'NA',
                            "createdBy": 'NA',
                            "createdDate": self.run_date,
                            "modifiedBy": 'NA',
                            "modifiedDate": self.run_date
                        })
                        self.console_logger(mode="INFO")(f"TABLE {table} SET TO NOT ACTIVE")
                    except Exception as err:
                        start_time = datetime.datetime.now()
                        delete_log.append({
                            "runId": self.run_id,
                            "runDate": str(self.run_date),
                            "version": self.get_table_version(table_name=table,
                                                              use_case=use_case),
                            "tableName": table.upper(),
                            "tableType": use_case,
                            "tableStatus": "ACTIVE",
                            "numberOfAffectedColumns": 0,
                            "startTime": start_time,
                            "endTime": datetime.datetime.now(),
                            "status": "FAILURE",
                            "errorMsg": str(err),
                            "createdBy": config[table]["created_by"],
                            "createdDate": 'NA',
                            "modifiedBy": config[table]["modified_by"],
                            "modifiedDate": str(self.run_date)
                        })
        else:
            delete_log = list()
        return delete_log

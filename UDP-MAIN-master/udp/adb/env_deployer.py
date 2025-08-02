import datetime
import traceback

from sys import exc_info
from udp.support.utils import custom_logging_exception
from udp.adb.env_generator import AppEngine
from udp.support.utils import prepare_dataframe
from udp.support.constants import DEPLOY_SUMMARY_TABLE, DEPLOY_COLUMNS_TABLE, DEPLOY_TABLE_DETAILS, \
    DEFAULT_TBL_PROPERTIES


class AppDeployer(AppEngine):
    """
    Class To Generate Databricks Environment
    """

    def __init__(self, mode: str, app_name: str, root_path: str, current_user: str,
                 db_workspace: bool, run_date: str, table_select: str):
        try:
            # TODO: Tackle table location change and manual drop
            # TODO: Add catalog method
            AppEngine.__init__(self,
                               mode=mode,
                               app_name=app_name,
                               root_path=root_path,
                               current_user=current_user,
                               db_workspace=db_workspace,
                               run_date=run_date,
                               table_select=table_select)
            self.env_status = True
            # Create sys Database if not exists
            self.create_database(self.database_sys_name)

        except Exception as err:
            self.console_logger(mode="ERROR")(f"AppEngine Process Error: {str(err)}")
            self.env_status = False
            start_time = datetime.datetime.now()
            log_dict = [{
                "runId": "NA",
                "runDate": datetime.date.today(),
                "deployDescription": "NA",
                "appTableDeployed": "NA",
                "sysTableDeployed": "NA",
                "numberOfAffectedTables": 0,
                "startTime": start_time,
                "endTime": datetime.datetime.now(),
                "status": "FAILURE",
                "errorMsg": str(err),
                "createdBy": 'NA',
                "createdDate": datetime.date.today()
            }]
            summary_dataframe = prepare_dataframe(data=log_dict, engine=self.engine)
            self.write_log_summary(table_name=DEPLOY_SUMMARY_TABLE, database=self.database_sys_name,
                                   data=summary_dataframe)
            err_desc = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                                global_config=self.global_config, task_config=self.tasks_config,
                                                job_config=self.job_config, err_msg=err, kpi="APP INITIALIZATION")
            raise Exception(f"{err_desc}")

    def create_tables(self, database_config: dict, use_case: str):
        """
        Method to create new tables and alter existing ones
        :param database_config: dictionary containing table schema and properties
        :param use_case: Takes value either SYSTEM or CLIENT
        """
        records_list = []
        self.console_logger(mode="INFO")("CREATING/ALTERING DATA TABLES")
        for table in database_config['config_data'].keys():
            if "catalog_schema_nm" in database_config['config_data'][table].keys():
                if database_config['config_data'][table]['catalog_schema_nm'] is not None:
                    config_catalog_schema = database_config['config_data'][table]['catalog_schema_nm'] \
                        .format(**self.global_config[self.mode]['catalogs'])
                    catalog_name = config_catalog_schema.split('.')[0].upper()
                    schema_name = config_catalog_schema.split('.')[1].upper()
                else:
                    catalog_name = self.database_sys_name.split('.')[0].upper()
                    schema_name = self.database_sys_name.split('.')[1].upper()
            else:
                catalog_name = self.database_sys_name.split('.')[0].upper()
                schema_name = self.database_sys_name.split('.')[1].upper()
            # if "target_schema" in database_config['config_data'][table].keys():
            #     if database_config['config_data'][table]['target_schema'] is not None:
            #         schema_name = database_config['config_data'][table]['target_schema'] \
            #             .format(**self.global_config[self.mode]['catalogs'])
            #         schema_name = schema_name.upper()
            #     else:
            #         schema_name = self.app_name.upper()
            # else:
            #     schema_name = self.app_name.upper()
            # if self.mode in ["DEV", "LOCAL", "UNIT-TEST", "UAT"] and self.multi_env:
            #     schema_name = f"{schema_name}_{self.mode.upper()}"
            if "attribute_key" in database_config['config_data'][table].keys():
                attribute_key = database_config['config_data'][table]['attribute_key']
            else:
                attribute_key = list()
            # self.create_database(f"{catalog_name}.{schema_name}")
            try:
                table_list = self.get_database_tables(database=f"{catalog_name}.{schema_name}")
            except:
                table_list = []

            if table.upper() not in table_list:
                try:
                    self.console_logger(mode="INFO")(f"CREATING TABLE: {table}")
                    start_time = datetime.datetime.now()
                    create_query = self.get_create_query(database_config['config_data'],
                                                         f"{catalog_name}.{schema_name}", table)
                    # try:
                    self.engine.sql(create_query)
                    if database_config['config_data'][table]['table_properties']:
                        tbl_properties = self.compare_default_properties(
                            database_config['config_data'][table]['table_properties'])
                    else:
                        tbl_properties = DEFAULT_TBL_PROPERTIES
                    self.console_logger(mode="INFO")(f"CREATED TABLE : {table}")
                    # except Exception as err:
                    #     self.console_logger(mode="INFO")(f"DEFAULT PROCESS FAILED DUE TO {str(err)}")
                    #     self.console_logger(mode="INFO")(f"CREATING TABLE USING EXISTING DELTA LOCATION: {table}")
                    #     storage_paths = dict()
                    #     if self.uc_enabled:
                    #         storage_paths = self.global_config[self.mode]['storage_accounts']
                    #         storage_paths['tgt_stog_acc'] = self.global_config[self.mode]["catalogs"]["tgt_stog_acc"]
                    #         storage_paths['app_name'] = self.app_name.upper()
                    #         storage_paths['base_path'] = self.global_config['global.properties']['base_path']. \
                    #             format(**storage_paths)
                    #     else:
                    #         storage_paths['app_name'] = self.app_name.upper()
                    #         storage_paths['base_path'] = self.global_config['global.properties']['base_path']. \
                    #             format(**storage_paths)
                    #     if database_config['config_data'][table]['table_properties']:
                    #         tbl_properties = self.compare_default_properties(
                    #             database_config['config_data'][table]['table_properties'])
                    #     else:
                    #         tbl_properties = DEFAULT_TBL_PROPERTIES
                    #     table_path = f"{database_config['config_data'][table]['location'].format(**storage_paths)}{self.env_mode}/{table}"
                    #     self.engine.sql(
                    #         f"""CREATE TABLE {database_config['database_name']}.{table}
                    #         USING DELTA LOCATION '{table_path}'""")
                    #     self.console_logger(mode="INFO")(f"CREATED TABLE : {table}")
                    log_dict = {
                        "runId": self.run_id,
                        "runDate": self.run_date,
                        "version": 0,
                        "tableName": table.upper(),
                        "tableType": use_case,
                        "tableStatus": "ACTIVE",
                        "numberOfAffectedColumns": len(database_config['config_data'][table]["schema"]),
                        "startTime": start_time,
                        "endTime": datetime.datetime.now(),
                        "status": "SUCCESS",
                        "errorMsg": "NA",
                        "createdDate": self.run_date,
                        "modifiedDate": self.run_date,
                        "primaryKey": str(database_config['config_data'][table]["primary"]),
                        "partitionBy": str(database_config['config_data'][table]["partition_by"]),
                        "tblProperties": tbl_properties,
                        "targetCatalog": catalog_name,
                        "targetSchema": schema_name,
                        "attributeKey": str(attribute_key)
                    }
                    records_list.append(log_dict)

                except Exception as err:
                    self.console_logger(mode="ERROR")(f"Create Table Error for {table}: {str(err)}")
                    start_time = datetime.datetime.now()
                    log_dict = {
                        "runId": self.run_id,
                        "runDate": self.run_date,
                        "version": -1,
                        "tableName": table.upper(),
                        "tableType": use_case,
                        "tableStatus": "NA",
                        "numberOfAffectedColumns": 0,
                        "startTime": start_time,
                        "endTime": datetime.datetime.now(),
                        "status": "FAILURE",
                        "errorMsg": str(err),
                        "createdDate": self.run_date,
                        "modifiedDate": self.run_date,
                        "primaryKey": str(database_config['config_data'][table]["primary"]),
                        "partitionBy": str(database_config['config_data'][table]["partition_by"]),
                        "tblProperties": 'NA',
                        "targetCatalog": catalog_name,
                        "targetSchema": schema_name,
                        "attributeKey": str(attribute_key)
                    }
                    records_list.append(log_dict)
            else:
                try:
                    start_time = datetime.datetime.now()
                    indicator_list = list()
                    partition_check = False
                    self.console_logger(mode="INFO")(f"ALTERING TABLE : {table}")
                    if self.get_partition_columns(database_name= f"{catalog_name}.{schema_name}",
                                                  table_name=table) \
                            != database_config['config_data'][table]['partition_by']:
                        self.console_logger(mode="INFO")(f"PARTITION ORDER DID NOT \
                                                MATCH, HENCE OVERWRITING TABLE: {table}")
                        partition_check = True
                    self.console_logger(mode="INFO")(f"PARTITION ORDER MATCHED FOR TABLE : {table}")
                    affected_columns, indicator = self.alter_schema(
                        table_name=table,
                        config_schema=database_config['config_data'][table],
                        database= f"{catalog_name}.{schema_name}"
                    )
                    indicator_list.append(indicator)
                    if database_config['config_data'][table]['table_properties']:
                        tbl_properties = self.compare_default_properties(
                            database_config['config_data'][table]['table_properties'])
                        indicator = self.alter_table_properties(database=f"{catalog_name}.{schema_name}",
                                                                table=table,
                                                                properties=tbl_properties,
                                                                use_case=use_case)
                        indicator_list.append(indicator)
                        self.console_logger(mode="INFO")(f"USING CONFIG PROPERTIES FOR {table}")
                    else:
                        tbl_properties = DEFAULT_TBL_PROPERTIES
                        indicator = self.alter_table_properties(database= f"{catalog_name}.{schema_name}",
                                                                table=table,
                                                                properties=tbl_properties,
                                                                use_case=use_case)
                        indicator_list.append(indicator)
                        self.console_logger(mode="INFO")(f"USING DEFAULT PROPERTIES FOR {table}")
                    affected_columns_explicit, indicator = self.alter_schema_explicit(
                        table_name=table,
                        config_schema=database_config['config_data'][table],
                        database= f"{catalog_name}.{schema_name}",
                        partition_check=partition_check
                    )
                    column_records, affected_columns_deleted = self. \
                        delete_columns(database= f"{catalog_name}.{schema_name}",
                                       table_name=table,
                                       config_schema=database_config['config_data'][table])
                    self.column_dict = self.column_dict + column_records

                    indicator_list.append(indicator)
                    if True in indicator_list:
                        run_id = self.run_id
                        run_date = self.run_date
                        version = self.get_table_version(table_name=table, use_case=use_case) + 1
                    else:
                        logged_properties = self.engine.sql(
                            f"""SELECT runId,runDate FROM {self.database_sys_name}.{DEPLOY_TABLE_DETAILS} 
                            WHERE tableName='{table.upper()}' AND tableType = '{use_case}'""").first()
                        run_id = logged_properties['runId']
                        run_date = logged_properties['runDate']
                        version = self.get_table_version(table_name=table, use_case=use_case)
                    log_dict = {
                        "runId": run_id,
                        "runDate": run_date,
                        "version": version,
                        "tableName": table.upper(),
                        "tableType": use_case,
                        "tableStatus": "ACTIVE",
                        "numberOfAffectedColumns": len(set(affected_columns + affected_columns_explicit +
                                                           affected_columns_deleted)),
                        "startTime": start_time,
                        "endTime": datetime.datetime.now(),
                        "status": "SUCCESS",
                        "errorMsg": "NA",
                        "createdDate": run_date,
                        "modifiedDate": self.run_date,
                        "primaryKey": str(database_config['config_data'][table]["primary"]),
                        "partitionBy": str(database_config['config_data'][table]["partition_by"]),
                        "tblProperties": tbl_properties,
                        "targetCatalog": catalog_name,
                        "targetSchema": schema_name,
                        "attributeKey": str(attribute_key)
                    }
                    records_list.append(log_dict)
                except Exception as err:
                    self.console_logger(mode="ERROR")(f"Alter Table Error for {table}: {str(err)}")
                    start_time = datetime.datetime.now()
                    log_dict = {
                        "runId": self.run_id,
                        "runDate": self.run_date,
                        "version": self.get_table_version(table_name=table, use_case=use_case),
                        "tableName": table.upper(),
                        "tableType": use_case,
                        "tableStatus": "ACTIVE",
                        "numberOfAffectedColumns": 0,
                        "startTime": start_time,
                        "endTime": datetime.datetime.now(),
                        "status": "FAILURE",
                        "errorMsg": str(err),
                        "createdDate": self.run_date,
                        "modifiedDate": self.run_date,
                        "primaryKey": str(database_config['config_data'][table]["primary"]),
                        "partitionBy": str(database_config['config_data'][table]["partition_by"]),
                        "tblProperties": 'NA',
                        "targetCatalog": catalog_name,
                        "targetSchema": schema_name,
                        "attributeKey": str(attribute_key)
                    }
                    records_list.append(log_dict)
        delete_records = self.delete_table(config=database_config['config_data'],
                                           use_case=use_case)
        records_list = records_list + delete_records
        return records_list

    def create_env(self):
        """
        Method to prepare the databricks environment
        This method creates databases, adds and alters tables and logs all
        required steps
        """
        try:
            self.console_logger(mode="INFO")("CREATING DATABRICKS ENVIRONMENT")
            start_time = datetime.datetime.now()
            system_records = self.create_tables(database_config={'database_name': self.database_sys_name,
                                                                 'config_data': self.system_config_data},
                                                use_case='SYSTEM')
            self.source_table_info(config_data=self.client_config_data)
            self.console_logger(mode="INFO")("SYSTEM TABLES CREATED")
            client_records = self.create_tables(database_config={'database_name': self.database_name,
                                                                 'config_data': self.client_config_data},
                                                use_case='CLIENT')

            self.console_logger(mode="INFO")("CLIENT TABLES CREATED")
            details_dataframe = prepare_dataframe(data=client_records + system_records, engine=self.engine)
            self.write_log_detail(table_name=DEPLOY_TABLE_DETAILS, database=self.database_sys_name,
                                  data=details_dataframe)
            if len(self.column_dict) > 0:
                column_dataframe = prepare_dataframe(data=self.column_dict, engine=self.engine)
                column_dataframe = column_dataframe.drop_duplicates()
                self.write_log_column(table_name=DEPLOY_COLUMNS_TABLE, database=self.database_sys_name,
                                      data=column_dataframe)

            affected_tables = 0
            appTableDeployed = False
            sysTableDeployed = False
            for record in client_records:
                if record['numberOfAffectedColumns'] > 0:
                    affected_tables = affected_tables + 1
                    appTableDeployed = True
            for record in system_records:
                if record['numberOfAffectedColumns'] > 0:
                    affected_tables = affected_tables + 1
                    sysTableDeployed = True

            log_dict = [{
                "runId": self.run_id,
                "runDate": self.run_date,
                "deployDescription": "NA",
                "appTableDeployed": appTableDeployed,
                "sysTableDeployed": sysTableDeployed,
                "numberOfAffectedTables": affected_tables,
                "startTime": start_time,
                "endTime": datetime.datetime.now(),
                "status": "SUCCESS",
                "errorMsg": "NA",
                "createdBy": 'NA',
                "createdDate": self.run_date
            }]
            summary_dataframe = prepare_dataframe(data=log_dict, engine=self.engine)
            self.write_log_summary(table_name=DEPLOY_SUMMARY_TABLE, database=self.database_sys_name,
                                   data=summary_dataframe)
        except Exception as err:
            self.console_logger(mode="ERROR")(f"Deployment Error: {str(err)}")
            start_time = datetime.datetime.now()
            log_dict = [{
                "runId": self.run_id,
                "runDate": self.run_date,
                "deployDescription": "NA",
                "appTableDeployed": "NA",
                "sysTableDeployed": "NA",
                "numberOfAffectedTables": 0,
                "startTime": start_time,
                "endTime": datetime.datetime.now(),
                "status": "FAILURE",
                "errorMsg": str(err),
                "createdBy": 'NA',
                "createdDate": self.run_date
            }]
            summary_dataframe = prepare_dataframe(data=log_dict, engine=self.engine)
            self.write_log_summary(table_name=DEPLOY_SUMMARY_TABLE, database=self.database_sys_name,
                                   data=summary_dataframe)
            err_desc = custom_logging_exception(traceback_msg=traceback.extract_tb(exc_info()[2]),
                                                global_config=self.global_config, task_config=self.tasks_config,
                                                job_config=self.job_config, err_msg=err, kpi="TABLE DEPLOYMENT")
            raise Exception(f"{err_desc}")

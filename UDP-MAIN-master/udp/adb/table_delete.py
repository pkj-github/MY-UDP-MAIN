from delta.tables import DeltaTable
from udp.support.constants import DEPLOY_TABLE_DETAILS
from udp.base.logger import LogAppDeployer
from udp.support.utils import prepare_dataframe, custom_logging_exception

import os
import sys
import traceback


class DeleteTable(LogAppDeployer):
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
            self.table_select = table_select
            self.table_select_list = table_select.split(',')
            self.dbutils = self.get_dbutils()
        except Exception as err:
            raise err

    def is_running_in_azure_devops(self):
        return os.getenv("TF_BUILD", "").lower() == "true"

    def delete_logging(self, log_list: list):
        if len(log_list) > 0:
            log_df = prepare_dataframe(data=log_list, engine=self.engine)

            # Read delta table
            delta_table = DeltaTable.forName(
                sparkSession=self.engine,
                tableOrViewName=f"{self.database_sys_name}.{DEPLOY_TABLE_DETAILS}"
            ).alias("src")

            # Prepare Join conditions
            condition = "src.tableName = tgt.tableName"
            # Perform Upserts
            (delta_table
             .merge(log_df.alias("tgt"), condition=condition)
             .whenMatchedUpdate(set={
                "src.tableStatus": "tgt.tableStatus",
                "src.modifiedBy": "tgt.modifiedBy",
                "src.modifiedDate": "tgt.modifiedDate",
            })
             .execute())
            self.console_logger(mode="INFO")(f"LOGGING FOR SUCCESSFUL TABLES")
        else:
            self.console_logger(mode="INFO")(f"LOG INFO NOT CREATED")

    def delete_table(self):
        if not self.is_running_in_azure_devops():
            self.console_logger(mode="INFO")("THIS SCRIPT CAN ONLY BE RUN IN AZURE DEVOPS")
            sys.exit(1)
        else:
            self.console_logger(mode="INFO")("RUNNING IN AZURE DEVOPS")
            try:
                current_table_df = self.engine.table(f"{self.database_sys_name}.{DEPLOY_TABLE_DETAILS}")
                current_table_df = current_table_df.filter(current_table_df.tableType.isin(['CLIENT'])) \
                    .filter(current_table_df.tableStatus.isin(['ACTIVE', 'NOT ACTIVE']))
                if self.table_select.upper() != 'ALL':
                    # Filter by list of table names
                    current_table_df = current_table_df.filter(current_table_df.tableName.isin(self.table_select_list))
                    distinct_table_names = current_table_df.select("tableName","targetCatalog","targetSchema") \
                        .distinct()
                elif self.table_select.upper() == 'ALL':
                    # Get distinct table names
                    distinct_table_names = current_table_df.select("tableName","targetCatalog","targetSchema") \
                        .distinct()

                # Convert to a Python list
                table_name_dict = dict()
                for row in distinct_table_names.collect():
                    table_name_dict[row.tableName] = {"targetCatalog": row.targetCatalog,
                                                      "targetSchema": row.targetSchema}
                log_list = list()
                for table, table_prop in table_name_dict.items():
                    table = table.strip()
                    # Run SQL to describe the table and get location
                    self.console_logger(mode="INFO")(f"TABLE: {table}")
                    desc_df = self.engine.sql(f"DESCRIBE TABLE EXTENDED \
                                {table_prop['targetCatalog']}.{table_prop['targetSchema']}.{table.lower()}")
                    # Filter for the 'Location' row
                    location_row = desc_df.filter(desc_df.col_name == 'Location').collect()

                    # Extract the location string
                    if location_row:
                        table_location = location_row[0].data_type
                        self.console_logger(mode="INFO")(f"TABLE LOCATION: {table_location}")
                    else:
                        self.console_logger(mode="INFO")(f"TABLE LOCATION NOT FOUND FOR {table}")
                    self.dbutils.fs.rm(f"{table_location}", True)
                    self.engine.sql(f"DROP TABLE IF EXISTS \
                        {table_prop['targetCatalog']}.{table_prop['targetSchema']}.{table.lower()}")
                    self.console_logger(mode="INFO")(f"TABLE {table} IS DELETED")
                    log_list.append({
                        "tableName": table.upper(),
                        "tableStatus": "DELETED",
                        "modifiedDate": self.run_date,
                        "modifiedBy": self.current_user
                    })
                self.delete_logging(log_list)
            except Exception as err:
                self.console_logger(mode="INFO")(f"EXCEPTION LOGGING INITIATED")
                err_desc = custom_logging_exception(traceback_msg=traceback.extract_tb(sys.exc_info()[2]),
                                                    global_config=self.global_config, task_config=self.tasks_config,
                                                    job_config=self.job_config, err_msg=err, kpi="DELETE TABLE")
                self.delete_logging(log_list)
                raise Exception(err_desc)

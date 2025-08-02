from uuid import uuid4
from argparse import ArgumentParser
from udp.adb.env_deployer import AppDeployer
import datetime

if __name__ == "__main__":
    # Argument fetching
    parser = ArgumentParser()

    parser.add_argument("-m", "--mode",
                        help="Specifies Working environment.",
                        required=True)
    parser.add_argument("-a", "--app_name",
                        help="Specifies Application Name.",
                        required=True)
    parser.add_argument("-r", "--root_path",
                        help="Specifies Root path of config file.",
                        required=True)
    parser.add_argument("-cu", "--current_user",
                        help="Specifies Name of the Job.",
                        required=True)
    parser.add_argument("-d", "--db_workspace",
                        help="Specifies Whether the task is running on Databricks or not.",
                        default=False)
    parser.add_argument("-t", "--table_select",
                        help="Tables to be deployed.",
                        required=True)
    args = parser.parse_args()

    env_obj = AppDeployer(mode=args.mode, app_name=args.app_name,
                          root_path=args.root_path,
                          current_user=args.current_user,
                          db_workspace=args.db_workspace,
                          run_date=str(datetime.date.today()),
                          table_select=args.table_select)

    env_obj.create_env()
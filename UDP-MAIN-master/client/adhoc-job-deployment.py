from argparse import ArgumentParser
from udp.adb.job_deployer import DBEtlJobsDeploy
import json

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
    parser.add_argument("-t", "--task_group",
                        help="Specifies Name of the Task group.",
                        required=True)
    parser.add_argument("-atn", "--adhoc_task_names",
                        help="Specifies Name of the Task Name Comma Separated",
                        required=True)
    parser.add_argument("-en", "--email_notifications",
                        help="Specifies email to which notifications has to be sent",
                        required=True)
    parser.add_argument("-cu", "--current_user",
                        help="Specifies Name of the Job.",
                        required=True)
    parser.add_argument("-cp", "--custom_props",
                        help="Specifies email to which notifications has to be sent",
                        required=True)
    parser.add_argument("-d", "--db_workspace",
                        help="Specifies Whether the task is running on Databricks or not.",
                        default=False)
    args = parser.parse_args()

    # Instance Creation
    deployer = DBEtlJobsDeploy(mode=args.mode,
                               app_name=args.app_name,
                               root_path=args.root_path,
                               current_user=args.current_user,
                               db_workspace=args.db_workspace)

    deployer.deploy_adhoc_job(task_group=args.task_group, adhoc_task_names=args.adhoc_task_names,
                              app_name=args.app_name,
                              email_notifications=args.email_notifications,
                              custom_props=args.custom_props)

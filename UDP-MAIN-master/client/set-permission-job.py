from argparse import ArgumentParser
from udp.adb.job_deployer import DBEtlJobsDeploy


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
    parser.add_argument("-j", "--job_name",
                        help="Specifies Name of the Job.",
                        required=True)
    parser.add_argument("-pr", "--permission_required",
                        help="Specifies Name of the permission required.",
                        required=True)
    parser.add_argument("-ug", "--user_group",
                        help="Specifies Name of the Group for Access.",
                        required=True)
    parser.add_argument("-cu", "--current_user",
                        help="Specifies Name of the current user.",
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

    deployer.set_permission(job_name=args.job_name, permission_required=args.permission_required,
                            user_group=args.user_group)

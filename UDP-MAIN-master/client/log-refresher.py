from datetime import datetime
from argparse import ArgumentParser
from udp.base.logger import LogTransformer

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
    parser.add_argument("-d", "--db_workspace",
                        help="Specifies Whether the task is running on Databricks or not.",
                        default=False)
    args = parser.parse_args()

    refresher = LogTransformer(
        mode=args.mode,
        app_name=args.app_name,
        root_path=args.root_path,
        db_workspace=args.db_workspace,
        job_id="1118106318917031",
        job_run_id="2944956",
        run_date=str(datetime.now().date())
    )
    refresher.refresh_etl_log_table(log_table_name="etl_log")

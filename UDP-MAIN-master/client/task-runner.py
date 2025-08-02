from uuid import uuid4
from argparse import ArgumentParser
from datetime import datetime
from udp.engine.transformer import TaskTransformer

import calendar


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
    parser.add_argument("-t", "--task_group",
                        help="Specifies Name of the Task group.",
                        required=True)
    parser.add_argument("-d", "--db_workspace",
                        help="Specifies Whether the task is running on Databricks or not.",
                        default=False)
    parser.add_argument("-tn", "--task_name",
                        help="Specifies Element in task",
                        required=True)
    parser.add_argument("-cid", "--cluster_id",
                        help="Specifies Element in task",
                        required=True)
    parser.add_argument("-cu", "--current_user",
                        help="Specifies Element in task",
                        required=True)
    parser.add_argument("-cp", "--custom_props",
                        help="Custom properties for task run",
                        required=False)

    args = parser.parse_args()
    time_stamp = calendar.timegm(datetime.now().timetuple())

    # Static JOB PROPS
    job_props = {
        "jobId": str(time_stamp+1234),
        "jobName": args.job_name,
        "jobRunId": str(time_stamp+1234567),
        "taskRunId": uuid4(),
        "jobTriggerType": "manually_local",
        "jobTriggerTime": time_stamp,
        "clusterId": args.cluster_id,
        "userId": args.current_user
    }


    # Main Handler
    transformer = TaskTransformer(
        mode=args.mode,
        app_name=args.app_name,
        root_path=args.root_path,
        job_name=args.job_name,
        task_name=args.task_name,
        task_group=args.task_group,
        job_props=job_props,
        custom_props=None,
        db_workspace=args.db_workspace
    )

    if transformer.job_status:
        parameters = transformer.run_validation_task()

        if parameters["validation_status"] and parameters["api"] == 'SQL':
            transformer.run_sql_task()


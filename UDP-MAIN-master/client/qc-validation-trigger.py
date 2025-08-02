from uuid import uuid4
from argparse import ArgumentParser
from datetime import datetime
from udp.engine.validation import QCValidation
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
    parser.add_argument("-cid", "--cluster_id",
                        help="Specifies Element in task",
                        required=True)
    parser.add_argument("-cu", "--current_user",
                        help="Specifies Element in task",
                        required=True)

    args = parser.parse_args()
    time_stamp = calendar.timegm(datetime.now().timetuple())

    # Static JOB PROPS
    job_props = {
        "jobId": str(563776247771870),
        "jobName": args.job_name,
        "jobRunId": str(9109211),
        "validationType": "post_validation",
        "clusterId": args.cluster_id,
        "userId": args.current_user
    }

    validation = QCValidation(
        mode=args.mode,
        app_name=args.app_name,
        root_path=args.root_path,
        job_name=args.job_name,
        task_group=args.task_group,
        job_props=job_props
    )

    if validation.obj_init:
        validation.run_qc_checks()
    if job_props["validationType"] == "pre_validation":
        validation.pre_validation_email_trigger()
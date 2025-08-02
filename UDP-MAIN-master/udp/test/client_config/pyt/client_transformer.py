from udp.engine.transformer import TaskTransformer
from pyspark.sql.functions import *
from pyt.scripts.content_ocr import ocr_transformer


def d_survey_transformer(parameters: dict, transformer: TaskTransformer):
    try:
        print("d_survey_transformer")
        eqm_global_two_header = parameters["source_df"]["D_SURVEY"].drop("region")
        d_survey = eqm_global_two_header.withColumn("region", lit("GLOBAL")).withColumn("indicator", lit("3"))
        d_survey = d_survey.toDF(*[c.lower() for c in d_survey.columns])

        udp_update = {
            "run_status": "S",
            "description": "RUN SUCCESSFULLY",
            "target_df": d_survey
        }
        return udp_update

    except Exception as err_desc:
        udp_update = {
            "run_status": "S",
            "description": str(err_desc),
            "target_df": None
        }
        return udp_update

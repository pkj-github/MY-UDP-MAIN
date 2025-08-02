from udp.engine.transformer import TaskTransformer


def ocr_transformer(config_data: dict, task_transformer: TaskTransformer):
    """Transformer function"""
    try:
        print(config_data)
    except Exception as err_desc:
        task_transformer.console_logger("INFO")(f"transformer: ERROR: {err_desc}")

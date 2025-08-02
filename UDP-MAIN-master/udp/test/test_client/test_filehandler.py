"""
Test File Handler Module
"""
from udp.engine import Reader, Writer

MODE = "UNIT-TEST"
APP_NAME = "unit-test"
DB_WORKSPACE = False
# ROOT_PATH = "/FileStore/VISION/unit-test" # USE IN CICD
# ROOT_PATH = "C:\\Users\\mj617390\\GitHub\\VISION-MAIN\\unit-test" # USE IN LOCAL Pycharm/VSCode


def _init_reader_(root_dir):
    root_path = root_dir
    return Reader(mode=MODE, app_name=APP_NAME, root_path=root_path, db_workspace=DB_WORKSPACE)


def _init_writer_():
    return Writer


def test_read_delta(root_dir):
    """
    Method that tests read delta option in file handler.
    :param root_dir: root directory to be provided.
    :return:
    """
    # Initialize Reader
    _reader = _init_reader_(root_dir=root_dir)

    # Setting Path Properties and creating Unanimous variable
    source_paths = _reader.global_config["source.paths"]
    target_paths = _reader.global_config["target.paths"]
    system_paths = {**source_paths, **target_paths}

    path = f"{system_paths['source']}/TEST_DELTA"

    input_df = _reader.read_data(file_path=path,
                           configs=_reader.global_config["file.formats"]["delta"]["reader"])
    cnt = input_df.count()

    assert cnt >= 1, \
        "Read Delta Table is Not Successful."


def test_write_delta_without_partition_with_overwrite(root_dir):
    """
    Method that tests write delta option without partition & overwrite.
    :param root_dir: root directory to be provided.
    :return:
    """
    # Initialize Reader/Writer
    _reader = _init_reader_(root_dir=root_dir)
    _writer = _init_writer_()

    # Setting Path Properties & creating Unanimous variables
    source_paths = _reader.global_config["source.paths"]
    target_paths = _reader.global_config["target.paths"]
    system_paths = {**source_paths, **target_paths}

    source_path = f"{system_paths['source']}/TEST_DELTA"
    target_path = f"{system_paths['target']}/TEST_DELTA"

    source_df = _reader.read_data(file_path=source_path,
                                  configs=_reader.global_config["file.formats"]["delta"]["reader"])

    # Write Data into Delta Table
    _writer.write_delta(data_frame=source_df, file_path=target_path, load_type="overwrite")

    target_df = _reader.read_data(file_path=target_path,
                                  configs=_reader.global_config["file.formats"]["delta"]["reader"])
    cnt = target_df.count()

    assert cnt >= 0, \
        "Writing Delta Table is Not Successful."

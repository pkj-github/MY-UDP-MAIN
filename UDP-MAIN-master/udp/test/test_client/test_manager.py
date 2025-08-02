from udp.base.manager import ConfigManager, SparkSessionManager

MODE = "UNIT-TEST"
APP_NAME = "unit-test"
DB_WORKSPACE = False


def _init_config_manager_(root_dir):
    root_path = root_dir
    return ConfigManager(mode=MODE, app_name=APP_NAME, root_path=root_path, db_workspace=DB_WORKSPACE)


def test_read_config(root_dir):
    """
    Method that tests read config
    :param root_dir: root directory to be provided.
    :return:
    """
    # Initialize config_manager
    _manager = _init_config_manager_(root_dir=root_dir)

    config = _manager.read_config(config_name="global_config")

    cnt = len(config)

    assert cnt >= 1, \
        "No Data Found in Global Config."

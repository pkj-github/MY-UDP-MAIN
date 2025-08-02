""" Config test Script """
import pytest

USE_CASE_ROOT_DIT = None


def pytest_addoption(parser):
    """Command line argument"""
    parser.addoption("--root_dir", action="store", default="/FileStore/VISION/unit-test")


@pytest.fixture
def root_dir(request):
    """Method to pass database name"""
    root_dir = request.config.getoption("root_dir")
    return root_dir


def pytest_configure(config):
    """
    Method to configure parameter that can be used outside test function.
    :param config:
    :return:
    """
    global USE_CASE_ROOT_DIR
    USE_CASE_ROOT_DIR = config.getoption("--root_dir")
    return USE_CASE_ROOT_DIR

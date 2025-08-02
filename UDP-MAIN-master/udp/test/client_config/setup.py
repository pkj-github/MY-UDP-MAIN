import yaml
from setuptools import setup, find_packages

# Declarations
__author__ = "Digital Fuel DevSecOps"
__author_email__ = "CPT-DevSecOps@gsk.com"
project_name = None


def read_info(file_path: str):
    try:
        with open(file_path, "r") as fstream:
            info = yaml.safe_load(fstream)
        return info
    except Exception as err_desc:
        raise err_desc


info = read_info(file_path="info.yml")

setup(
    name=info["name"],
    version=info["version"],
    install_requires=[
        'pyyaml==6.0.2',
        'pytest==7.2.2',
        'requests==2.32.3',
        'pylint==3.2.7',
        'ipython==8.10.0',
        'setuptools==70.3.0'
    ],
    description=info['description'],
    author=__author__,
    author_email=__author_email__,
    url="http://gsk.com",
    package_dir={
        "pyt": "pyt",
        "pyt.scripts": "pyt/scripts"
    },
    packages=["pyt", "pyt.scripts"],
    include_package_data=True,
    package_data={
        '.': ['info.yml']
    },
    python_requires='>=3.9, <3.12',
    classifiers=[
        'Development Status :: 5 - Production/Stable',
        'Intended Audience :: Developers',
        'Topic :: Unified Data Framework :: Pre-Modelled KPI Layer',
        'Programming Language :: Python :: 3.9',
        'Programming Language :: Python :: 3.10',
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
    ],
    keywords='CDM, Common-Data-Model, CDM-Unified-Data-Platform'
)

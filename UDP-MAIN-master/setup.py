import setuptools
import yaml

# Declarations
__author__ = "Digital Fuel DevSecOps"
__author_email__ = "CPT-DevSecOps@gsk.com"
project_name = None


def read_info(file_path: str):
    try:
        with open(file_path, "r", encoding="utf-8") as fstream:
            info = yaml.safe_load(fstream)
        return info
    except Exception as err_desc:
        raise err_desc


info = read_info(file_path="config/info.yml")


setuptools.setup(
        name=info['name'],
        version=info['version'],
        install_requires=[
            'pyyaml==6.0.2',
            'pytest==7.2.2',
            'requests==2.32.4',
            'pylint==3.2.7',
            'ipython==8.10.0'
            ],
        description=info['description'],
        author=__author__,
        author_email=__author_email__,
        url="http://gsk.com",
        license='MIT',
        package_dir={
            "udp":  "udp",
            "udp.adb": "udp/adb",
            "udp.base": "udp/base",
            "udp.engine": "udp/engine",
            "udp.support": "udp/support",
            "config": "config",
            "system_config": "system_config",
            "cicd": "cicd"
        },
        packages=["udp", "udp.adb", "udp.base", "udp.engine", "udp.support", "config",
                  "system_config", "cicd", "client"],
        include_package_data=True,
        package_data={
            'config': ['defaults.yml', 'templates.yml', 'info.yml'],
            "system_config": ['sys_logger.yml', 'sys_metadata.yml'],
            "cicd": ["pr-check.yml", "publish-artifacts.yml"]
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
            'License :: OSI Approved :: MIT License',
        ],
        keywords='UDP, Unified-Data-Platform, Unified-Processing-Engine, UDE'
)
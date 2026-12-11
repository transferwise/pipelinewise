#!/usr/bin/env python

from setuptools import find_packages, setup

with open('README.md') as f:
    LONG_DESCRIPTION = f.read()

setup(name='pipelinewise',
      python_requires='==3.12.*',
      version='0.103.6',
      description='PipelineWise',
      long_description=LONG_DESCRIPTION,
      long_description_content_type='text/markdown',
      author='Wise',
      url='https://github.com/transferwise/pipelinewise',
      classifiers=[
          'License :: OSI Approved :: Apache Software License',
          'Programming Language :: Python :: 3 :: Only',
          'Programming Language :: Python :: 3.12',
      ],
      install_requires=[
          'argparse==1.4.0',
          'tabulate==0.8.9',
          'PyYAML==6.0.3',
          'ansible-core==2.21.5',
          'Jinja2==3.1.6',
          'joblib==1.3.2',
          'PyMySQL==1.1.3',
          'psycopg2-binary==2.9.10',
          'alembic==1.18.5',
          'croniter==6.2.4',
          'SQLAlchemy==2.0.51',     # Alembic's engine; pinned rather than implicit
          'snowflake-connector-python==4.7.3',
          # The connector allows any newer cryptography; 51.0.0 prints a DSA deprecation warning on stderr.
          'cryptography==46.0.7',
          'pipelinewise-singer-python==3.0.2+pipelinewise.0.96.1',
          'python-pidfile==3.0.0',
          'pymongo>=4.7,<4.18',
          'tzlocal>=2.0,<4.1',
          'slackclient==2.9.4',
          'sqlparse==0.6.0',
          'psutil==5.9.5',
          'ujson==5.13.0',
          'dnspython==2.1.*',
          'boto3>=1.21,<1.44',
          'chardet==4.0.0',
          'backports.tarfile==1.2.0'
      ],
      extras_require={
          'test': [
              'pre-commit==2.21.0',
              'pytest==9.0.3',
              'pytest-dependency==0.4.0',
              'pytest-cov==4.1.0',
              'python-dotenv==1.2.2',
              'ruff==0.16.1',
              'pytest-timer~=1.0',
          ]
      },
      entry_points={
          'console_scripts': [
              'pipelinewise=pipelinewise.cli:main',
              'mysql-to-snowflake=pipelinewise.fastsync.mysql_to_snowflake:main',
              'postgres-to-snowflake=pipelinewise.fastsync.postgres_to_snowflake:main',
              'mysql-to-postgres=pipelinewise.fastsync.mysql_to_postgres:main',
              'postgres-to-postgres=pipelinewise.fastsync.postgres_to_postgres:main',
              'mongodb-to-snowflake=pipelinewise.fastsync.mongodb_to_snowflake:main',
              'mongodb-to-postgres=pipelinewise.fastsync.mongodb_to_postgres:main',
              'yugabyte-to-postgres=pipelinewise.fastsync.yugabyte_to_postgres:main',
              'yugabyte-to-snowflake=pipelinewise.fastsync.yugabyte_to_snowflake:main',
              'partial-mysql-to-snowflake=pipelinewise.fastsync.partialsync.mysql_to_snowflake:main',
              'partial-postgres-to-snowflake=pipelinewise.fastsync.partialsync.postgres_to_snowflake:main',
              'partial-yugabyte-to-snowflake=pipelinewise.fastsync.partialsync.yugabyte_to_snowflake:main'
          ]
      },
      packages=find_packages(exclude=['tests*']),
      package_data={
          'schemas': [
              'pipelinewise/cli/schemas/*.json'
          ],
          'pipelinewise': [
              'logging.conf',
              'logging_debug.conf',
              'backend_db/migrations/*.ini',
              'backend_db/migrations/*.py',
              'backend_db/migrations/*.mako',
              'backend_db/migrations/versions/*.py',
          ]
      },
      include_package_data=True)

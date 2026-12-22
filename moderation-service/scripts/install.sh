#!/bin/sh
set -eu
# pgmigrate requires the psycopg2 import. Its binary wheel provides the same
# module without pg_config. PyYAML and sqlparse are pinned in requirements.txt.
python -m pip install --no-cache-dir -r requirements.txt
python -m pip install --no-cache-dir --no-deps yandex-pgmigrate==1.0.13

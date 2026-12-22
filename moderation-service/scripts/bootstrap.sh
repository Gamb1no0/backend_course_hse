#!/bin/sh
set -eu
pgmigrate -d db -c "$DATABASE_URL" -t latest migrate
python -m scripts.create_topics

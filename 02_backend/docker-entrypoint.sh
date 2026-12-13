#!/bin/sh
# Bring the database schema up to date, then start the given command (uvicorn
# by default). A failed migration rolls back and stops the container.
set -e
alembic upgrade head
exec "$@"

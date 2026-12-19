#!/usr/bin/env bash
set -euo pipefail
exec bash "$(dirname "$0")/docker/airflow_start.sh"

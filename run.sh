#!/usr/bin/env bash
# Запуск скриптов: ./run.sh hw1/task1_places_rdd.py
# PYTHONHASHSEED обязателен для PySpark на Python 3 (partitioner по строкам).
set -euo pipefail
export PYTHONHASHSEED=0
exec "$(dirname "$0")/.venv/Scripts/python.exe" "$@"

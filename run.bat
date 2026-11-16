@echo off
rem Запуск скриптов: run.bat hw1\task1_places_rdd.py
rem PYTHONHASHSEED обязателен для PySpark на Python 3.
set PYTHONHASHSEED=0
"%~dp0.venv\Scripts\python.exe" %*

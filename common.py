"""Общие настройки для запуска PySpark в локальном режиме (Windows).

Модуль выставляет JAVA_HOME/HADOOP_HOME на портативные тулзы из ./tools
и создаёт SparkSession в режиме local[*] без Spark UI.
"""

import os
import shutil
import sys
from pathlib import Path

# PySpark на Python 3 требует фиксированный hash seed для корректной
# работы partitioner'ов по строковым ключам (join, lookup и т.п.).
os.environ.setdefault("PYTHONHASHSEED", "0")

SPARK_DIR = Path(__file__).resolve().parent
DATA_DIR = SPARK_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
OUTPUT_DIR = DATA_DIR / "output" / "hw1"


def _setup_environment() -> None:
    tools = SPARK_DIR / "tools"

    # Портативный JDK (Temurin 17)
    jdks = sorted(tools.glob("jdk-*"))
    if jdks:
        java_home = jdks[-1]
        os.environ["JAVA_HOME"] = str(java_home)
        os.environ["PATH"] = str(java_home / "bin") + os.pathsep + os.environ.get("PATH", "")

    # winutils/hadoop.dll для Hadoop на Windows
    hadoop_home = tools / "hadoop"
    if (hadoop_home / "bin" / "winutils.exe").exists():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["PATH"] = str(hadoop_home / "bin") + os.pathsep + os.environ.get("PATH", "")

    # Воркеры должны запускаться тем же интерпретатором, что и драйвер,
    # иначе PySpark может подхватить системный Python без установленного pyspark.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    # Python-воркеры должны импортировать модули проекта (например, common.py),
    # иначе UDF падают с ModuleNotFoundError.
    os.environ["PYTHONPATH"] = (
        str(SPARK_DIR) + os.pathsep + os.environ.get("PYTHONPATH", "")
    )

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8")
    # воркеры PySpark тоже должны писать в UTF-8, иначе кириллица в логах ломается
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")


_setup_environment()


def get_spark(app_name: str, driver_memory: str = "4g", extra_conf: dict | None = None):
    """Создаёт (или переиспользует) SparkSession в локальном режиме.

    ``extra_conf`` — дополнительные настройки Spark (например, ``spark.jars``
    с jar-ами Kafka-коннектора для HW3).
    """
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "8")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def existing_path(*candidates: Path) -> Path:
    """Возвращает первый существующий путь из кандидатов.

    Нужен, чтобы скрипты работали и с .gz-архивами, и с распакованными
    в каталог файлами (Spark textFile читает и то, и другое).
    """
    for p in candidates:
        if p.exists():
            return p
    raise FileNotFoundError(
        "Не найден файл данных, проверены пути:\n  "
        + "\n  ".join(str(p) for p in candidates)
    )


def remove_output(path) -> None:
    """Удаляет локальную директорию результата, если она уже существует."""
    p = Path(path)
    if p.exists():
        shutil.rmtree(p)

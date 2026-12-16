"""HW3. Spark Structured Streaming: сессия, чтение Kafka, разбор событий.

Почему Structured Streaming, а не DStreams: в PySpark 3.5 Python-модуль
``pyspark.streaming.kafka`` удалён (сами DStreams помечены deprecated с 3.4),
поэтому связка «Kafka + Python-обёртка DStream» в этой версии не собирается.
Structured Streaming — тот же Spark Streaming, но на DataFrame API; окна
1 мин/10 мин с шагом 30 с реализуются корзинами по 30 с в
:mod:`hw3.windows`.
"""

import functools
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод, JAVA_HOME, PYTHONPATH

from pyspark.sql import DataFrame, functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from hw3 import config, events  # noqa: E402
from hw3.stopwords import STOPWORDS  # noqa: E402

# Схема события из топика (см. hw3/events.py). ts — время сообщения в мс
# с epoch: по нему считаются окна, чтобы задержки доставки не влияли на срезы.
EVENT_SCHEMA = StructType(
    [
        StructField("channel_id", LongType()),
        StructField("channel", StringType()),
        StructField("user_id", LongType()),
        StructField("username", StringType()),
        StructField("full_name", StringType()),
        StructField("ts", LongType()),
        StructField("date", StringType()),
        StructField("message_id", LongType()),
        StructField("text", StringType()),
    ]
)


def kafka_jars_conf() -> dict:
    """Настройки Spark с jar-ами Kafka-коннектора (ставит hw3/setup_env.py)."""
    jars = sorted(config.SPARK_KAFKA_JARS_DIR.glob("*.jar"))
    if not jars:
        raise FileNotFoundError(
            f"Нет jar-ов Kafka-коннектора в {config.SPARK_KAFKA_JARS_DIR}.\n"
            "Запустите: python hw3/setup_env.py"
        )
    return {"spark.jars": ",".join(str(jar) for jar in jars)}


def create_session(app_name: str, driver_memory: str = "4g"):
    """SparkSession с Kafka-коннектором на classpath."""
    return common.get_spark(app_name, driver_memory=driver_memory, extra_conf=kafka_jars_conf())


def fresh_checkpoint(name: str) -> str:
    """Чистый каталог checkpoint: каждый запуск читает поток с начала.

    ``startingOffsets=latest`` плюс пустой checkpoint — поток начинается с
    последнего смещения в топике, старые сообщения не переигрываются.
    """
    path = config.CHECKPOINT_DIR / name
    if path.exists():
        shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


def kafka_records(
    spark, group_id: str, topic: str | None = None, starting_offsets: str = "latest"
) -> DataFrame:
    """Сырые записи топика: строка JSON и служебное время Kafka.

    ``kafka.group.id`` намеренно не задаётся: тогда Spark сам хранит смещения
    в checkpoint и уважает ``startingOffsets``. С group.id он начинает
    подчиняться закоммиченным смещениям группы и может перечитать старое.
    ``starting_offsets='earliest'`` читает и накопленные в топике сообщения
    (полезно, если поток уже шёл, а задача запущена позже).
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", topic or config.TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw", "timestamp AS kafka_ts")
    )


def _display_user(row) -> str:
    """Обёртка для UDF: одна реализация имени в hw3/events.py."""
    return events.display_user(row.asDict() if row is not None else {})


def _extract_nouns(text: str, normalize: str, skip_first: bool) -> list[str]:
    """Обёртка для UDF: правило собственных имён из hw3/events.py."""
    return events.extract_proper_nouns(
        text or "", STOPWORDS, normalize=normalize, skip_first_in_sentence=skip_first
    )


def event_frame(records: DataFrame) -> DataFrame:
    """Разобранные события: user, text, event_ts (время сообщения)."""
    user_udf = F.udf(_display_user, StringType())
    parsed = records.select(
        F.from_json("raw", EVENT_SCHEMA).alias("event"), "kafka_ts"
    ).select("event.*", "kafka_ts")
    return (
        parsed.filter(F.col("text").isNotNull())
        # ts пишут оба продюсера; если его нет (старое сообщение), берём
        # время поступления в Kafka
        .withColumn(
            "event_ts",
            F.coalesce(F.to_timestamp(F.col("ts") / 1000), F.col("kafka_ts")),
        )
        .withColumn("user", user_udf(F.struct("username", "full_name", "user_id")))
        .filter(F.col("user").isNotNull())
        .filter(F.col("event_ts").isNotNull())
    )


def parse_moment(value: str) -> datetime:
    """Разбирает ISO-8601 момент (``2026-12-14T15:26:00Z``) в datetime UTC."""
    moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment


def filter_since(frame: DataFrame, since: str | None, until: str | None = None) -> DataFrame:
    """Оставляет события с временем сообщения в диапазоне ``[since, until]``."""
    if since:
        since_ms = int(parse_moment(since).timestamp() * 1000)
        frame = frame.filter(F.col("ts") >= since_ms)
    if until:
        until_ms = int(parse_moment(until).timestamp() * 1000)
        frame = frame.filter(F.col("ts") <= until_ms)
    return frame


def nouns_frame(
    frame: DataFrame,
    normalize: str = "trailing",
    skip_first: bool = True,
    keep=(),
) -> DataFrame:
    """Поток собственных имён существительных (по слову на строку).

    ``keep`` — дополнительные столбцы события, которые нужно сохранить рядом
    со словом (например, ``("channel",)`` для задания 3).
    """
    nouns_udf = F.udf(
        functools.partial(_extract_nouns, normalize=normalize, skip_first=skip_first),
        ArrayType(StringType()),
    )
    columns = [F.col(name) for name in keep]
    return frame.select(*columns, F.explode(nouns_udf("text")).alias("word")).filter(
        F.length("word") > 0
    )


def await_query(query, duration_minutes: float) -> None:
    """Ждёт заданное время и останавливает запрос."""
    import time

    deadline = time.time() + duration_minutes * 60
    while time.time() < deadline and query.isActive:
        time.sleep(min(5.0, max(0.5, deadline - time.time())))
    if query.isActive:
        query.stop()

"""HW3. Задание 1. Количество сообщений каждого пользователя за 1 и 10 минут.

Окна 60 с и 600 с со сдвигом 30 с: сообщения раскладываются по корзинам
по 30 с, а окно — сумма корзин (см. :mod:`hw3.windows`). Окно 10 мин «плывёт»
по 30 с, поэтому каждый микро-батч печатаются оба среза.

Формат строки результата — ``username, количество``; вывод дублируется в
``hw3/reports/task1_report.txt``.

Запуск из корня проекта (Kafka запущена, в топик кто-то пишет):

    .venv/Scripts/python.exe hw3/task1_user_messages.py
    .venv/Scripts/python.exe hw3/task1_user_messages.py --duration-min 5
"""

import argparse
import sys
import threading
from datetime import datetime
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение PySpark

from pyspark.sql import functions as F  # noqa: E402

from hw3 import config, streaming  # noqa: E402
from hw3.windows import SlidingWindowCounter  # noqa: E402

REPORT_PATH = config.REPORTS_DIR / "task1_report.txt"
_report_lock = threading.Lock()

# окна по 30 секунд — как reduceByKeyAndWindow(f, 60, 30) и (f, 600, 30)
short_counter = SlidingWindowCounter(config.WINDOW_SHORT_SECONDS, config.BATCH_SECONDS)
long_counter = SlidingWindowCounter(config.WINDOW_LONG_SECONDS, config.BATCH_SECONDS)


def _report(lines: list[str]) -> None:
    with _report_lock, REPORT_PATH.open("a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def _emit(counter: SlidingWindowCounter, seconds: int, batch_id: int) -> None:
    """Печатает и сохраняет один срез окна."""
    rows = counter.snapshot()
    if not rows:
        return
    pairs = rows[: config.TOP_N]
    total = sum(count for _, count in rows)
    title = f"окно {seconds // 60} мин" if seconds >= 60 else f"окно {seconds} с"
    header = (
        f"[{datetime.now().strftime('%H:%M:%S')}] батч {batch_id}, {title} "
        f"(сдвиг {config.BATCH_SECONDS} с): пользователей {len(rows)}, "
        f"сообщений {total:,}".replace(",", " ")
    )
    print(header)
    lines = [header]
    for user, count in pairs:
        row = f"   {user}, {count}"
        print(row)
        lines.append(row)
    _report(lines + [""])


def handle_batch(batch_df, batch_id: int) -> None:
    """foreachBatch: считает пользователей в микро-батче и двигает окна."""
    if batch_df.rdd.isEmpty():
        return
    rows = [
        (row["user"], row["bin"], row["count"])
        for row in (
            batch_df.withColumn(
                "bin", (F.unix_timestamp("event_ts") / config.BATCH_SECONDS).cast("long")
            )
            .groupBy("user", "bin")
            .count()
            .collect()
        )
        if row["bin"] is not None
    ]
    if not rows:
        return
    short_counter.add(rows)
    long_counter.add(rows)
    short_counter.prune()
    long_counter.prune()
    _emit(short_counter, config.WINDOW_SHORT_SECONDS, batch_id)
    _emit(long_counter, config.WINDOW_LONG_SECONDS, batch_id)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="HW3 задание 1: сообщения по пользователям")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.TOPIC)
    parser.add_argument(
        "--duration-min", type=float, default=0.0, help="сколько минут работать (0 — до Ctrl+C)"
    )
    parser.add_argument("--group", default=None, help="group.id Kafka (по умолчанию уникальный)")
    parser.add_argument(
        "--label",
        default=None,
        help="суффикс имени отчёта (например, telegram → task1_report_telegram.txt)",
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("latest", "earliest"),
        default="latest",
        help="откуда читать топик: только новые сообщения или с начала",
    )
    parser.add_argument(
        "--since",
        default=None,
        help="учитывать события не раньше момента (ISO 8601, UTC), например 2026-12-14T15:26:00Z",
    )
    parser.add_argument(
        "--until",
        default=None,
        help="учитывать события не позже момента (ISO 8601, UTC)",
    )
    return parser.parse_args(argv)


def main(argv=None) -> int:
    global REPORT_PATH
    args = parse_args(argv)
    config.KAFKA_BOOTSTRAP = args.bootstrap
    config.TOPIC = args.topic
    if args.label:
        REPORT_PATH = config.REPORTS_DIR / f"task1_report_{args.label}.txt"
    group = args.group or f"hw3-task1-{datetime.now().strftime('%Y%m%d%H%M%S')}"

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        "HW3. Задание 1. Сообщения пользователей в каналах Telegram\n"
        f"Топик: {config.TOPIC}, брокер: {config.KAFKA_BOOTSTRAP}\n"
        f"Окна: {config.WINDOW_SHORT_SECONDS} с и {config.WINDOW_LONG_SECONDS} с, "
        f"сдвиг {config.BATCH_SECONDS} с (корзины по {config.BATCH_SECONDS} с)\n"
        f"Запуск: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n",
        encoding="utf-8",
    )

    spark = streaming.create_session("HW3 Task1: user messages")
    print(
        f"Kafka {config.KAFKA_BOOTSTRAP}, топик {config.TOPIC}, group {group}\n"
        f"Окна {config.WINDOW_SHORT_SECONDS} с / {config.WINDOW_LONG_SECONDS} с, "
        f"сдвиг {config.BATCH_SECONDS} с"
    )

    frame = streaming.event_frame(
        streaming.kafka_records(spark, group, args.topic, args.starting_offsets)
    )
    frame = streaming.filter_since(frame, args.since, args.until)
    query = (
        frame.writeStream.foreachBatch(handle_batch)
        .option("checkpointLocation", streaming.fresh_checkpoint("task1"))
        .trigger(processingTime=f"{config.BATCH_SECONDS} seconds")
        .start()
    )

    try:
        if args.duration_min > 0:
            streaming.await_query(query, args.duration_min)
        else:
            print("Работаю до Ctrl+C…")
            query.awaitTermination()
    except KeyboardInterrupt:
        print("\nОстановлено пользователем")
    finally:
        if query.isActive:
            query.stop()
        spark.stop()

    print(f"\nОтчёт: {REPORT_PATH}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

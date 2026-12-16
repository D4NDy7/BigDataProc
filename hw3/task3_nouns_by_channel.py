"""HW3. Задание 3. Собственные имена существительные по каналам.

В [docs/BigData_HW3.md](../docs/BigData_HW3.md) условие задания 3 — заглушка
``TODO`` с одной строкой «Подсчет количества собственных имен существительных
по каналам». Реализация повторяет логику задания 2, но с группировкой по
каналам:

* правило собственных имён то же, что в задании 2 (hw3/events.py);
* накопление — агрегация ``groupBy("channel_name", "word")`` в режиме
  ``complete``: состояние по паре (канал, слово) живёт с начала запуска;
* каждые 60 секунд полный накопленный список пишется в файл
  ``data/output/hw3/task3_nouns/part-*.txt`` в формате
  ``канал, слово, количество`` (сначала каналы по алфавиту, внутри канала —
  по убыванию количества);
* по завершении в консоль печатается топ-10 слов для каждого канала.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw3/task3_nouns_by_channel.py
    .venv/Scripts/python.exe hw3/task3_nouns_by_channel.py --duration-min 2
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

REPORT_PATH = config.REPORTS_DIR / "task3_report.txt"
DUMPS_DIR = config.OUTPUT_DIR / "task3_nouns"

_report_lock = threading.Lock()
# последний срез — из него печатается топ-10 по каналам после остановки
latest = {"rows": [], "updated": None, "slices": 0}


def channel_column():
    """Название канала для группировки: title, а если пуст — его id."""
    return F.coalesce(
        F.when(F.length(F.col("channel")) > 0, F.col("channel")),
        F.col("channel_id").cast("string"),
        F.lit("unknown"),
    )


def dump_slice(batch_df, batch_id: int) -> None:
    """Сохраняет накопленные счётчики по каналам: файл среза и отчёт."""
    rows = [
        (row["channel_name"], row["word"], row["count"])
        for row in batch_df.orderBy("channel_name", F.desc("count"), "word").collect()
    ]
    if not rows:
        return

    now = datetime.now()
    latest["rows"] = rows
    latest["updated"] = now
    latest["slices"] += 1

    channels: list[str] = []
    for channel, _, _ in rows:
        if channel not in channels:
            channels.append(channel)
    total = sum(count for _, _, count in rows)

    DUMPS_DIR.mkdir(parents=True, exist_ok=True)
    dump_path = DUMPS_DIR / f"part-{now.strftime('%Y%m%d-%H%M%S')}.txt"
    with dump_path.open("w", encoding="utf-8-sig") as handle:
        handle.write("# HW3 задание 3: собственные имена существительные по каналам (накопление)\n")
        handle.write(
            f"# срез: {now.strftime('%Y-%m-%d %H:%M:%S')}, каналов {len(channels)}, "
            f"пар слово-канал {len(rows)}\n"
        )
        handle.write("# канал, слово, количество\n")
        for channel, word, count in rows:
            handle.write(f"{channel}, {word}, {count}\n")

    header = (
        f"[{now.strftime('%H:%M:%S')}] срез #{latest['slices']}: каналов {len(channels)}, "
        f"пар {len(rows)}, вхождений {total:,}".replace(",", " ")
    )
    print(header)

    lines = [header]
    for channel in channels:
        channel_rows = [(word, count) for name, word, count in rows if name == channel]
        lines.append(f"   {channel} ({len(channel_rows)} слов):")
        for word, count in channel_rows[: config.TOP_N]:
            lines.append(f"      {word}, {count}")
    print("\n".join(lines[1:]))

    with _report_lock, REPORT_PATH.open("a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
        handle.write(f"   файл среза: {dump_path.name}\n\n")


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="HW3 задание 3: собственные имена существительные по каналам"
    )
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.TOPIC)
    parser.add_argument(
        "--duration-min",
        type=float,
        default=config.NOUNS_MIN_DURATION_MINUTES,
        help=f"сколько минут накапливать (по умолчанию {config.NOUNS_MIN_DURATION_MINUTES})",
    )
    parser.add_argument(
        "--normalize",
        choices=("trailing", "all", "none"),
        default="trailing",
        help="trailing — удалять гласные и «й» в конце слова (как в задании 2), "
        "all — все гласные, none — без нормализации",
    )
    parser.add_argument(
        "--keep-first",
        action="store_true",
        help="учитывать первое слово предложения (по умолчанию пропускается)",
    )
    parser.add_argument("--group", default=None, help="group.id Kafka (по умолчанию уникальный)")
    parser.add_argument(
        "--label",
        default=None,
        help="суффикс имён отчёта и каталога срезов (например, telegram → task3_report_telegram.txt)",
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
    global REPORT_PATH, DUMPS_DIR
    args = parse_args(argv)
    config.KAFKA_BOOTSTRAP = args.bootstrap
    config.TOPIC = args.topic
    if args.label:
        REPORT_PATH = config.REPORTS_DIR / f"task3_report_{args.label}.txt"
        DUMPS_DIR = config.OUTPUT_DIR / f"task3_nouns_{args.label}"
    group = args.group or f"hw3-task3-{datetime.now().strftime('%Y%m%d%H%M%S')}"

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        "HW3. Задание 3. Собственные имена существительные по каналам\n"
        f"Топик: {config.TOPIC}, брокер: {config.KAFKA_BOOTSTRAP}\n"
        f"Срез раз в {config.NOUNS_WINDOW_SECONDS} с, накопление за весь запуск "
        f"({args.duration_min:g} мин)\n"
        f"Нормализация: {args.normalize}, первое слово предложения "
        f"{'учитывается' if args.keep_first else 'пропускается'}\n"
        f"Запуск: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n",
        encoding="utf-8",
    )
    # каталог срезов относится к текущему запуску
    if DUMPS_DIR.exists():
        for old in DUMPS_DIR.glob("part-*.txt"):
            old.unlink(missing_ok=True)

    spark = streaming.create_session("HW3 Task3: nouns by channel")
    print(
        f"Kafka {config.KAFKA_BOOTSTRAP}, топик {config.TOPIC}, group {group}\n"
        f"Срез раз в {config.NOUNS_WINDOW_SECONDS} с, накопление {args.duration_min:g} мин, "
        f"нормализация: {args.normalize}"
    )

    frame = streaming.event_frame(
        streaming.kafka_records(spark, group, args.topic, args.starting_offsets)
    )
    frame = streaming.filter_since(frame, args.since, args.until)
    frame = frame.withColumn("channel_name", channel_column())

    nouns = streaming.nouns_frame(
        frame, args.normalize, not args.keep_first, keep=("channel_name",)
    )
    counts = nouns.groupBy("channel_name", "word").count()

    query = (
        counts.writeStream.outputMode("complete")
        .foreachBatch(dump_slice)
        .option("checkpointLocation", streaming.fresh_checkpoint("task3"))
        .trigger(processingTime=f"{config.NOUNS_WINDOW_SECONDS} seconds")
        .start()
    )

    try:
        streaming.await_query(query, args.duration_min)
    except KeyboardInterrupt:
        print("\nОстановлено пользователем")
    finally:
        if query.isActive:
            query.stop()
        spark.stop()

    print("\n" + "=" * 60)
    if latest["rows"]:
        print(
            f"Топ-10 собственных имён по каналам за {args.duration_min:g} мин "
            f"(последний срез {latest['updated'].strftime('%H:%M:%S')}):"
        )
        channels: list[str] = []
        for channel, _, _ in latest["rows"]:
            if channel not in channels:
                channels.append(channel)
        for channel in channels:
            channel_rows = [(word, count) for name, word, count in latest["rows"] if name == channel]
            print(f"   {channel}:")
            for word, count in channel_rows[:10]:
                print(f"      {word}, {count}")
    else:
        print("За время работы не накоплено ни одного собственного имени.")
    print(f"\nОтчёт: {REPORT_PATH}")
    print(f"Срезы (файлы по минутам): {DUMPS_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

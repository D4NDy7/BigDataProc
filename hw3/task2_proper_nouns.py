"""HW3. Задание 2. Собственные имена существительные в сообщениях каналов.

Правило задания (docs/BigData_HW3.md): собственное имя — слово из букв русского
алфавита с заглавной буквы; первое слово предложения можно не учитывать;
гласные и «й» в конце слова удаляются.

Накопление сделано агрегацией в режиме ``complete``: Structured Streaming сам
держит состояние по слову с начала запуска, поэтому каждый минутный срез
содержит счётчики за всё время работы (в задании — не менее 30 мин).
Раз в минуту полный список сохраняется в файл
``data/output/hw3/task2_nouns/part-*.txt``, по завершении в консоль
печатается топ-10.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw3/task2_proper_nouns.py
    .venv/Scripts/python.exe hw3/task2_proper_nouns.py --duration-min 2   # дымовой прогон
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

REPORT_PATH = config.REPORTS_DIR / "task2_report.txt"
DUMPS_DIR = config.OUTPUT_DIR / "task2_nouns"

_report_lock = threading.Lock()
# последний срез — из него печатается топ-10 после остановки запроса
latest = {"rows": [], "updated": None, "slices": 0}


def dump_slice(batch_df, batch_id: int) -> None:
    """Сохраняет накопленные счётчики: файл среза и строки отчёта."""
    rows = [(row["word"], row["count"]) for row in batch_df.orderBy(F.desc("count"), F.asc("word")).collect()]
    if not rows:
        return

    now = datetime.now()
    latest["rows"] = rows
    latest["updated"] = now
    latest["slices"] += 1
    total = sum(count for _, count in rows)

    DUMPS_DIR.mkdir(parents=True, exist_ok=True)
    dump_path = DUMPS_DIR / f"part-{now.strftime('%Y%m%d-%H%M%S')}.txt"
    with dump_path.open("w", encoding="utf-8-sig") as handle:
        handle.write("# HW3 задание 2: собственные имена существительные (накопление)\n")
        handle.write(f"# срез: {now.strftime('%Y-%m-%d %H:%M:%S')}, слов {len(rows)}\n")
        handle.write("# слово, количество\n")
        for word, count in rows:
            handle.write(f"{word}, {count}\n")

    header = (
        f"[{now.strftime('%H:%M:%S')}] срез #{latest['slices']}: "
        f"слов {len(rows)}, вхождений {total:,}".replace(",", " ")
    )
    print(header)
    top_lines = [f"   {word}, {count}" for word, count in rows[: config.TOP_N]]
    for line in top_lines:
        print(line)

    with _report_lock, REPORT_PATH.open("a", encoding="utf-8") as handle:
        handle.write(header + "\n")
        handle.write("\n".join(top_lines) + "\n")
        handle.write(f"   файл среза: {dump_path.name}\n\n")


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="HW3 задание 2: собственные имена существительные")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.TOPIC)
    parser.add_argument(
        "--duration-min",
        type=float,
        default=config.NOUNS_MIN_DURATION_MINUTES,
        help=f"сколько минут накапливать (по заданию не менее {config.NOUNS_MIN_DURATION_MINUTES})",
    )
    parser.add_argument(
        "--normalize",
        choices=("trailing", "all", "none"),
        default="trailing",
        help="trailing — удалять гласные и «й» в конце слова (как в задании), "
        "all — удалять все гласные, none — без нормализации",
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
        help="суффикс имён отчёта и каталога срезов (например, telegram → task2_report_telegram.txt)",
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
        REPORT_PATH = config.REPORTS_DIR / f"task2_report_{args.label}.txt"
        DUMPS_DIR = config.OUTPUT_DIR / f"task2_nouns_{args.label}"
    group = args.group or f"hw3-task2-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    if args.duration_min < config.NOUNS_MIN_DURATION_MINUTES:
        print(
            f"Внимание: по заданию накапливать нужно не менее "
            f"{config.NOUNS_MIN_DURATION_MINUTES} мин, сейчас {args.duration_min:g} мин "
            "(годится для дымового прогона)."
        )

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        "HW3. Задание 2. Собственные имена существительные в сообщениях каналов\n"
        f"Топик: {config.TOPIC}, брокер: {config.KAFKA_BOOTSTRAP}\n"
        f"Срез раз в {config.NOUNS_WINDOW_SECONDS} с, накопление за весь запуск "
        f"({args.duration_min:g} мин)\n"
        f"Нормализация: {args.normalize}, первое слово предложения "
        f"{'учитывается' if args.keep_first else 'пропускается'}\n"
        f"Запуск: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n",
        encoding="utf-8",
    )
    # каталог срезов относится к текущему запуску: старые файлы убираем,
    # иначе смешиваются результаты разных прогонов
    if DUMPS_DIR.exists():
        for old in DUMPS_DIR.glob("part-*.txt"):
            old.unlink(missing_ok=True)

    spark = streaming.create_session("HW3 Task2: proper nouns")
    print(
        f"Kafka {config.KAFKA_BOOTSTRAP}, топик {config.TOPIC}, group {group}\n"
        f"Срез раз в {config.NOUNS_WINDOW_SECONDS} с, накопление {args.duration_min:g} мин, "
        f"нормализация: {args.normalize}"
    )

    frame = streaming.event_frame(
        streaming.kafka_records(spark, group, args.topic, args.starting_offsets)
    )
    frame = streaming.filter_since(frame, args.since, args.until)
    nouns = streaming.nouns_frame(frame, args.normalize, not args.keep_first)
    counts = nouns.groupBy("word").count()

    query = (
        counts.writeStream.outputMode("complete")
        .foreachBatch(dump_slice)
        .option("checkpointLocation", streaming.fresh_checkpoint("task2"))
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
            f"Топ-10 собственных имён за {args.duration_min:g} мин "
            f"(последний срез {latest['updated'].strftime('%H:%M:%S')}):"
        )
        for word, count in latest["rows"][:10]:
            print(f"   {word}, {count}")
    else:
        print("За время работы не накоплено ни одного собственного имени.")
    print(f"\nОтчёт: {REPORT_PATH}")
    print(f"Срезы (файлы по минутам): {DUMPS_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

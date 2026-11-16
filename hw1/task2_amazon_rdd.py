"""HW1. Задание 2. RDD API: средние рейтинги товаров Amazon Electronics.

Данные:
  ../data/raw/reviews_Electronics_5.json.gz — отзывы, по одному JSON-объекту в строке
  ../data/raw/meta_Electronics.json.gz      — товары, по одному Python-dict в строке

По требованию задания для разбора товаров используется eval (в ограниченном
окружении — без встроенных функций, чтобы данные не могли выполнить код).
Результат с товарами, у которых средний рейтинг < 3, сохраняется в
../data/output/hw1/task2_low_rated (текстовые файлы, JSON Lines).
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import OUTPUT_DIR, RAW_DIR, existing_path, get_spark, remove_output  # noqa: E402

# Поддерживаем и исходные .gz, и распакованные в каталог файлы
REVIEWS_PATH = existing_path(
    RAW_DIR / "reviews_Electronics_5.json" / "Electronics_5.json",
    RAW_DIR / "reviews_Electronics_5.json.gz",
)
META_PATH = existing_path(
    RAW_DIR / "meta_Electronics.json" / "meta_Electronics.json",
    RAW_DIR / "meta_Electronics.json.gz",
)
OUTPUT_PATH = OUTPUT_DIR / "task2_low_rated"
REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task2_report.txt"

MIN_RATING = 3.0
SAFE_GLOBALS = {"__builtins__": {}}  # eval без доступа к встроенным функциям


def parse_review(line: str):
    """Возвращает (asin, rating) или None для битой строки."""
    try:
        obj = json.loads(line)
        return obj["asin"], float(obj["overall"])
    except (ValueError, KeyError, TypeError):
        try:
            obj = eval(line, SAFE_GLOBALS, {})
            return obj["asin"], float(obj["overall"])
        except Exception:
            return None


def parse_meta(line: str):
    """Возвращает (asin, title) или None. Разбор — через eval, как в задании."""
    try:
        obj = eval(line, SAFE_GLOBALS, {})
    except Exception:
        return None
    asin = obj.get("asin")
    title = obj.get("title")
    if not asin or not title or not isinstance(title, str):
        return None
    title = " ".join(title.split())  # убираем переводы строк внутри названий
    return asin, title


def main() -> None:
    spark = get_spark("HW1 Task2: RDD Amazon ratings")
    sc = spark.sparkContext
    report: list[str] = []

    def emit(text: str = "") -> None:
        """Печатает строку и дублирует её в отчёт."""
        print(text)
        report.append(text)

    try:
        reviews = (
            sc.textFile(str(REVIEWS_PATH))
            .map(parse_review)
            .filter(lambda r: r is not None)
            .cache()
        )
        meta = (
            sc.textFile(str(META_PATH))
            .map(parse_meta)
            .filter(lambda r: r is not None)
            .cache()
        )

        emit(f"Отзывов: {reviews.count():,}")
        emit(f"Товаров с названием: {meta.count():,}\n")

        # 1. Средний рейтинг каждого товара
        ratings_sum_count = reviews.map(lambda r: (r[0], (r[1], 1))).reduceByKey(
            lambda a, b: (a[0] + b[0], a[1] + b[1])
        )
        avg_ratings = ratings_sum_count.mapValues(lambda sc_: sc_[0] / sc_[1]).cache()

        overall = avg_ratings.values().mean()
        emit(f"1) Товаров с отзывами: {avg_ratings.count():,}")
        emit(f"   Средний рейтинг по всем отзывам: {overall:.4f}")
        emit("   Примеры (asin, средний рейтинг):")
        for asin, rating in avg_ratings.take(10):
            emit(f"      {asin}  {rating:.4f}")
        emit()

        # 2. Сопоставление рейтингов с названиями товаров
        titled = avg_ratings.join(meta)  # (asin, (avg, title))
        emit(f"2) Удалось сопоставить с названием: {titled.count():,} товаров")
        emit("   Примеры:")
        for asin, (rating, title) in titled.take(10):
            emit(f"      {rating:.4f}  {title[:80]}")
        emit()

        # 3. Товары с рейтингом < 3, топ-10 с наименьшим рейтингом
        low_rated = titled.filter(lambda kv: kv[1][0] < MIN_RATING).map(
            lambda kv: (kv[0], kv[1][1], kv[1][0])
        )
        low_count = low_rated.count()
        top10 = low_rated.takeOrdered(10, key=lambda x: (x[2], x[0]))

        emit(f"3) Товаров с рейтингом < {MIN_RATING}: {low_count:,}")
        emit("   Топ-10 с наименьшим рейтингом:")
        for asin, title, rating in top10:
            emit(f"      {rating:.4f}  {asin}  {title[:80]}")
        emit()

        # 4. Сохранение результата в постоянное хранилище
        remove_output(OUTPUT_PATH)
        low_rated.map(
            lambda x: json.dumps(
                {"asin": x[0], "title": x[1], "avg_rating": round(x[2], 6)},
                ensure_ascii=False,
            )
        ).saveAsTextFile(str(OUTPUT_PATH))
        emit(f"4) Результат сохранён: {OUTPUT_PATH}")

        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text("\n".join(report) + "\n", encoding="utf-8")
        print(f"\nОтчёт сохранён: {REPORT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

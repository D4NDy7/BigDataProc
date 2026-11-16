"""HW1. Задание 3. RDD API: косинусное сходство рейтингов MovieLens.

Данные (ml-latest-small): movies.csv (movieId,title,genres),
ratings.csv (userId,movieId,rating,timestamp).

Сходство фильмов m1 и m2 считается по векторам оценок пользователей:
    cos(m1, m2) = sum_u(r_u1 * r_u2) / (||r_m1|| * ||r_m2||)
Для пар без общих пользователей сходство равно 0 и в расчёт не попадает,
что для топ-10 наиболее похожих фильмов ничего не меняет.
"""

import csv
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import RAW_DIR, get_spark  # noqa: E402

DATASET_DIR = RAW_DIR / "ml-latest-small"
MOVIES_CSV = DATASET_DIR / "movies.csv"
RATINGS_CSV = DATASET_DIR / "ratings.csv"

TARGET_MOVIE_ID = 589
TOP_N = 10
REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task3_report.txt"


def parse_rating(line: str):
    """Строка ratings.csv -> (userId, movieId, rating)."""
    row = next(csv.reader([line]))
    if len(row) < 3:
        return None
    try:
        return int(row[0]), int(row[1]), float(row[2])
    except ValueError:
        return None  # заголовок


def parse_movie(line: str):
    """Строка movies.csv -> (movieId, title)."""
    row = next(csv.reader([line]))
    if len(row) < 2:
        return None
    try:
        return int(row[0]), row[1]
    except ValueError:
        return None  # заголовок


def user_pairs(item):
    """Для одного пользователя — пары (movieId1, movieId2) с произведением оценок.

    movieId1 < movieId2, чтобы каждая пара фильмов учитывалась один раз.
    """
    _, items = item
    # уникальные оценки на фильм + сортировка по movieId
    by_movie = {}
    for movie_id, rating in items:
        by_movie[movie_id] = rating
    movies = sorted(by_movie.items())
    for i in range(len(movies)):
        m1, r1 = movies[i]
        for j in range(i + 1, len(movies)):
            m2, r2 = movies[j]
            yield (m1, m2), r1 * r2


def main() -> None:
    spark = get_spark("HW1 Task3: RDD MovieLens similarity")
    sc = spark.sparkContext
    report: list[str] = []

    def emit(text: str = "") -> None:
        """Печатает строку и дублирует её в отчёт."""
        print(text)
        report.append(text)

    try:
        ratings = (
            sc.textFile(str(RATINGS_CSV))
            .map(parse_rating)
            .filter(lambda r: r is not None)
            .cache()
        )
        titles = (
            sc.textFile(str(MOVIES_CSV))
            .map(parse_movie)
            .filter(lambda r: r is not None)
            .cache()
        )

        emit(f"Оценок: {ratings.count():,}")
        emit(f"Фильмов: {titles.count():,}\n")

        # 1. Косинусное сходство между рейтингами фильмов
        #    Нормы векторов-оценок: ||r_m|| = sqrt(sum_u r^2)
        norms = (
            ratings.map(lambda r: (r[1], r[2] * r[2]))
            .reduceByKey(lambda a, b: a + b)
            .mapValues(math.sqrt)
            .cache()
        )

        #    Скалярные произведения для пар фильмов, у которых есть общие пользователи
        dot_products = (
            ratings.map(lambda r: (r[0], [(r[1], r[2])]))
            .reduceByKey(lambda a, b: a + b)  # группировка по пользователю
            .flatMap(user_pairs)
            .reduceByKey(lambda a, b: a + b, numPartitions=8)
            .cache()
        )

        emit(f"1) Пар фильмов с общими пользователями: {dot_products.count():,}\n")

        # 2. Сходство фильма 589 с остальными фильмами
        #    (filter+collect вместо lookup: lookup на строковых ключах требует
        #     PYTHONHASHSEED, заданного до старта интерпретатора)
        target_norm_rows = norms.filter(lambda kv: kv[0] == TARGET_MOVIE_ID).collect()
        if not target_norm_rows:
            raise SystemExit(f"Фильм {TARGET_MOVIE_ID} отсутствует в рейтингах")
        target_norm = target_norm_rows[0][1]

        similarities = (
            dot_products.filter(
                lambda kv: kv[0][0] == TARGET_MOVIE_ID or kv[0][1] == TARGET_MOVIE_ID
            )
            .map(
                lambda kv: (
                    kv[0][1] if kv[0][0] == TARGET_MOVIE_ID else kv[0][0],
                    kv[1],
                )
            )
            .join(norms)  # (movieId, (dot, norm))
            .mapValues(lambda x: x[0] / (x[1] * target_norm))
            .cache()
        )

        emit(f"2) Фильмов, оценённых общими пользователями с {TARGET_MOVIE_ID}: "
             f"{similarities.count():,}\n")

        # 3. Добавляем названия фильмов; 4. топ-10 наиболее похожих
        target_title_rows = titles.filter(lambda kv: kv[0] == TARGET_MOVIE_ID).collect()
        target_title = target_title_rows[0][1] if target_title_rows else str(TARGET_MOVIE_ID)
        emit(f"3) Целевой фильм: {TARGET_MOVIE_ID} — {target_title}\n")

        top10 = (
            similarities.join(titles)
            .mapValues(lambda x: (x[0], x[1]))
            .takeOrdered(TOP_N, key=lambda kv: -kv[1][0])
        )

        emit("4) Топ-10 наиболее похожих фильмов:")
        for movie_id, (similarity, title) in top10:
            emit(f"   {similarity:.6f}  {movie_id:>6}  {title}")

        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text("\n".join(report) + "\n", encoding="utf-8")
        print(f"\nОтчёт сохранён: {REPORT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""HW4. Задание 1. Анализ датасета MovieLens.

Вариант задания определяется фамилией (код из docs/BigData_HW4.md):
для фамилии «Недорезов» вариант 35 → вариант 3 (Thriller, Sci-Fi, Adventure).
Каждый фильм может принадлежать нескольким жанрам, поэтому жанры
разворачиваются в строки (movieId, genre).

Выводится:
1. жанры и количество фильмов;
2-5. для каждого жанра варианта — топ-10 по количеству рейтингов,
     топ-10 с наименьшим количеством (>10), топ-10 и анти-топ-10 по среднему
     рейтингу при количестве рейтингов больше 10.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw4/task1_genres.py                  # small и full
    .venv/Scripts/python.exe hw4/task1_genres.py --dataset small
"""

import argparse
import sys
from pathlib import Path

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение PySpark

from pyspark.sql import functions as F  # noqa: E402

from hw4 import config, movielens  # noqa: E402


def _fmt_film(row) -> str:
    """Строка отчёта по фильму: название, число рейтингов, средний рейтинг."""
    title = (row["title"] or "")[:62]
    ratings = row["ratings"] or 0
    avg = row["avg_rating"]
    avg_text = f"{avg:.3f}" if avg is not None else "   -  "
    return f"   {title:<62} рейтингов {ratings:>8}  средний {avg_text}"


def run_dataset(spark, dataset: str, genres: list[str], report, top_n: int) -> None:
    ratings = movielens.load_ratings(spark, dataset).cache()
    movies = movielens.load_movies(spark, dataset).cache()
    n_ratings = ratings.count()
    n_movies = movies.count()
    report.emit(
        f"=== Набор: {dataset} — фильмов {n_movies:,}, рейтингов {n_ratings:,} ===".replace(",", " ")
    )

    film_genres = movielens.movie_genres(movies).cache()

    # 1) Жанры и количество фильмов
    genre_counts = (
        film_genres.groupBy("genre")
        .count()
        .orderBy(F.desc("count"), F.asc("genre"))
        .collect()
    )
    report.emit("")
    report.emit("1) Жанры и количество фильмов:")
    for row in genre_counts:
        report.emit(f"   {row['genre']:<20} {row['count']:>7,}".replace(",", " "))

    # Статистика по каждому фильму: сколько рейтингов и средний балл
    stats = ratings.groupBy("movieId").agg(
        F.count(F.lit(1)).alias("ratings"),
        F.avg("rating").alias("avg_rating"),
    )
    joined = film_genres.join(stats, "movieId", "left").cache()

    for genre in genres:
        genre_df = joined.filter(F.col("genre") == genre)
        genre_total = genre_df.count()
        with_ratings = genre_df.filter(F.col("ratings").isNotNull()).count()
        report.emit("")
        report.emit(
            f"--- Жанр {genre}: фильмов {genre_total:,} (с рейтингами {with_ratings:,}) ---".replace(",", " ")
        )

        # 2) Топ-10 по количеству рейтингов
        most_rated = (
            genre_df.filter(F.col("ratings").isNotNull())
            .orderBy(F.desc("ratings"), F.asc("title"))
            .limit(top_n)
            .collect()
        )
        report.emit(f"2) Топ-{top_n} фильмов с наибольшим количеством рейтингов:")
        if not most_rated:
            report.emit("   (нет фильмов с рейтингами)")
        for row in most_rated:
            report.emit(_fmt_film(row))

        # 3) Топ-10 с наименьшим количеством рейтингов (но больше 10)
        few_rated = (
            genre_df.filter(F.col("ratings") > 10)
            .orderBy(F.asc("ratings"), F.asc("title"))
            .limit(top_n)
            .collect()
        )
        report.emit(f"3) Топ-{top_n} фильмов с наименьшим количеством рейтингов (> 10):")
        if not few_rated:
            report.emit("   (нет фильмов с количеством рейтингов больше 10)")
        for row in few_rated:
            report.emit(_fmt_film(row))

        # 4) Топ-10 по наибольшему среднему рейтингу (рейтингов > 10)
        best_avg = (
            genre_df.filter(F.col("ratings") > 10)
            .orderBy(F.desc("avg_rating"), F.desc("ratings"), F.asc("title"))
            .limit(top_n)
            .collect()
        )
        report.emit(f"4) Топ-{top_n} фильмов с наибольшим средним рейтингом (рейтингов > 10):")
        if not best_avg:
            report.emit("   (нет фильмов с количеством рейтингов больше 10)")
        for row in best_avg:
            report.emit(_fmt_film(row))

        # 5) Топ-10 по наименьшему среднему рейтингу (рейтингов > 10)
        worst_avg = (
            genre_df.filter(F.col("ratings") > 10)
            .orderBy(F.asc("avg_rating"), F.desc("ratings"), F.asc("title"))
            .limit(top_n)
            .collect()
        )
        report.emit(f"5) Топ-{top_n} фильмов с наименьшим средним рейтингом (рейтингов > 10):")
        if not worst_avg:
            report.emit("   (нет фильмов с количеством рейтингов больше 10)")
        for row in worst_avg:
            report.emit(_fmt_film(row))

    ratings.unpersist()
    movies.unpersist()
    film_genres.unpersist()
    joined.unpersist()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="HW4 задание 1: анализ датасета")
    movielens.add_common_args(parser)
    args = parser.parse_args(argv)

    task1_variant, _ = movielens.task_variants(args.surname)
    genres = config.TASK1_GENRES[task1_variant]
    report = movielens.Report(movielens.report_path("task1", args.dataset))
    report.emit("HW4. Задание 1. Анализ датасета MovieLens")
    report.emit(
        f"Фамилия: {args.surname} → вариант {movielens.variant_for(args.surname)}, "
        f"вариант задания 1: {task1_variant} (жанры: {', '.join(genres)})"
    )

    spark = common.get_spark("HW4 Task1: genres analysis")
    try:
        for dataset in movielens.selected_datasets(args.dataset):
            run_dataset(spark, dataset, genres, report, config.TOP_N)
            report.emit("")
    finally:
        spark.stop()

    report.save()
    return 0


if __name__ == "__main__":
    sys.exit(main())

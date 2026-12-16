"""HW4. Задание 3. Факторизация матрицы рейтингов (ALS).

1. Выбор модели ALS по минимальному RMSE: кросс-валидация k-folds (k=4) на
   train_init (0.8), сетка rank=[5, 10, 15], regParam=[0.001, 0.01, 0.1, 1, 10].
   Пары валидации, которых не было в обучающем подмножестве, ALS с
   coldStartStrategy="drop" отбрасывает (по заданию RMSE тогда NaN), их число
   выводится в отчёт.
2. Лучшая модель обучается на всём train_init и оценивается на test (0.2) —
   та же тестовая выборка, что в задании 2, поэтому RMSE ALS и RMSE
   item-based CF сравниваются напрямую.
3. Сравнение рекомендаций: для нескольких пользователей выводятся топ-10
   фильмов от ALS и от item-based CF, считается пересечение списков.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw4/task3_als.py
    .venv/Scripts/python.exe hw4/task3_als.py --dataset small
"""

import argparse
import sys
import time
from pathlib import Path

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение PySpark

from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.recommendation import ALS  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from hw4 import cf, config, movielens  # noqa: E402


def _fmt(number: int) -> str:
    return f"{number:,}".replace(",", " ")


def _make_als(rank: int, reg_param: float, args) -> ALS:
    return ALS(
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        rank=rank,
        regParam=reg_param,
        maxIter=args.als_max_iter,
        coldStartStrategy="drop",
        seed=args.seed,
    )


def cross_validate(cv_data, report, args) -> tuple[int, float, float]:
    """k-fold CV по сетке rank × regParam; возвращает лучшие (rank, reg, rmse)."""
    folds = cv_data.withColumn(
        "fold", F.pmod(F.abs(F.hash("userId", "movieId")), F.lit(config.ALS_FOLDS))
    ).cache()
    fold_counts = {
        row["fold"]: row["count"] for row in folds.groupBy("fold").count().collect()
    }
    report.emit(
        "  Размеры фолдов: "
        + ", ".join(
            f"fold {k}: {_fmt(fold_counts.get(k, 0))}" for k in range(config.ALS_FOLDS)
        )
    )

    evaluator = RegressionEvaluator(
        metricName="rmse", labelCol="rating", predictionCol="prediction"
    )
    results = []
    total_fits = len(config.ALS_RANKS) * len(config.ALS_REG_PARAMS) * config.ALS_FOLDS
    fit_index = 0
    started_all = time.time()

    for rank in config.ALS_RANKS:
        for reg_param in config.ALS_REG_PARAMS:
            fold_rmses = []
            fold_nans = []
            for fold in range(config.ALS_FOLDS):
                fit_started = time.time()
                train_f = folds.filter(F.col("fold") != fold)
                val_f = folds.filter(F.col("fold") == fold)
                model = _make_als(rank, reg_param, args).fit(train_f)
                predictions = model.transform(val_f)
                rmse = evaluator.evaluate(predictions)
                # сколько пар валидации не получили прогноза (cold start)
                val_total = val_f.count()
                val_predicted = predictions.count()
                fold_rmses.append(rmse)
                fold_nans.append(val_total - val_predicted)
                fit_index += 1
                report.emit(
                    f"    rank={rank:<2} regParam={reg_param:<5g} fold={fold}: "
                    f"RMSE {rmse:.4f} (без прогноза {_fmt(val_total - val_predicted)} пар, "
                    f"{time.time() - fit_started:.1f} с) [{fit_index}/{total_fits}]"
                )
            mean_rmse = sum(fold_rmses) / len(fold_rmses)
            results.append((rank, reg_param, mean_rmse, fold_rmses, sum(fold_nans)))
            report.emit(
                f"  → rank={rank}, regParam={reg_param:g}: средний RMSE по фолдам "
                f"{mean_rmse:.4f}"
            )
            # сохраняем промежуточный результат: долгий перебор на полном наборе
            # может быть прерван, а часть отчёта уже должна остаться на диске
            report.save(silent=True)

    best_rank, best_reg, best_rmse, _, _ = min(results, key=lambda item: item[2])
    report.emit(
        f"  Лучшая модель: rank={best_rank}, regParam={best_reg:g}, "
        f"CV RMSE {best_rmse:.4f} (перебор {total_fits} моделей за "
        f"{time.time() - started_all:.1f} с)"
    )
    folds.unpersist()
    return best_rank, best_reg, best_rmse


def compare_recommendations(
    spark,
    model,
    train_init,
    similarity,
    movies,
    args,
    report,
) -> None:
    """Сравнивает топ-10 рекомендаций ALS и item-based CF для нескольких пользователей."""
    n = config.TOP_N
    top_users = [
        row["userId"]
        for row in train_init.groupBy("userId")
        .count()
        .orderBy(F.desc("count"), F.asc("userId"))
        .limit(args.users_to_compare)
        .collect()
    ]
    report.emit(
        f"  Пользователи для сравнения (с наибольшим числом оценок): {', '.join(map(str, top_users))}"
    )
    users_df = spark.createDataFrame([(int(u),) for u in top_users], ["userId"])
    als_recs = {
        int(row["userId"]): [(int(r["movieId"]), float(r["rating"])) for r in row["recommendations"]]
        for row in model.recommendForUserSubset(users_df, n).collect()
    }

    titles = {
        int(row["movieId"]): row["title"]
        for row in movies.select("movieId", "title").collect()
    }

    total_overlap = 0
    for user_id in top_users:
        user_rows = [
            row
            for row in train_init.filter(F.col("userId") == user_id)
            .select("movieId", "rating")
            .collect()
        ]
        user_ratings = {int(row["movieId"]): float(row["rating"]) for row in user_rows}
        cf_recs = cf.cf_top_n_for_user(user_ratings, similarity, user_ratings.keys(), n)
        als_ids = [movie_id for movie_id, _ in als_recs.get(user_id, [])]
        cf_ids = [movie_id for movie_id, _ in cf_recs]
        overlap = len(set(als_ids) & set(cf_ids))
        total_overlap += overlap

        report.emit("")
        report.emit(f"  Пользователь {user_id} (оценок в train_init: {len(user_ratings)}):")
        report.emit("    ALS:")
        for movie_id, score in als_recs.get(user_id, []):
            report.emit(f"      {movie_id:>7}  {score:.3f}  {(titles.get(movie_id) or '')[:60]}")
        report.emit("    CF (item-based):")
        for movie_id, score in cf_recs:
            report.emit(f"      {movie_id:>7}  {score:.3f}  {(titles.get(movie_id) or '')[:60]}")
        report.emit(f"    Пересечение топ-{n}: {overlap} из {n}")

    report.emit("")
    report.emit(
        f"  Итого: среднее пересечение топ-10 списков ALS и CF — "
        f"{total_overlap / max(len(top_users), 1):.1f} из {n}"
    )


def run_dataset(spark, dataset: str, args, report) -> None:
    ratings = movielens.load_ratings(spark, dataset).cache()
    movies = movielens.load_movies(spark, dataset).cache()
    n_ratings = ratings.count()
    train_init, test = cf.split_train_test(ratings, config.TRAIN_FRACTION, args.seed)
    n_train, n_test = train_init.count(), test.count()

    report.emit("")
    report.emit(
        f"=== Набор: {dataset} — рейтингов {_fmt(n_ratings)} "
        f"(train_init {_fmt(n_train)}, test {_fmt(n_test)}) ==="
    )

    # 1) Кросс-валидация ALS на train_init
    # Для полного набора CV идёт на подвыборке train_init (--cv-sample-frac):
    # 60 обучений ALS на 27 млн оценок занимают ~25 минут на локальной машине.
    default_cv_frac = 0.5 if dataset == "full" else 1.0
    cv_frac = default_cv_frac if args.cv_sample_frac is None else args.cv_sample_frac
    cv_data = train_init
    if cv_frac < 1.0:
        cv_data = train_init.sample(withReplacement=False, fraction=cv_frac, seed=args.seed).cache()
    cv_rows = cv_data.count()
    report.emit(
        f"1) Кросс-валидация ALS, k={config.ALS_FOLDS}, "
        f"rank={config.ALS_RANKS}, regParam={config.ALS_REG_PARAMS}, "
        f"maxIter={args.als_max_iter}"
        + (f", CV на подвыборке train_init {cv_frac:g} ({_fmt(cv_rows)} рейтингов)" if cv_frac < 1.0 else "")
        + ":"
    )
    best_rank, best_reg, best_cv_rmse = cross_validate(cv_data, report, args)
    if cv_data is not train_init:
        cv_data.unpersist()

    # 2) Лучшая модель на всём train_init → RMSE на test
    evaluator = RegressionEvaluator(
        metricName="rmse", labelCol="rating", predictionCol="prediction"
    )
    started = time.time()
    best_model = _make_als(best_rank, best_reg, args).fit(train_init)
    test_predictions = best_model.transform(test)
    als_rmse = evaluator.evaluate(test_predictions)
    test_total = n_test
    test_predicted = test_predictions.count()
    report.emit(
        f"2) Лучшая модель (rank={best_rank}, regParam={best_reg:g}) на train_init → "
        f"RMSE на test: {als_rmse:.4f} "
        f"(пар без прогноза из-за холодного старта: {_fmt(test_total - test_predicted)} "
        f"из {_fmt(test_total)}, {time.time() - started:.1f} с)"
    )

    # 3) Сравнение с item-based CF и рекомендации
    report.emit("3) Сравнение с коллаборативной фильтрацией (item-based):")
    default_sim_frac, default_test_frac = cf.default_sample_fracs(dataset)
    sim_frac = default_sim_frac if args.cf_sample_frac is None else args.cf_sample_frac
    test_frac = default_test_frac if args.cf_test_sample_frac is None else args.cf_test_sample_frac

    started = time.time()
    similarity = cf.build_item_similarity(train_init, sim_frac, args.top_k, args.seed)
    stats = cf.predict_and_rmse(train_init, test, similarity, test_frac, args.seed)
    report.emit(
        f"  RMSE item-based CF на test: {stats['rmse']:.4f} "
        f"(пар {_fmt(stats['test_rows'])}, схожесть на подвыборке {sim_frac:g}, "
        f"тест на подвыборке {test_frac:g}, {time.time() - started:.1f} с)"
    )
    report.emit(
        f"  ALS RMSE {als_rmse:.4f} против CF RMSE {stats['rmse']:.4f}: "
        + (
            f"ALS лучше на {stats['rmse'] - als_rmse:.4f}"
            if als_rmse < stats["rmse"]
            else f"CF лучше на {als_rmse - stats['rmse']:.4f}"
        )
    )

    compare_recommendations(spark, best_model, train_init, similarity, movies, args, report)
    report.save(silent=True)

    train_init.unpersist()
    test.unpersist()
    ratings.unpersist()
    movies.unpersist()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="HW4 задание 3: ALS и сравнение с CF")
    movielens.add_common_args(parser)
    cf.add_common_cf_args(parser)
    parser.add_argument(
        "--als-max-iter", type=int, default=10, help="число итераций ALS (по умолчанию 10)"
    )
    parser.add_argument(
        "--users-to-compare",
        type=int,
        default=5,
        help="сколько пользователей сравнить по рекомендациям (по умолчанию 5)",
    )
    parser.add_argument(
        "--cv-sample-frac",
        type=float,
        default=None,
        help="доля train_init для кросс-валидации (по умолчанию: small — 1.0, full — 0.5)",
    )
    args = parser.parse_args(argv)

    report = movielens.Report(movielens.report_path("task3", args.dataset))
    report.emit("HW4. Задание 3. Факторизация матрицы (ALS)")
    report.emit(f"Фамилия: {args.surname} → вариант {movielens.variant_for(args.surname)}")

    spark = common.get_spark("HW4 Task3: ALS", driver_memory="6g")
    try:
        for dataset in movielens.selected_datasets(args.dataset):
            run_dataset(spark, dataset, args, report)
    finally:
        spark.stop()

    report.save()
    return 0


if __name__ == "__main__":
    sys.exit(main())

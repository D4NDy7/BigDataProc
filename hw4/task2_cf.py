"""HW4. Задание 2. Коллаборативная фильтрация по схожести объектов.

Вариант определяется фамилией: «Недорезов» → вариант 35 → задание 2, вариант 2
(по схожести объектов / item-based).

1. Рейтинги делятся на train_init (0.8) и test (0.2); для всех значений test
   прогнозируется средний рейтинг train_init и считается RMSE (базовая линия).
2. Строится косинусная схожесть объектов по train_init (hw4/cf.py), для каждой
   пары test прогноз — средневзвешенная по схожести оценка соседних объектов,
   которые пользователь ставил в train_init; без соседей — средний рейтинг
   пользователя (или общий средний).
3. RMSE item-based CF на test сравнивается с базовой линией.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw4/task2_cf.py                  # small и full
    .venv/Scripts/python.exe hw4/task2_cf.py --dataset small
"""

import argparse
import sys
import time
from pathlib import Path

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение PySpark

from hw4 import cf, config, movielens  # noqa: E402


def _fmt(number: int) -> str:
    return f"{number:,}".replace(",", " ")


def run_dataset(spark, dataset: str, args, report) -> None:
    ratings = movielens.load_ratings(spark, dataset).cache()
    n_ratings = ratings.count()
    train, test = cf.split_train_test(ratings, config.TRAIN_FRACTION, args.seed)
    n_train, n_test = train.count(), test.count()

    report.emit("")
    report.emit(
        f"=== Набор: {dataset} — рейтингов {_fmt(n_ratings)} "
        f"(train_init {_fmt(n_train)}, test {_fmt(n_test)}) ==="
    )

    mean, baseline_rmse = cf.mean_rating_rmse(train, test)
    report.emit(
        f"1) Средний рейтинг train_init: {mean:.4f}; "
        f"RMSE константного прогноза (средним) на test: {baseline_rmse:.4f}"
    )

    default_sim_frac, default_test_frac = cf.default_sample_fracs(dataset)
    sim_frac = default_sim_frac if args.cf_sample_frac is None else args.cf_sample_frac
    test_frac = default_test_frac if args.cf_test_sample_frac is None else args.cf_test_sample_frac

    started = time.time()
    similarity = cf.build_item_similarity(train, sim_frac, args.top_k, args.seed)
    n_pairs = similarity.count()
    report.emit(
        f"2) Схожесть объектов по train_init (косинус, топ-{args.top_k} соседей на объект): "
        f"пар {_fmt(n_pairs)}"
        + (f", схожесть на подвыборке {sim_frac:g}" if sim_frac < 1.0 else "")
        + f", {time.time() - started:.1f} с"
    )

    started = time.time()
    stats = cf.predict_and_rmse(train, test, similarity, test_frac, args.seed)
    report.emit(
        f"3) Item-based CF: RMSE на test {stats['rmse']:.4f}"
        f" (пар в тестовой выборке {_fmt(stats['test_rows'])}"
        + (f", подвыборка {test_frac:g}" if test_frac < 1.0 else "")
        + f"; с соседями {_fmt(stats['with_neighbors'])}, "
        f"fallback на средний рейтинг {_fmt(stats['fallback'])}), "
        f"{time.time() - started:.1f} с"
    )
    report.emit(
        f"   Вывод: CF улучшает RMSE относительно константного прогноза на "
        f"{baseline_rmse - stats['rmse']:.4f} "
        f"({(baseline_rmse - stats['rmse']) / baseline_rmse * 100:.1f}%)"
    )

    train.unpersist()
    test.unpersist()
    ratings.unpersist()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="HW4 задание 2: коллаборативная фильтрация")
    movielens.add_common_args(parser)
    cf.add_common_cf_args(parser)
    args = parser.parse_args(argv)

    _, task2_variant = movielens.task_variants(args.surname)
    report = movielens.Report(movielens.report_path("task2", args.dataset))
    report.emit("HW4. Задание 2. Коллаборативная фильтрация")
    report.emit(
        f"Фамилия: {args.surname} → вариант {movielens.variant_for(args.surname)}, "
        f"вариант задания 2: {task2_variant} "
        f"({'по схожести пользователей' if task2_variant == 1 else 'по схожести объектов'})"
    )
    if task2_variant != 2:
        report.emit(
            "Внимание: реализован вариант 2 (item-based), а по фамилии получен вариант 1 — "
            "проверьте фамилию (--surname)."
        )

    spark = common.get_spark("HW4 Task2: item-based CF")
    try:
        for dataset in movielens.selected_datasets(args.dataset):
            run_dataset(spark, dataset, args, report)
    finally:
        spark.stop()

    report.save()
    return 0


if __name__ == "__main__":
    sys.exit(main())

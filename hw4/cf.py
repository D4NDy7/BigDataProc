"""HW4. Коллаборативная фильтрация по схожести объектов (вариант 2 задания 2).

Схожесть объектов — косинусная (как в задании 1 HW1 — без нормализации
рейтингов, но с делением на нормы векторов):

    sim(i, j) = Σ_u r_ui · r_uj / (||r_i|| · ||r_j||)

Схожесть считается только по ``train_init``. Прогноз для пары (u, i):

    r̂(u, i) = Σ_{j ∈ N_K(i) ∩ rated(u)} sim(i, j) · r_uj / Σ |sim(i, j)|

где N_K(i) — K самых похожих на i объектов. Если у пользователя нет
пересечений с соседями (или объект новый), прогноз — средний рейтинг
пользователя в train_init, а для пользователя-новичка — общий средний рейтинг.

На масштабе полного MovieLens (~33 млн оценок) попарные сочетания оценок одного
пользователя дают миллиарды пар, поэтому для полного набора схожесть считается
на детерминированной подвыборке рейтингов (``--cf-sample-frac``), а RMSE — на
подвыборке теста (``--cf-test-sample-frac``). Для small-набора всё считается
целиком.
"""

from pyspark.sql import DataFrame, functions as F, Window

def add_common_cf_args(parser) -> None:
    """Флаги коллаборативной фильтрации, общие для заданий 2 и 3."""
    parser.add_argument(
        "--top-k",
        type=int,
        default=20,
        help="сколько ближайших соседей объекта учитывать при прогнозе (по умолчанию 20)",
    )
    parser.add_argument(
        "--cf-sample-frac",
        type=float,
        default=None,
        help="доля рейтингов для расчёта схожести (по умолчанию: small — 1.0, full — 0.1)",
    )
    parser.add_argument(
        "--cf-test-sample-frac",
        type=float,
        default=None,
        help="доля тестовой выборки для оценки RMSE (по умолчанию: small — 1.0, full — 0.2)",
    )
    parser.add_argument("--seed", type=int, default=42, help="seed разбиения и подвыборок")


def default_sample_fracs(dataset: str) -> tuple[float, float]:
    """Доли подвыборок по умолчанию: для small — без подвыборок."""
    if dataset == "full":
        return 0.1, 0.2
    return 1.0, 1.0


def split_train_test(ratings: DataFrame, train_fraction: float = 0.8, seed: int = 42):
    """Разбиение рейтингов на train_init и test (детерминированно по seed)."""
    train, test = ratings.randomSplit([train_fraction, 1.0 - train_fraction], seed=seed)
    return train.cache(), test.cache()


def mean_rating_rmse(train: DataFrame, test: DataFrame) -> tuple[float, float]:
    """Средний рейтинг на train и RMSE константного прогноза на test."""
    mean = train.agg(F.avg("rating")).first()[0]
    rmse = test.select(F.sqrt(F.avg(F.pow(F.col("rating") - mean, 2)))).first()[0]
    return float(mean), float(rmse)


def build_item_similarity(
    train: DataFrame, sample_fraction: float = 1.0, top_k: int = 20, seed: int = 42
) -> DataFrame:
    """Топ-K соседей для каждого объекта: (src, dst, sim).

    Возвращает DataFrame с колонками ``src``, ``dst``, ``sim`` (симметрично:
    если j в соседях i, то и i в соседях j, но топ-K режется для каждого
    объекта отдельно по его собственным соседям).

    Скалярные произведения считаются self-join'ом рейтингов одного
    пользователя (r_i · r_j для всех пар фильмов, оценённых одним
    пользователем) — на порядок быстрее RDD groupByKey на плоских данных.
    """
    sample = train.select("userId", "movieId", "rating")
    if sample_fraction < 1.0:
        sample = sample.sample(withReplacement=False, fraction=sample_fraction, seed=seed)
    sample = sample.cache()

    left = sample.alias("a")
    right = sample.alias("b")
    pairs = (
        left.join(
            right,
            (F.col("a.userId") == F.col("b.userId"))
            & (F.col("a.movieId") < F.col("b.movieId")),
        )
        .select(
            F.col("a.movieId").alias("i"),
            F.col("b.movieId").alias("j"),
            (F.col("a.rating") * F.col("b.rating")).alias("prod"),
        )
    )
    dots = pairs.groupBy("i", "j").agg(F.sum("prod").alias("dot"))
    norms = sample.groupBy("movieId").agg(
        F.sqrt(F.sum(F.col("rating") ** 2)).alias("norm")
    )
    sim = (
        dots.join(
            norms.withColumnRenamed("movieId", "i").withColumnRenamed("norm", "norm_i"), "i"
        )
        .join(
            norms.withColumnRenamed("movieId", "j").withColumnRenamed("norm", "norm_j"), "j"
        )
        .withColumn("sim", F.col("dot") / (F.col("norm_i") * F.col("norm_j")))
        .select("i", "j", "sim")
    )
    both = sim.select(
        F.col("i").alias("src"), F.col("j").alias("dst"), F.col("sim")
    ).unionByName(sim.select(F.col("j").alias("src"), F.col("i").alias("dst"), F.col("sim")))
    window = Window.partitionBy("src").orderBy(F.desc("sim"))
    top = (
        both.withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") <= top_k)
        .drop("rn")
        .cache()
    )
    sample.unpersist()
    return top


def _user_means(train: DataFrame) -> DataFrame:
    """Средние рейтинги пользователей по train_init: колонки ``u``, ``user_mean``."""
    return train.groupBy(F.col("userId").alias("u")).agg(F.avg("rating").alias("user_mean"))


def predict_and_rmse(
    train: DataFrame,
    test: DataFrame,
    similarity: DataFrame,
    test_sample_fraction: float = 1.0,
    seed: int = 42,
) -> dict:
    """Прогноз item-based CF на test и RMSE (плюс доля fallback-прогнозов)."""
    if test_sample_fraction < 1.0:
        test = test.sample(withReplacement=False, fraction=test_sample_fraction, seed=seed)
    test = test.cache()
    total = test.count()
    user_means = _user_means(train).cache()
    global_mean = float(train.agg(F.avg("rating")).first()[0])

    # (u, i) test × соседи i, которых пользователь оценивал в train
    candidates = (
        test.select(
            F.col("userId").alias("u"),
            F.col("movieId").alias("item"),
            F.col("rating").alias("actual"),
        )
        .join(
            similarity.withColumnRenamed("src", "item").withColumnRenamed("dst", "neighbor"),
            "item",
        )
        .join(
            train.select(
                F.col("userId").alias("u"),
                F.col("movieId").alias("neighbor"),
                F.col("rating").alias("neighbor_rating"),
            ),
            ["u", "neighbor"],
        )
    )
    scores = candidates.groupBy("u", "item", "actual").agg(
        F.sum(F.col("sim") * F.col("neighbor_rating")).alias("num"),
        F.sum(F.abs(F.col("sim"))).alias("den"),
    )
    predictions = (
        test.select(
            F.col("userId").alias("u"),
            F.col("movieId").alias("item"),
            F.col("rating").alias("actual"),
        )
        .join(
            scores.select(
                "u",
                "item",
                F.when(F.col("den") > 0, F.col("num") / F.col("den")).alias("cf_pred"),
            ),
            ["u", "item"],
            "left",
        )
        .join(user_means, "u", "left")
        .withColumn(
            "prediction",
            F.coalesce(F.col("cf_pred"), F.col("user_mean"), F.lit(global_mean)),
        )
        .cache()
    )
    with_neighbors = predictions.filter(F.col("cf_pred").isNotNull()).count()
    rmse = float(
        predictions.select(F.sqrt(F.avg(F.pow(F.col("actual") - F.col("prediction"), 2)))).first()[0]
    )
    result = {
        "test_rows": total,
        "with_neighbors": with_neighbors,
        "fallback": total - with_neighbors,
        "rmse": rmse,
        "global_mean": global_mean,
    }
    test.unpersist()
    user_means.unpersist()
    predictions.unpersist()
    return result


def cf_top_n_for_user(
    user_ratings: dict,
    similarity: DataFrame,
    rated_ids,
    n: int = 10,
) -> list[tuple[int, float]]:
    """Топ-n рекомендаций item-based CF для пользователя.

    user_ratings — {movieId: rating} из train_init; rated_ids — все уже
    оценённые пользователем фильмы (исключаются из рекомендаций). Считается
    на драйвере по уже отфильтрованным соседям (вызывать для нескольких
    пользователей, а не для всех).
    """
    items = list(user_ratings)
    if not items:
        return []
    excluded = list(set(int(m) for m in rated_ids))
    rows = (
        similarity.filter(F.col("src").isin(items) & ~F.col("dst").isin(excluded))
        .select("src", "dst", "sim")
        .collect()
    )
    num: dict[int, float] = {}
    den: dict[int, float] = {}
    for row in rows:
        src, dst, sim = int(row["src"]), int(row["dst"]), float(row["sim"])
        rating = float(user_ratings[src])
        num[dst] = num.get(dst, 0.0) + sim * rating
        den[dst] = den.get(dst, 0.0) + abs(sim)
    scores = [(dst, num[dst] / den[dst]) for dst in num if den[dst] > 0]
    scores.sort(key=lambda pair: (-pair[1], pair[0]))
    return scores[:n]

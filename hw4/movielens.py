"""HW4. Общие утилиты: загрузка MovieLens, вариант по фамилии, жанры, отчёт."""

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод, JAVA_HOME, PYTHONPATH

from hw4 import config  # noqa: E402

RATINGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType()),
        StructField("movieId", IntegerType()),
        StructField("rating", DoubleType()),
        StructField("timestamp", LongType()),
    ]
)

MOVIES_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType()),
        StructField("title", StringType()),
        StructField("genres", StringType()),
    ]
)

# Веса для вычисления варианта по фамилии (docs/BigData_HW4.md)
_ALPHABET = "абвгдеёжзийклмнопрстуфхцчшщъыьэюя"
_WEIGHTS = [
    1, 42, 21, 21, 34, 6, 44, 26, 18, 44, 38, 26, 14, 43, 4, 49, 45,
    7, 42, 29, 4, 9, 36, 34, 31, 29, 5, 30, 4, 19, 28, 25, 33,
]
_LETTER_WEIGHT = dict(zip(_ALPHABET, _WEIGHTS))


def variant_for(surname: str) -> int:
    """Вариант по фамилии ровно по коду из задания (1..40)."""
    total = 0
    for letter in surname.strip().lower():
        if letter not in _LETTER_WEIGHT:
            raise ValueError(f"буква {letter!r} не входит в русский алфавит задания")
        total += _LETTER_WEIGHT[letter]
    return total % 40 + 1


def task_variants(surname: str) -> tuple[int, int]:
    """(вариант задания 1 — 1..3, вариант задания 2 — 1..2)."""
    variant = variant_for(surname)
    return variant % 3 + 1, variant % 2 + 1


def task1_genres(surname: str) -> list[str]:
    """Жанры варианта задания 1."""
    task1_variant, _ = task_variants(surname)
    return config.TASK1_GENRES[task1_variant]


def dataset_path(dataset: str) -> Path:
    return config.DATASET_DIRS[dataset]


def load_ratings(spark: SparkSession, dataset: str) -> DataFrame:
    """Рейтинги: userId, movieId, rating, timestamp."""
    path = dataset_path(dataset) / "ratings.csv"
    if not path.exists():
        raise FileNotFoundError(
            f"Нет файла {path}. Для полного набора запустите: python hw4/setup_data.py"
        )
    return spark.read.option("header", True).schema(RATINGS_SCHEMA).csv(str(path))


def load_movies(spark: SparkSession, dataset: str) -> DataFrame:
    """Фильмы: movieId, title, genres ('A|B|C')."""
    path = dataset_path(dataset) / "movies.csv"
    if not path.exists():
        raise FileNotFoundError(f"Нет файла {path}")
    return spark.read.option("header", True).schema(MOVIES_SCHEMA).csv(str(path))


def movie_genres(movies: DataFrame) -> DataFrame:
    """(movieId, title, genre) — по жанру на строку, без пустых жанров."""
    no_genre = "(no genres listed)"
    return (
        movies.filter(F.col("genres").isNotNull() & (F.col("genres") != no_genre))
        .withColumn("genre", F.explode(F.split(F.col("genres"), r"\|")))
        .filter(F.length(F.trim(F.col("genre"))) > 0)
        .select("movieId", "title", "genre")
    )


class Report:
    """Дублирует строки вывода в текстовый отчёт."""

    def __init__(self, path: Path):
        self.path = path
        self.lines: list[str] = []

    def emit(self, text: str = "") -> None:
        print(text)
        self.lines.append(text)

    def save(self, silent: bool = False) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")
        if not silent:
            print(f"\nОтчёт сохранён: {self.path}")


def add_common_args(parser) -> None:
    """Флаги --dataset и --surname, общие для всех задач HW4."""
    parser.add_argument(
        "--dataset",
        choices=("small", "full", "both"),
        default="both",
        help="набор данных: small (ml-latest-small), full (ml-latest) или оба",
    )
    parser.add_argument(
        "--surname",
        default=config.DEFAULT_SURNAME,
        help="фамилия для определения варианта по коду из задания "
        f"(по умолчанию {config.DEFAULT_SURNAME})",
    )


def selected_datasets(dataset: str) -> list[str]:
    return ["small", "full"] if dataset == "both" else [dataset]


def report_path(task: str, dataset_arg: str) -> Path:
    """Имя отчёта: для обоих наборов — taskN_report.txt, иначе с суффиксом."""
    suffix = "" if dataset_arg == "both" else f"_{dataset_arg}"
    return config.REPORTS_DIR / f"{task}_report{suffix}.txt"

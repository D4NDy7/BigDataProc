"""HW4. Общие настройки: каталоги данных, варианты, жанры, параметры ALS."""

import os
from pathlib import Path

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
REPORTS_DIR = HW4_DIR / "reports"

# Небольшой набор лежит в репозитории как в hw1 (movieLens small), полный
# скачивается hw4/setup_data.py.
DATASET_DIRS = {
    "small": RAW_DIR / "ml-latest-small",
    "full": RAW_DIR / "ml-latest",
}

ML_LATEST_URL = "https://files.grouplens.org/datasets/movielens/ml-latest.zip"
ML_LATEST_ZIP = RAW_DIR / "ml-latest.zip"

# Вариант из задания считается по фамилии (docs/BigData_HW4.md). Если фамилию
# не передать, применяется значение по умолчанию — из этого проекта.
DEFAULT_SURNAME = os.environ.get("HW4_SURNAME", "Недорезов")

# Жанры по вариантам задания 1
TASK1_GENRES = {
    1: ["Animation", "Romance", "Documentary"],
    2: ["Drama", "Comedy", "Musical"],
    3: ["Thriller", "Sci-Fi", "Adventure"],
}

# Доля обучающего подмножества в задании 2
TRAIN_FRACTION = 0.8
RANDOM_SEED = 42

# Настройки ALS из задания 3
ALS_RANKS = [5, 10, 15]
ALS_REG_PARAMS = [0.001, 0.01, 0.1, 1, 10]
ALS_FOLDS = 4

# Сколько строк выводить в отчётах
TOP_N = 10

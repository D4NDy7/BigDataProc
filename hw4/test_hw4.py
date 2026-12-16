"""Тесты HW4: определение варианта по фамилии и жанры варианта.

Запуск из корня проекта:

    .venv/Scripts/python.exe -m unittest hw4.test_hw4 -v
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402,F401  — UTF-8 вывод

from hw4 import config, movielens  # noqa: E402


class VariantTest(unittest.TestCase):
    def test_ivanov_from_assignment(self):
        # контрольный пример из метода: «Иванов» → вариант 21
        self.assertEqual(movielens.variant_for("Иванов"), 21)
        self.assertEqual(movielens.task_variants("Иванов"), (1, 2))

    def test_default_surname(self):
        # «Недорезов» → вариант 35: жанры 3 (Thriller, Sci-Fi, Adventure), CF 2 (item-based)
        self.assertEqual(movielens.variant_for("Недорезов"), 35)
        self.assertEqual(movielens.task_variants("Недорезов"), (3, 2))
        self.assertEqual(movielens.task1_genres("Недорезов"), ["Thriller", "Sci-Fi", "Adventure"])

    def test_yo_letter(self):
        # «Недорёзов» с «ё» → вариант 33: жанры варианта 1, CF остаётся 2
        self.assertEqual(movielens.variant_for("Недорёзов"), 33)
        self.assertEqual(movielens.task_variants("Недорёзов"), (1, 2))
        self.assertEqual(movielens.task1_genres("Недорёзов"), ["Animation", "Romance", "Documentary"])

    def test_case_insensitive(self):
        self.assertEqual(movielens.variant_for("недорезов"), movielens.variant_for("НЕДОРЕЗОВ"))

    def test_unknown_letter(self):
        with self.assertRaises(ValueError):
            movielens.variant_for("Smith")

    def test_all_genres_variants(self):
        self.assertEqual(config.TASK1_GENRES[1], ["Animation", "Romance", "Documentary"])
        self.assertEqual(config.TASK1_GENRES[2], ["Drama", "Comedy", "Musical"])
        self.assertEqual(config.TASK1_GENRES[3], ["Thriller", "Sci-Fi", "Adventure"])


if __name__ == "__main__":
    unittest.main()

"""Тесты HW3: правило собственных имён и скользящие окна.

Запуск из корня проекта:

    .venv/Scripts/python.exe -m unittest hw3.test_hw3 -v
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import common  # noqa: E402,F401  — UTF-8 вывод, чтобы тесты читались в консоли

from hw3 import events  # noqa: E402
from hw3.stopwords import STOPWORDS  # noqa: E402
from hw3.windows import SlidingWindowCounter  # noqa: E402


class ExtractProperNounsTest(unittest.TestCase):
    def test_uppercase_mid_sentence_is_kept(self):
        # окончания срезаны: «Москву» → «Москв», «Ивану» → «Иван»
        nouns = events.extract_proper_nouns("Мы поехали в Москву к Ивану Петрову.")
        self.assertEqual(nouns, ["Москв", "Иван", "Петров"])

    def test_first_word_of_sentence_is_skipped(self):
        nouns = events.extract_proper_nouns("Москва — столица России.")
        self.assertNotIn("Москва", nouns)
        self.assertNotIn("Москв", nouns)
        self.assertEqual(nouns, ["Росс"])

    def test_first_word_kept_with_flag(self):
        nouns = events.extract_proper_nouns(
            "Москва — столица России.", skip_first_in_sentence=False
        )
        self.assertEqual(nouns, ["Москв", "Росс"])

    def test_stopwords_are_filtered(self):
        nouns = events.extract_proper_nouns("Смотрите: Это было в Казани.", STOPWORDS)
        self.assertNotIn("Это", nouns)
        self.assertEqual(nouns, ["Казан"])

    def test_lowercase_words_are_ignored(self):
        self.assertEqual(events.extract_proper_nouns("просто текст без имён"), [])

    def test_non_russian_is_ignored(self):
        self.assertEqual(events.extract_proper_nouns("Google and Apple"), [])

    def test_hyphenated_words(self):
        nouns = events.extract_proper_nouns("Поезд Санкт-Петербург — Москва отправлен.")
        self.assertIn("Санкт-Петербург", nouns)

    def test_empty_text(self):
        self.assertEqual(events.extract_proper_nouns(""), [])
        self.assertEqual(events.extract_proper_nouns(None), [])


class NormalizeWordTest(unittest.TestCase):
    def test_trailing_vowels_and_j(self):
        self.assertEqual(events.normalize_word("Москве", "trailing"), "Москв")
        self.assertEqual(events.normalize_word("Андрей", "trailing"), "Андр")
        self.assertEqual(events.normalize_word("Илья", "trailing"), "Иль")

    def test_word_of_vowels_only_is_kept(self):
        self.assertEqual(events.normalize_word("Я", "trailing"), "Я")

    def test_all_vowels_mode(self):
        self.assertEqual(events.normalize_word("Москве", "all"), "Мскв")

    def test_none_mode(self):
        self.assertEqual(events.normalize_word("Москве", "none"), "Москве")

    def test_unknown_mode_raises(self):
        with self.assertRaises(ValueError):
            events.normalize_word("Москве", "broken")


class EventJsonTest(unittest.TestCase):
    def test_roundtrip(self):
        event = {
            "channel_id": 1,
            "username": "durov",
            "full_name": "Павел Дуров",
            "user_id": 42,
            "ts": events.now_ms(),
            "text": "Привет, Москва!",
        }
        parsed = events.from_json(events.to_json(event))
        self.assertEqual(parsed["username"], "durov")
        self.assertEqual(parsed["text"], "Привет, Москва!")

    def test_broken_json(self):
        self.assertIsNone(events.from_json(b"{not json"))
        self.assertIsNone(events.from_json(None))
        self.assertIsNone(events.from_json(b"[1, 2]"))

    def test_display_user(self):
        self.assertEqual(events.display_user({"username": "durov"}), "@durov")
        self.assertEqual(events.display_user({"username": "@durov"}), "@durov")
        self.assertEqual(events.display_user({"full_name": "Павел Дуров"}), "Павел Дуров")
        self.assertEqual(events.display_user({"user_id": 7}), "id7")


class SlidingWindowCounterTest(unittest.TestCase):
    def setUp(self):
        # окно 60 с, шаг 30 с — как в задании 1
        self.counter = SlidingWindowCounter(60, 30)

    def test_window_is_two_bins(self):
        self.assertEqual(self.counter.bins_in_window, 2)

    def test_sums_last_bins(self):
        base = 1_800_000_000  # кратно 30
        self.counter.add([("@a", base // 30, 5), ("@b", base // 30, 1)])
        self.counter.add([("@a", base // 30 + 1, 3)])
        snapshot = dict(self.counter.snapshot(now=base + 45))
        self.assertEqual(snapshot["@a"], 8)
        self.assertEqual(snapshot["@b"], 1)

    def test_old_bin_leaves_window(self):
        base = 1_800_000_000
        self.counter.add([("@a", base // 30, 10)])
        self.counter.add([("@a", base // 30 + 1, 2)])
        self.counter.add([("@a", base // 30 + 2, 1)])
        # в окне только две последние корзины: 2 + 1
        self.assertEqual(dict(self.counter.snapshot())["@a"], 3)

    def test_sorted_descending(self):
        base = 1_800_000_000
        self.counter.add([("@a", base // 30, 1), ("@b", base // 30, 7), ("@c", base // 30, 4)])
        self.assertEqual([key for key, _ in self.counter.snapshot()], ["@b", "@c", "@a"])

    def test_prune_drops_old_bins(self):
        base = 1_800_000_000
        self.counter.add([("@a", base // 30, 1)])
        self.counter.add([("@a", base // 30 + 5, 1)])
        self.counter.prune()
        self.assertEqual(list(self.counter.bins), [base // 30 + 5])

    def test_none_bin_is_ignored(self):
        self.counter.add([("@a", None, 3)])
        self.assertEqual(self.counter.bins, {})

    def test_invalid_windows(self):
        with self.assertRaises(ValueError):
            SlidingWindowCounter(0, 30)
        with self.assertRaises(ValueError):
            SlidingWindowCounter(45, 30)


if __name__ == "__main__":
    unittest.main()

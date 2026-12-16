"""HW3. Скользящие окна по корзинам фиксированной длины.

DStreams умеют ``reduceByKeyAndWindow(f, 60, 30)`` «из коробки», в Structured
Streaming скользящего окна с шагом меньше длины нет. Поэтому события
раскладываются по корзинам длиной ``slide`` секунд, а окно длиной ``length``
считается суммой корзин, попавших в интервал ``(t - length, t]``.

При ``slide=30`` окно 60 с — это две последние корзины, окно 600 с — двадцать.
Результат совпадает с тем, что выдал бы DStream, но пересчёт идёт не по всем
событиям, а по заранее просуммированным корзинам.
"""

from datetime import datetime, timezone


class SlidingWindowCounter:
    """Счётчики по ключам в скользящем окне (аналог reduceByKeyAndWindow).

    :param length_seconds: длина окна
    :param slide_seconds: шаг окна (он же длина корзины)
    """

    def __init__(self, length_seconds: int, slide_seconds: int):
        if length_seconds <= 0 or slide_seconds <= 0:
            raise ValueError("длина окна и шаг должны быть положительными")
        if length_seconds % slide_seconds:
            raise ValueError("длина окна должна быть кратна шагу")
        self.length = length_seconds
        self.slide = slide_seconds
        # корзина -> {ключ: количество}
        self.bins: dict[int, dict[str, int]] = {}
        self.latest_bin: int | None = None

    @property
    def bins_in_window(self) -> int:
        return self.length // self.slide

    def bin_index(self, moment) -> int:
        """Номер корзины для момента времени (datetime или epoch-секунды)."""
        if isinstance(moment, datetime):
            moment = moment.timestamp()
        return int(moment) // self.slide

    def add(self, rows) -> None:
        """Добавляет строки вида ``(ключ, номер корзины, количество)``."""
        for key, bin_index, count in rows:
            if not count or bin_index is None:
                continue
            bucket = self.bins.setdefault(int(bin_index), {})
            bucket[key] = bucket.get(key, 0) + int(count)
            if self.latest_bin is None or bin_index > self.latest_bin:
                self.latest_bin = int(bin_index)

    def snapshot_bins(self, now=None) -> list[int]:
        """Корзины окна, заканчивающегося текущим моментом."""
        if now is None:
            if self.latest_bin is None:
                return []
            current = self.latest_bin
        else:
            current = self.bin_index(now)
        return list(range(current - self.bins_in_window + 1, current + 1))

    def snapshot(self, now=None) -> list[tuple[str, int]]:
        """Суммы по ключам в текущем окне: [(ключ, количество)]."""
        totals: dict[str, int] = {}
        for bin_index in self.snapshot_bins(now):
            for key, count in self.bins.get(bin_index, {}).items():
                totals[key] = totals.get(key, 0) + count
        return sorted(totals.items(), key=lambda item: (-item[1], item[0]))

    def prune(self, now=None) -> None:
        """Удаляет корзины, которые уже не попадают в окно."""
        if self.latest_bin is None:
            return
        current = self.latest_bin if now is None else self.bin_index(now)
        oldest = current - self.bins_in_window + 1
        for bin_index in [index for index in self.bins if index < oldest]:
            del self.bins[bin_index]

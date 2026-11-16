"""HW1. Задание 1. RDD API: расстояния между заведениями общепита.

Данные: ../data/places.csv (без заголовка, 15 колонок).
Для парсинга используется модуль csv, для расстояний — формула гаверсинуса.
"""

import csv
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import DATA_DIR, get_spark  # noqa: E402

PLACES_CSV = DATA_DIR / "places.csv"
REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task1_report.txt"

# Точка отсчёта из задания (широта, долгота)
POINT_LAT, POINT_LNG = 55.751244, 37.618423

# Средний радиус Земли, м
EARTH_RADIUS_M = 6_371_008.8

# Индексы колонок в places.csv
IDX_ID = 0
IDX_NAME = 1
IDX_LNG = 12
IDX_LAT = 13


def haversine(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Расстояние по формуле гаверсинуса, метры."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = phi2 - phi1
    d_lambda = math.radians(lng2 - lng1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


def parse_line(line: str):
    """Разбирает одну строку csv и возвращает (id, name, lat, lng)."""
    row = next(csv.reader([line]))
    if len(row) < 14:
        return None
    try:
        place_id = row[IDX_ID]
        lat = float(row[IDX_LAT])
        lng = float(row[IDX_LNG])
    except (ValueError, IndexError):
        # заголовок или битая строка
        return None
    return place_id, row[IDX_NAME], lat, lng


def fmt(name: str, distance: float) -> str:
    return f"{name[:60]:<60} {distance:>12,.1f} м"


def main() -> None:
    spark = get_spark("HW1 Task1: RDD places")
    sc = spark.sparkContext
    report: list[str] = []

    def emit(text: str = "") -> None:
        """Печатает строку и дублирует её в отчёт."""
        print(text)
        report.append(text)

    try:
        places = (
            sc.textFile(str(PLACES_CSV))
            .map(parse_line)
            .filter(lambda r: r is not None)
            .cache()
        )

        total = places.count()
        emit(f"Заведений в наборе: {total}\n")

        # 1. Расстояние от заданной точки до каждого заведения
        distances = places.map(
            lambda p: (p[1], haversine(POINT_LAT, POINT_LNG, p[2], p[3]))
        )
        emit("1) Первые 10 расстояний от точки (55.751244, 37.618423):")
        for name, dist in distances.take(10):
            emit("   " + fmt(name, dist))
        emit()

        # 2. Расстояния между всеми заведениями (пары без повторов)
        pairs = places.cartesian(places).filter(lambda pair: pair[0][0] < pair[1][0])
        pair_distances = pairs.map(
            lambda pair: (
                f"{pair[0][1]} -- {pair[1][1]}",
                haversine(pair[0][2], pair[0][3], pair[1][2], pair[1][3]),
            )
        )
        emit("2) Первые 10 расстояний между парами заведений:")
        for names, dist in pair_distances.take(10):
            emit(f"   {names[:70]:<70} {dist:>12,.1f} м")
        emit(f"   Всего пар: {pair_distances.count():,}")
        emit()

        # 3. Топ-10 самых близких и самых отдалённых от заданной точки
        nearest = distances.takeOrdered(10, key=lambda x: x[1])
        farthest = distances.takeOrdered(10, key=lambda x: -x[1])

        emit("3a) Топ-10 ближайших к заданной точке:")
        for name, dist in nearest:
            emit("   " + fmt(name, dist))
        emit("\n3b) Топ-10 самых отдалённых от заданной точки:")
        for name, dist in farthest:
            emit("   " + fmt(name, dist))

        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
        REPORT_PATH.write_text("\n".join(report) + "\n", encoding="utf-8")
        print(f"\nОтчёт сохранён: {REPORT_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

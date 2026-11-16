"""Общие утилиты HW2: загрузка поездок Citi Bike, кварталы NYC и отчёты."""

import json
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from common import DATA_DIR, RAW_DIR

# Python-воркеры импортируют этот модуль при разборе UDF: добавляем каталог hw2
# в PYTHONPATH до старта SparkContext.
_HW2_DIR = Path(__file__).resolve().parent
os.environ["PYTHONPATH"] = str(_HW2_DIR) + os.pathsep + os.environ.get("PYTHONPATH", "")

TRIPS_GLOB = str(RAW_DIR / "citibike" / "*.csv")
ZONES_PATH = RAW_DIR / "zones" / "nyc_ntas.geojson"
OUTPUT_DIR = DATA_DIR / "output" / "hw2"

EARTH_RADIUS_M = 6_371_008.8

TRIP_SCHEMA = StructType(
    [
        StructField("ride_id", StringType()),
        StructField("rideable_type", StringType()),
        StructField("started_at", StringType()),
        StructField("ended_at", StringType()),
        StructField("start_station_name", StringType()),
        StructField("start_station_id", StringType()),
        StructField("end_station_name", StringType()),
        StructField("end_station_id", StringType()),
        StructField("start_lat", DoubleType()),
        StructField("start_lng", DoubleType()),
        StructField("end_lat", DoubleType()),
        StructField("end_lng", DoubleType()),
        StructField("member_casual", StringType()),
    ]
)


def load_trips(spark: SparkSession) -> DataFrame:
    """Читает все CSV с поездками и приводит время к timestamp."""
    return (
        spark.read.option("header", True).schema(TRIP_SCHEMA).csv(TRIPS_GLOB)
        .withColumn("started_at", F.col("started_at").cast("timestamp"))
        .withColumn("ended_at", F.col("ended_at").cast("timestamp"))
    )


def haversine_m(lat1, lng1, lat2, lng2):
    """Расстояние по гаверсинусу как столбец Spark, метры."""
    phi1 = F.radians(lat1)
    phi2 = F.radians(lat2)
    d_phi = phi2 - phi1
    d_lambda = F.radians(lng2 - lng1)
    a = (
        F.pow(F.sin(d_phi / 2), 2)
        + F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(d_lambda / 2), 2)
    )
    return F.lit(2 * EARTH_RADIUS_M) * F.asin(F.sqrt(a))


class Report:
    """Дублирует строки вывода в текстовый отчёт."""

    def __init__(self, path: Path):
        self.path = path
        self.lines: list[str] = []

    def emit(self, text: str = "") -> None:
        print(text)
        self.lines.append(text)

    def save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("\n".join(self.lines) + "\n", encoding="utf-8")
        print(f"\nОтчёт сохранён: {self.path}")


# --- Кварталы NYC (NTA) ----------------------------------------------------

def _ring_contains(x: float, y: float, ring: list) -> bool:
    """Точка внутри кольца (алгоритм трассировки луча)."""
    inside = False
    j = len(ring) - 1
    for i, (xi, yi) in enumerate(ring):
        xj, yj = ring[j]
        if (yi > y) != (yj > y) and x < (xj - xi) * (y - yi) / (yj - yi) + xi:
            inside = not inside
        j = i
    return inside


def _bbox(ring: list) -> tuple:
    xs = [p[0] for p in ring]
    ys = [p[1] for p in ring]
    return min(xs), min(ys), max(xs), max(ys)


def load_zones(path: Path = ZONES_PATH) -> list:
    """Возвращает [(название, [(внешнее кольцо, дырки, bbox), ...]), ...].

    Координаты в GeoJSON — [долгота, широта].
    """
    if not path.exists():
        raise FileNotFoundError(
            f"Не найден GeoJSON кварталов: {path}\n"
            "Скачайте его (см. hw2/README.md) и положите по этому пути."
        )
    data = json.loads(path.read_text(encoding="utf-8"))
    zones = []
    for feature in data["features"]:
        name = feature["properties"]["NTAName"]
        geom = feature["geometry"]
        if geom["type"] == "Polygon":
            polygons = [geom["coordinates"]]
        elif geom["type"] == "MultiPolygon":
            polygons = geom["coordinates"]
        else:
            continue
        prepared = []
        for rings in polygons:
            outer, holes = rings[0], rings[1:]
            prepared.append((outer, holes, _bbox(outer)))
        zones.append((name, prepared))
    return zones


def find_zone(zones: list, lat: float, lng: float):
    """Название квартала, содержащего точку, или None."""
    if lat is None or lng is None:
        return None
    for name, polygons in zones:
        for outer, holes, (min_x, min_y, max_x, max_y) in polygons:
            if min_x <= lng <= max_x and min_y <= lat <= max_y:
                if _ring_contains(lng, lat, outer) and not any(
                    _ring_contains(lng, lat, hole) for hole in holes
                ):
                    return name
    return None


def zone_udf(zones):
    """UDF поиска квартала. zones — список зон или Spark Broadcast с ним."""

    def lookup(lat, lng):
        data = zones.value if hasattr(zones, "value") else zones
        return find_zone(data, lat, lng)

    return F.udf(lookup, StringType())

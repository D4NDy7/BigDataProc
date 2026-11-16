"""HW2. Задача 2. DataFrame API: расстояния поездок.

Расстояние считается по гаверсинусу между координатами начальной и конечной
станций. Поездки, начавшиеся и закончившиеся на одной станции, исключаются.
Выводятся максимум, среднее, стандартное отклонение и медиана.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F

from citibike import Report, haversine_m, load_trips
from common import get_spark

REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task2_report.txt"


def main() -> None:
    spark = get_spark("HW2 Task2: trip distances")
    report = Report(REPORT_PATH)
    try:
        trips = load_trips(spark).cache()
        total = trips.count()

        same_station = trips.where(
            F.col("start_station_id") == F.col("end_station_id")
        ).count()
        missing = trips.where(
            F.col("start_station_id").isNull()
            | F.col("end_station_id").isNull()
            | F.col("start_lat").isNull()
            | F.col("start_lng").isNull()
            | F.col("end_lat").isNull()
            | F.col("end_lng").isNull()
        ).count()

        valid = (
            trips.where(
                F.col("start_station_id").isNotNull()
                & F.col("end_station_id").isNotNull()
                & (F.col("start_station_id") != F.col("end_station_id"))
                & F.col("start_lat").isNotNull()
                & F.col("start_lng").isNotNull()
                & F.col("end_lat").isNotNull()
                & F.col("end_lng").isNotNull()
            )
            .withColumn(
                "distance_m",
                haversine_m(
                    F.col("start_lat"),
                    F.col("start_lng"),
                    F.col("end_lat"),
                    F.col("end_lng"),
                ),
            )
        )

        stats = valid.agg(
            F.count("*").alias("trips"),
            F.max("distance_m").alias("max"),
            F.avg("distance_m").alias("mean"),
            F.stddev("distance_m").alias("std"),
            F.expr("percentile(distance_m, 0.5)").alias("median"),
        ).first()

        report.emit(f"Поездок всего: {total:,}")
        report.emit(f"Исключено (начало и конец на одной станции): {same_station:,}")
        report.emit(f"Исключено (нет станции или координат): {missing:,}")
        report.emit(f"Учтено поездок: {stats['trips']:,}\n")
        report.emit("Расстояние между начальной и конечной станциями:")
        report.emit(f"   Максимум:               {stats['max']:>15,.1f} м")
        report.emit(f"   Среднее:                {stats['mean']:>15,.1f} м")
        report.emit(f"   Стандартное отклонение: {stats['std']:>15,.1f} м")
        report.emit(f"   Медиана:                {stats['median']:>15,.1f} м")
        report.emit()
        report.emit(f"В километрах: max {stats['max'] / 1000:.2f} км, "
                    f"mean {stats['mean'] / 1000:.2f} км, "
                    f"std {stats['std'] / 1000:.2f} км, "
                    f"median {stats['median'] / 1000:.2f} км")
    finally:
        spark.stop()
        report.save()


if __name__ == "__main__":
    main()

"""HW2. Задача 1. DataFrame API: станции, кварталы и картограмма.

Для каждой станции считаются начала и завершения поездок, затем станции
сопоставляются с кварталами NYC (NTA) и суммы агрегируются по кварталам.
Результат — таблица по кварталам (CSV) и интерактивная картограмма (HTML).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import folium
from pyspark.sql import functions as F

from citibike import OUTPUT_DIR, ZONES_PATH, Report, load_trips, load_zones, zone_udf
from common import get_spark

REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task1_report.txt"


def build_choropleth(zone_pd) -> Path:
    """Две картограммы (начала и завершения) на одной карте."""
    m = folium.Map(
        location=[40.7128, -74.0060],
        zoom_start=10,
        tiles="cartodbpositron",
        control_scale=True,
    )
    layers = [
        ("starts", "Начала поездок", "YlOrRd", True),
        ("ends", "Завершения поездок", "YlGnBu", False),
    ]
    for column, label, palette, show in layers:
        choro = folium.Choropleth(
            geo_data=str(ZONES_PATH),
            name=label,
            data=zone_pd,
            columns=["zone", column],
            key_on="feature.properties.NTAName",
            fill_color=palette,
            fill_opacity=0.7,
            line_opacity=0.25,
            legend_name=label,
            nan_fill_color="white",
            nan_fill_opacity=0.05,
            show=show,
        )
        choro.add_to(m)
        choro.geojson.add_child(
            folium.features.GeoJsonTooltip(
                fields=["NTAName"], aliases=["Квартал:"], sticky=False
            )
        )
    folium.LayerControl(collapsed=False).add_to(m)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / "task1_choropleth.html"
    m.save(str(path))
    return path


def main() -> None:
    spark = get_spark("HW2 Task1: stations and zones")
    report = Report(REPORT_PATH)
    try:
        trips = load_trips(spark).cache()
        total = trips.count()
        report.emit(f"Поездок: {total:,}\n")

        starts = (
            trips.select(
                F.col("start_station_id").alias("station_id"),
                F.col("start_station_name").alias("station_name"),
                F.col("start_lat").alias("lat"),
                F.col("start_lng").alias("lng"),
            )
            .where(F.col("station_id").isNotNull())
            .withColumn("starts", F.lit(1))
            .withColumn("ends", F.lit(0))
        )
        ends = (
            trips.select(
                F.col("end_station_id").alias("station_id"),
                F.col("end_station_name").alias("station_name"),
                F.col("end_lat").alias("lat"),
                F.col("end_lng").alias("lng"),
            )
            .where(F.col("station_id").isNotNull())
            .withColumn("starts", F.lit(0))
            .withColumn("ends", F.lit(1))
        )

        stations = (
            starts.unionByName(ends)
            .groupBy("station_id")
            .agg(
                F.first("station_name", ignorenulls=True).alias("station_name"),
                F.first("lat", ignorenulls=True).alias("lat"),
                F.first("lng", ignorenulls=True).alias("lng"),
                F.sum("starts").alias("starts"),
                F.sum("ends").alias("ends"),
            )
            .withColumn("total", F.col("starts") + F.col("ends"))
            .cache()
        )
        n_stations = stations.count()
        report.emit(f"Станций: {n_stations:,}\n")

        report.emit("Топ-10 станций по общему числу поездок (начала / завершения):")
        for row in stations.orderBy(F.desc("total")).limit(10).collect():
            name = (row.station_name or "")[:45]
            report.emit(
                f"   {row.station_id:>10}  {name:<45} "
                f"{row.starts:>9,} / {row.ends:>9,}"
            )
        report.emit()

        zones_bc = spark.sparkContext.broadcast(load_zones())
        stations_zone = stations.withColumn("zone", zone_udf(zones_bc)("lat", "lng")).cache()
        matched = stations_zone.where(F.col("zone").isNotNull()).count()
        report.emit(
            f"Сопоставлено с кварталами: {matched:,} станций; "
            f"вне кварталов (в т.ч. Jersey City): {n_stations - matched:,}\n"
        )

        zone_sums = (
            stations_zone.where(F.col("zone").isNotNull())
            .groupBy("zone")
            .agg(F.sum("starts").alias("starts"), F.sum("ends").alias("ends"))
            .withColumn("total", F.col("starts") + F.col("ends"))
            .orderBy(F.desc("total"))
        )
        zone_rows = zone_sums.collect()
        report.emit("Суммы по кварталам, топ-20 (начала / завершения / всего):")
        for row in zone_rows[:20]:
            report.emit(
                f"   {row.zone:<42} {row.starts:>10,} / {row.ends:>10,} / {row.total:>10,}"
            )
        report.emit(f"\nВсего кварталов с поездками: {len(zone_rows):,}")

        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        zone_pd = zone_sums.toPandas()
        csv_path = OUTPUT_DIR / "task1_zone_sums.csv"
        zone_pd.to_csv(csv_path, index=False, encoding="utf-8-sig")
        report.emit(f"Полная таблица по кварталам: {csv_path}")

        map_path = build_choropleth(zone_pd)
        report.emit(f"Картограмма: {map_path}")
    finally:
        spark.stop()
        report.save()


if __name__ == "__main__":
    main()

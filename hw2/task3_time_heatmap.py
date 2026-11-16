"""HW2. Задача 3. DataFrame API: средняя загрузка станций по времени.

Считаются средние за день количества начал и завершений поездок на станцию:
  * за день целиком;
  * по периодам суток (ночь/утро/день/вечер);
  * отдельно для среды и воскресенья по тем же периодам.
Для среды и воскресенья строится тепловая карта по времени (HeatMapWithTime).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import folium
import pandas as pd
from folium.plugins import HeatMapWithTime
from pyspark.sql import functions as F

from citibike import OUTPUT_DIR, Report, load_trips
from common import get_spark

REPORT_PATH = Path(__file__).resolve().parent / "reports" / "task3_report.txt"

PERIODS = [
    ("night", "Ночь (00:00–05:59)"),
    ("morning", "Утро (06:00–11:59)"),
    ("day", "День (12:00–17:59)"),
    ("evening", "Вечер (18:00–23:59)"),
]
PERIOD_LABELS = dict(PERIODS)

# Границы NYC для отсечения станций с битыми координатами на картах
LAT_MIN, LAT_MAX = 40.40, 40.95
LNG_MIN, LNG_MAX = -74.30, -73.60


def save_heatmap(frames: list, labels: list, path: Path) -> Path:
    m = folium.Map(
        location=[40.72, -73.98],
        zoom_start=11,
        tiles="cartodbpositron",
        control_scale=True,
    )
    HeatMapWithTime(
        frames,
        index=labels,
        radius=14,
        blur=10,
        min_opacity=0.25,
        max_opacity=0.85,
        use_local_extrema=False,
        auto_play=False,
        display_index=True,
    ).add_to(m)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    m.save(str(path))
    return path


def build_frames(period_pd: pd.DataFrame, kind: str) -> tuple:
    frames, labels = [], []
    for day_type in ("Среда", "Воскресенье"):
        for key, label in PERIODS:
            sub = period_pd[
                (period_pd["kind"] == kind)
                & (period_pd["day_type"] == day_type)
                & (period_pd["period"] == key)
            ].dropna(subset=["lat", "lng"])
            sub = sub[
                sub["lat"].between(LAT_MIN, LAT_MAX)
                & sub["lng"].between(LNG_MIN, LNG_MAX)
            ]
            frames.append(
                [[float(r.lat), float(r.lng), float(r.avg)] for r in sub.itertuples()]
            )
            labels.append(f"{day_type}: {label}")
    return frames, labels


def main() -> None:
    spark = get_spark("HW2 Task3: time heatmap")
    report = Report(REPORT_PATH)
    try:
        trips = load_trips(spark).cache()
        total_trips = trips.count()

        # Календарный период данных — по датам начала поездок (месяц, а не 31 день
        # из-за поездок, завершившихся уже 1-го числа следующего месяца).
        bounds = trips.agg(
            F.min(F.to_date("started_at")).alias("first_day"),
            F.max(F.to_date("started_at")).alias("last_day"),
        ).first()
        first_day, last_day = bounds["first_day"], bounds["last_day"]
        n_days = (last_day - first_day).days + 1

        starts = (
            trips.select(
                F.col("start_station_id").alias("station_id"),
                F.col("start_station_name").alias("station_name"),
                F.col("start_lat").alias("lat"),
                F.col("start_lng").alias("lng"),
                F.col("started_at").alias("ts"),
                F.lit("start").alias("kind"),
            )
            .where(F.col("station_id").isNotNull() & F.col("ts").isNotNull())
        )
        ends = (
            trips.select(
                F.col("end_station_id").alias("station_id"),
                F.col("end_station_name").alias("station_name"),
                F.col("end_lat").alias("lat"),
                F.col("end_lng").alias("lng"),
                F.col("ended_at").alias("ts"),
                F.lit("end").alias("kind"),
            )
            .where(F.col("station_id").isNotNull() & F.col("ts").isNotNull())
        )

        events = (
            starts.unionByName(ends)
            .withColumn("date", F.to_date("ts"))
            .withColumn("dow", F.dayofweek("ts"))  # 1 — воскресенье, 4 — среда
            .withColumn("hour", F.hour("ts"))
            .withColumn(
                "period",
                F.when(F.col("hour") < 6, "night")
                .when(F.col("hour") < 12, "morning")
                .when(F.col("hour") < 18, "day")
                .otherwise("evening"),
            )
            .where(F.col("date").between(first_day, last_day))
            .cache()
        )
        total_events = events.count()

        n_wed = events.where(F.col("dow") == 4).select("date").distinct().count()
        n_sun = events.where(F.col("dow") == 1).select("date").distinct().count()

        report.emit(f"Поездок: {total_trips:,}; событий начало/конец: {total_events:,}")
        report.emit(
            f"Период: {first_day}..{last_day} ({n_days} дней); "
            f"сред: {n_wed}; воскресений: {n_sun}\n"
        )

        period_counts = {
            row["period"]: row["count"]
            for row in events.groupBy("period").count().collect()
        }
        report.emit("Распределение событий по периодам суток:")
        for key, label in PERIODS:
            cnt = period_counts.get(key, 0)
            report.emit(f"   {label:<24} {cnt:>10,}  ({cnt / total_events:.1%})")
        report.emit()

        station_dim = events.groupBy("station_id").agg(
            F.first("station_name", ignorenulls=True).alias("station_name"),
            F.first("lat", ignorenulls=True).alias("lat"),
            F.first("lng", ignorenulls=True).alias("lng"),
        )

        daily = (
            events.groupBy("station_id", "kind")
            .count()
            .withColumn("avg_per_day", F.col("count") / F.lit(n_days))
            .join(station_dim, "station_id")
        )
        daily_pd = daily.toPandas()
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        daily_csv = OUTPUT_DIR / "task3_station_daily_avgs.csv"
        daily_pd.to_csv(daily_csv, index=False, encoding="utf-8-sig")
        report.emit(f"Средние по станциям за день: {daily_csv}\n")

        report.emit("Топ-10 станций по среднему числу поездок в день:")
        for kind, title in (("start", "начал"), ("end", "завершений")):
            report.emit(f"   {title.capitalize()}:")
            top = (
                daily_pd[daily_pd["kind"] == kind]
                .sort_values("avg_per_day", ascending=False)
                .head(10)
            )
            for r in top.itertuples():
                report.emit(
                    f"      {r.station_id:>10}  {(r.station_name or '')[:42]:<42} "
                    f"{r.avg_per_day:>8.2f}"
                )
        report.emit()

        wed_avg = (
            events.where(F.col("dow") == 4)
            .groupBy("station_id", "kind", "period")
            .count()
            .withColumn("avg", F.col("count") / F.lit(n_wed))
            .join(station_dim, "station_id")
        )
        sun_avg = (
            events.where(F.col("dow") == 1)
            .groupBy("station_id", "kind", "period")
            .count()
            .withColumn("avg", F.col("count") / F.lit(n_sun))
            .join(station_dim, "station_id")
        )
        wed_pd, sun_pd = wed_avg.toPandas(), sun_avg.toPandas()
        wed_pd["day_type"], sun_pd["day_type"] = "Среда", "Воскресенье"
        period_pd = pd.concat([wed_pd, sun_pd], ignore_index=True)

        period_csv = OUTPUT_DIR / "task3_wed_sun_period_avgs.csv"
        period_pd.to_csv(period_csv, index=False, encoding="utf-8-sig")
        report.emit(f"Средние по среде/воскресенью и периодам: {period_csv}\n")

        report.emit("Сумма средних по станциям за день (среда / воскресенье):")
        for day_type in ("Среда", "Воскресенье"):
            for key, label in PERIODS:
                sub = period_pd[
                    (period_pd["day_type"] == day_type)
                    & (period_pd["period"] == key)
                ]
                s = sub[sub["kind"] == "start"]["avg"].sum()
                e = sub[sub["kind"] == "end"]["avg"].sum()
                report.emit(
                    f"   {day_type:<13} {label:<24} начала {s:>9,.1f} / "
                    f"завершения {e:>9,.1f}"
                )
        report.emit()

        for kind, label in (("start", "начал"), ("end", "завершений")):
            frames, labels = build_frames(period_pd, kind)
            path = OUTPUT_DIR / f"task3_heatmap_{'starts' if kind == 'start' else 'ends'}.html"
            save_heatmap(frames, labels, path)
            report.emit(f"Тепловая карта по времени ({label}): {path}")
    finally:
        spark.stop()
        report.save()


if __name__ == "__main__":
    main()

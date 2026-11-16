# HW2. Spark DataFrame API — реализация

Задание: [../docs/BigData_HW2.md](../docs/BigData_HW2.md). Используется DataFrame API.

## Файлы

| Файл | Назначение |
|---|---|
| [citibike.py](citibike.py) | загрузка поездок, гаверсинус, кварталы NTA, отчёты |
| [task1_zones.py](task1_zones.py) | станции и кварталы, картограмма Choropleth |
| [task2_distance.py](task2_distance.py) | расстояния поездок: max / mean / std / median |
| [task3_time_heatmap.py](task3_time_heatmap.py) | средние по станциям, HeatMapWithTime |
| [reports/](reports/) | отчёты `taskN_report.txt`, создаются скриптами |

Общие файлы (окружение, зависимости, запуск) — в корне проекта,
см. [../README.md](../README.md).

## Данные

- `../data/raw/citibike/*.csv` — поездки за апрель 2026 (NYC + Jersey City);
- `../data/raw/zones/nyc_ntas.geojson` — границы кварталов NYC (NTA, 195 зон).

Официальная ссылка Socrata из задания (`data.cityofnewyork.us`) в этой сети
отдаёт 403, поэтому используется официальный ArcGIS-слой NYC DCP:

```bash
mkdir -p ../data/raw/zones
curl -sSL -o ../data/raw/zones/nyc_ntas.geojson \
  "https://a841-dotweb01.nyc.gov/arcgis/rest/services/GAZETTEER/Neighborhood_Tabulation_Areas/MapServer/0/query?where=1%3D1&outFields=*&f=geojson"
```

Крупные скачанные данные лежат в `../data/raw/` и исключены из git.

## Запуск

Из корня проекта:

```bash
./run.sh hw2/task1_zones.py
./run.sh hw2/task2_distance.py
./run.sh hw2/task3_time_heatmap.py
```

## Результаты

- отчёты: `hw2/reports/taskN_report.txt`;
- карты: `../data/output/hw2/task1_choropleth.html`,
  `task3_heatmap_starts.html`, `task3_heatmap_ends.html`;
- таблицы: `task1_zone_sums.csv`, `task3_station_daily_avgs.csv`,
  `task3_wed_sun_period_avgs.csv`.

CSV пишутся с BOM (`utf-8-sig`), чтобы корректно открываться в Excel.

## Методика

- **Кварталы.** Точка станции проверяется на попадание в полигоны NTA
  (ray casting с предварительной проверкой bbox), UDF по ~2 400 станциям;
  станции вне NYC (Jersey City) остаются без квартала.
- **Расстояния.** Гаверсинус по координатам начальной и конечной станций,
  `R = 6 371 008.8 м`; исключены поездки с совпадающими станциями и без координат.
- **Средние.** Число событий по станции делится на число календарных дней;
  для среды и воскресенья — на число соответствующих дней в данных.
  HeatMapWithTime показывает средние по станциям для 8 периодов
  (среда/воскресенье × ночь/утро/день/вечер).

# Spark HomeWorks

Домашние задания по Spark: RDD API, DataFrame API, Streaming, MLlib.

## Задания

- [HW1. Spark RDD API](docs/BigData_HW1.md)
- [HW2. Spark DataFrame API](docs/BigData_HW2.md)
- [HW3. Spark Streaming](docs/BigData_HW3.md)
- [HW4. Spark MLlib](docs/BigData_HW4.md)

## Структура

```
BigDataProc_HomeWorks/
├── common.py            # общие настройки окружения и SparkSession
├── requirements.txt     # зависимости (pyspark==3.5.7)
├── run.sh / run.bat     # запуск скриптов: ./run.sh hw1/task1_places_rdd.py
├── hw1/                 # HW1. Spark RDD API
│   ├── task1_places_rdd.py
│   ├── task2_amazon_rdd.py
│   ├── task3_movielens_rdd.py
│   └── reports/         # отчёты по заданиям (создаются скриптами)
├── hw2/                 # HW2. Spark DataFrame API
│   ├── citibike.py      # загрузка поездок, кварталы NTA
│   ├── task1_zones.py
│   ├── task2_distance.py
│   ├── task3_time_heatmap.py
│   └── reports/
├── data/
│   ├── places.csv       # небольшие данные из репозитория (в git)
│   ├── raw/             # скачанные данные: citibike/, zones/, amazon, MovieLens
│   └── output/          # результаты выполнения, карты и таблицы (в git не входят)
├── docs/                # условия заданий
├── config/              # конфиги курса
└── tools/               # портативный JDK и winutils (в git не входят)
```

## Окружение

- Python 3.10, venv в `.venv/` (в git не входит)
- портативный JDK 17 в `tools/jdk-*`
- `winutils.exe` и `hadoop.dll` для Windows в `tools/hadoop/bin`

Пересоздать окружение:

```bash
py -3.10 -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt psutil
```

## Запуск

```bash
./run.sh hw1/task1_places_rdd.py
./run.sh hw1/task3_movielens_rdd.py
./run.sh hw1/task2_amazon_rdd.py

./run.sh hw2/task1_zones.py
./run.sh hw2/task2_distance.py
./run.sh hw2/task3_time_heatmap.py
```

В cmd.exe — `run.bat hw1\task1_places_rdd.py`.

`PYTHONHASHSEED=0` выставляется в `run.sh`/`run.bat`: без него PySpark на Python 3
может падать на операциях с partitioner'ом по строковым ключам.

## Результаты

- отчёты: `hw1/reports/taskN_report.txt`, `hw2/reports/taskN_report.txt`;
- HW1, задание 2: `data/output/hw1/task2_low_rated` (JSON Lines, файлы `part-*`);
- HW2: карты `data/output/hw2/task1_choropleth.html`,
  `task3_heatmap_starts.html`, `task3_heatmap_ends.html` и CSV-таблицы.

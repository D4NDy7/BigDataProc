# Spark HomeWorks

Домашние задания по Spark: RDD API, DataFrame API, Streaming, MLlib.

## Задания

- [HW1. Spark RDD API](docs/BigData_HW1.md) — [реализация](hw1/README.md)
- [HW2. Spark DataFrame API](docs/BigData_HW2.md) — [реализация](hw2/README.md)
- [HW3. Spark Streaming](docs/BigData_HW3.md) — [реализация](hw3/README.md)
- [HW4. Spark MLlib](docs/BigData_HW4.md) — [реализация](hw4/README.md)

## Структура

```
BigDataProc_HomeWorks/
├── common.py            # общие настройки окружения и SparkSession
├── requirements.txt     # зависимости (pyspark==3.5.7, kafka-python, telethon)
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
├── hw3/                 # HW3. Spark Streaming (Telegram → Kafka → Spark)
│   ├── setup_env.py     # установка Kafka и jar-ов Kafka-коннектора
│   ├── kafka_tools.py   # локальный брокер KRaft: start/run/stop/status/consume
│   ├── config.py        # каналы, брокер, топик, окна
│   ├── events.py        # схема сообщения и правило собственных имён
│   ├── stopwords.py     # стоп-слова
│   ├── windows.py       # скользящие окна по корзинам
│   ├── streaming.py     # сессия Spark, чтение Kafka, разбор событий
│   ├── producer_telegram.py   # telethon → Kafka
│   ├── producer_synthetic.py  # генератор сообщений для отладки
│   ├── task1_user_messages.py # HW3 задание 1
│   ├── task2_proper_nouns.py  # HW3 задание 2
│   ├── task3_nouns_by_channel.py # HW3 задание 3: имена по каналам
│   ├── test_hw3.py      # юнит-тесты
│   └── reports/
├── hw4/                 # HW4. Spark MLlib (MovieLens, CF, ALS)
│   ├── config.py        # каталоги данных, вариант по фамилии, жанры, параметры ALS
│   ├── movielens.py     # загрузка рейтингов/фильмов, explode жанров, отчёт
│   ├── setup_data.py    # скачивание полного MovieLens (ml-latest)
│   ├── cf.py            # item-based CF: косинусная схожесть, прогноз, RMSE
│   ├── task1_genres.py  # HW4 задание 1: анализ жанров
│   ├── task2_cf.py      # HW4 задание 2: коллаборативная фильтрация
│   ├── task3_als.py     # HW4 задание 3: ALS, k-fold CV, сравнение с CF
│   └── reports/
├── data/
│   ├── places.csv       # небольшие данные из репозитория (в git)
│   ├── raw/             # скачанные данные: citibike/, zones/, amazon, MovieLens
│   ├── kafka/           # данные локального брокера HW3 (в git не входят)
│   └── output/          # результаты выполнения, карты и таблицы (в git не входят)
├── docs/                # условия заданий
├── config/              # конфиги курса
└── tools/               # портативный JDK, winutils, Kafka, jar-ы (в git не входят)
```

## Окружение

- Python 3.10, venv в `.venv/` (в git не входит)
- портативный JDK 17 в `tools/jdk-*`
- `winutils.exe` и `hadoop.dll` для Windows в `tools/hadoop/bin`
- для HW3: Apache Kafka 3.8.1 (KRaft) в `tools/kafka`, jar-ы Kafka-коннектора
  в `tools/spark-kafka-jars`

Пересоздать окружение:

```bash
py -3.10 -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt psutil
.venv/Scripts/python.exe hw3/setup_env.py   # Kafka, jar-ы коннектора, telethon/pyaes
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

HW3 запускается в четыре шага (подробно — в [hw3/README.md](hw3/README.md)):

```bash
.venv/Scripts/python.exe hw3/kafka_tools.py start        # брокер + топик
.venv/Scripts/python.exe hw3/producer_synthetic.py --rate 4 --duration-min 40
.venv/Scripts/python.exe hw3/task1_user_messages.py --duration-min 12
.venv/Scripts/python.exe hw3/task2_proper_nouns.py       # 30 минут накопления
.venv/Scripts/python.exe hw3/task3_nouns_by_channel.py   # имена по каналам
```

Реальный поток из Telegram: `hw3/producer_telegram.py` (нужны `api_id`/`api_hash`).

HW4 (подробно — в [hw4/README.md](hw4/README.md)):

```bash
.venv/Scripts/python.exe hw4/setup_data.py             # докачать полный MovieLens
.venv/Scripts/python.exe hw4/task1_genres.py           # оба набора: small и full
.venv/Scripts/python.exe hw4/task2_cf.py               # item-based CF
.venv/Scripts/python.exe hw4/task3_als.py              # ALS, k=4 CV, сравнение с CF
```

## Результаты

- отчёты: `hw1/reports/taskN_report.txt`, `hw2/reports/taskN_report.txt`,
  `hw3/reports/task1_report.txt`, `hw3/reports/task2_report.txt`,
  `hw3/reports/task3_report.txt`, `hw4/reports/task{1,2,3}_report.txt`;
- HW1, задание 2: `data/output/hw1/task2_low_rated` (JSON Lines, файлы `part-*`);
- HW2: карты `data/output/hw2/task1_choropleth.html`,
  `task3_heatmap_starts.html`, `task3_heatmap_ends.html` и CSV-таблицы;
- HW3: `data/output/hw3/task2_nouns/part-*.txt` — минутные срезы накопленных
  собственных имён; `data/output/hw3/task3_nouns/part-*.txt` — то же с
  разбивкой `канал, слово, количество`;
- HW4: отчёты по обоим наборам MovieLens в `hw4/reports/`.

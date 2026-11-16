# HW1. Spark RDD API — реализация

Задание: [../docs/BigData_HW1.md](../docs/BigData_HW1.md). Используется только RDD API.

## Файлы

| Файл | Назначение |
|---|---|
| [task1_places_rdd.py](task1_places_rdd.py) | расстояния между заведениями (гаверсинус, `csv`) |
| [task2_amazon_rdd.py](task2_amazon_rdd.py) | средние рейтинги товаров Amazon, топ-10 худших, сохранение результата |
| [task3_movielens_rdd.py](task3_movielens_rdd.py) | косинусное сходство рейтингов MovieLens, топ-10 похожих на фильм 589 |
| [reports/](reports/) | отчёты `taskN_report.txt`, создаются скриптами при запуске |

Общие файлы (окружение, зависимости, запуск) — в корне проекта,
см. [../README.md](../README.md).

## Данные

- `../data/places.csv` — из репозитория;
- Amazon Electronics: `../data/raw/reviews_Electronics_5.json/Electronics_5.json`
  и `../data/raw/meta_Electronics.json/meta_Electronics.json`
  (скрипт также понимает исходные `.gz`-архивы);
- MovieLens: `../data/raw/ml-latest-small/` (`movies.csv`, `ratings.csv`).

Крупные скачанные данные лежат в `../data/raw/` и исключены из git.

## Запуск

Из корня проекта:

```bash
./run.sh hw1/task1_places_rdd.py
./run.sh hw1/task3_movielens_rdd.py
./run.sh hw1/task2_amazon_rdd.py
```

В cmd.exe — `run.bat hw1\task1_places_rdd.py`.

Результат задания 2 сохраняется в `../data/output/hw1/task2_low_rated` (JSON Lines,
файлы `part-*`; при повторном запуске каталог перезаписывается). Каждый скрипт
дополнительно пишет отчёт в `reports/taskN_report.txt`.

## Кратко о реализации

1. **Заведения.** `csv.reader` на каждой строке, расстояние по формуле гаверсинуса
   (`R = 6 371 008.8 м`). Пары строятся через `cartesian` с фильтром `id1 < id2`,
   топы — через `takeOrdered`.
2. **Amazon.** Отзывы разбираются `json.loads`, товары — `eval` в ограниченном
   окружении `{"__builtins__": {}}` (как требует задание, но без доступа к
   встроенным функциям). Средние — `reduceByKey`, названия — `join` с метаданными,
   результат — `saveAsTextFile`.
3. **MovieLens.** Для каждого пользователя строятся пары фильмов и произведения их
   оценок, скалярные произведения суммируются `reduceByKey`, нормы векторов
   считаются отдельно; косинус — `dot / (||m1|| * ||m2||)`. Пары без общих
   пользователей имеют сходство 0 и в топ не попадают.

## Примечания

- `PYTHONHASHSEED=0` обязателен: иначе PySpark на Python 3 падает на операциях
  с partitioner'ом по строковым ключам.
- Без `winutils.exe`/`hadoop.dll` локальный Spark на Windows может не запускаться.

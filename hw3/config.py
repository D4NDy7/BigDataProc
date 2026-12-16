"""HW3. Общие настройки: каналы Telegram, Kafka, окна и каталоги.

Значения можно переопределить переменными окружения — удобно, если брокер
запущен не на localhost:

* ``HW3_KAFKA_BOOTSTRAP`` — адрес брокера (по умолчанию ``localhost:9092``);
* ``HW3_TOPIC`` — топик с сообщениями (по умолчанию ``telegram-messages``);
* ``HW3_TELEGRAM_CREDENTIALS`` — путь к файлу с api_id/api_hash/phone.

Учётные данные Telegram (``api_id``, ``api_hash``, ``phone``) скрипт
``producer_telegram.py`` берёт из переменных окружения ``TG_API_ID``,
``TG_API_HASH``, ``TG_PHONE`` или из файла ``hw3/telegram.env``
(в git не входит), формат — ``KEY=VALUE`` по строке.
"""

import os
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

DATA_DIR = ROOT / "data"
OUTPUT_DIR = DATA_DIR / "output" / "hw3"
REPORTS_DIR = HW3_DIR / "reports"
CHECKPOINT_DIR = OUTPUT_DIR / "checkpoints"

# Каналы из задания (id без -100 в начале, как в docs/BigData_HW3.md)
CHANNELS = [
    1050820672,
    1149896996,
    1101170442,
    1036362176,
    1310155678,
    1001872252,
    1054549314,
    1073571855,
]

KAFKA_BOOTSTRAP = os.environ.get("HW3_KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC = os.environ.get("HW3_TOPIC", "telegram-messages")

# Kafka-брокер из tools/kafka (ставится hw3/setup_env.py)
KAFKA_HOME = ROOT / "tools" / "kafka"
KAFKA_DATA_DIR = DATA_DIR / "kafka"
KAFKA_CONFIG_PATH = KAFKA_HOME / "config" / "hw3-kraft.properties"
SPARK_KAFKA_JARS_DIR = ROOT / "tools" / "spark-kafka-jars"

# --- Окна Spark Streaming (секунды) ---------------------------------------
# Микро-батч 30 с: все окна задания кратны ему (30, 60, 600).
BATCH_SECONDS = 30
# Задание 1: количество сообщений пользователя за 1 мин и за 10 мин, каждые 30 с
WINDOW_SHORT_SECONDS = 60
WINDOW_LONG_SECONDS = 600
# Задание 2: накопление собственных имён, срез раз в минуту, не менее 30 мин
NOUNS_WINDOW_SECONDS = 60
NOUNS_MIN_DURATION_MINUTES = 30
# Сколько строк показывать в консоли на каждом окне/срезе
TOP_N = 20

TELEGRAM_CREDENTIALS_PATH = Path(
    os.environ.get("HW3_TELEGRAM_CREDENTIALS", HW3_DIR / "telegram.env")
)

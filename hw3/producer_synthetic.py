"""HW3. Синтетический продюсер: тот же поток сообщений, что и из Telegram.

Нужен, чтобы отлаживать и демонстрировать пайплайн без учётных данных
Telegram (и без VPN: серверы Telegram из части сетей недоступны). Формат
событий совпадает с ``producer_telegram.py``, поэтому задачи Spark Streaming
не отличают синтетику от настоящих сообщений.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw3/producer_synthetic.py --rate 5 --duration-min 30
"""

import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение PySpark

from hw3 import config, events  # noqa: E402

CHANNEL_TITLES = {
    1050820672: "Городские новости",
    1149896996: "Технологии и связь",
    1101170442: "Афиша и культура",
    1036362176: "Финансы и рынки",
    1310155678: "Спорт",
    1001872252: "Образование",
    1054549314: "Авто и транспорт",
    1073571855: "Наука и космос",
}

USERS = [
    (1001, "a_petrov", "Алексей Петров"),
    (1002, "m_sidorova", "Мария Сидорова"),
    (1003, "ivan_k", "Иван Кузнецов"),
    (1004, "olga_v", "Ольга Волкова"),
    (1005, "dmitry_s", "Дмитрий Соколов"),
    (1006, "an_popova", "Анна Попова"),
    (1007, "sergey_m", "Сергей Морозов"),
    (1008, "n_lebedeva", "Наталья Лебедева"),
    (1009, "k_orlov", "Кирилл Орлов"),
    (1010, None, "Павел Зайцев"),  # без username: выводим полное имя
]

# Шаблоны текстов: в середине предложения — имена собственные, первое слово
# предложения с заглавной буквы (по правилу задания оно не учитывается).
# Названия подставляются в именительном падеже, поэтому конструкции выбраны
# без склонения («новости {city}», «город {city}», списки через запятую).
TEMPLATES = [
    "Сегодня {person}: {company}, {city}, {month}.",
    "Смотрите: {person}, {company} — новости {city}.",
    "Открытие: {city}, {company}, куратор {person}.",
    "Новый рейс: {city}, {city2}, {company}.",
    "{person}: {company} расширяет производство, город {city}.",
    "Отчёт {company} представил {person}: {city}, {month}.",
    "Погода: {city}, {month}, ясно и без осадков.",
    "Курс валют: {company}, {company2}, прогноз на {month}.",
    "Премьера «{film}»: {city}, режиссёр {person}.",
    "Соревнования: {city}, победитель {person}, {city2}.",
    "Учёные: {city}, {company}, статья вместе с {person}.",
    "Подписывайтесь: новости {city}, {company}, {month}.",
    "Напоминаем: встреча, {city}, ведёт {person}.",
    "Сервис {company}: обновление, города {city} и {city2}.",
    "Фестиваль «{film}»: {city}, {city2}, {month}.",
    "{person}: проект «{film}», {company}, город {city}.",
    "Аналитики {company}: спрос растёт, города {city} и {city2}.",
    "Мост через реку: {city}, {person}, {company}.",
    "Конференция «{film}»: {city}, спикер {person}.",
    "Команда {company}: запуск, город {city}, {month}.",
    "Исследование {person} о климате: {city}, {company}.",
    "Выставка работ {person}: {city}, {month}, {company}.",
]

CITIES = [
    "Москва", "Петербург", "Казань", "Новосибирск", "Сочи", "Екатеринбург",
    "Калининград", "Мурманск", "Владивосток", "Иркутск", "Самара", "Тула",
]
PEOPLE = [
    "Андрей Николаев", "Елена Смирнова", "Виктор Лебедев", "Татьяна Крылова",
    "Игорь Савельев", "Марина Громова", "Олег Белов", "Софья Ковалёва",
    "Артём Дьяков", "Ксения Родина",
]
COMPANIES = [
    "Ростех", "Яндекс", "Сбер", "Аэрофлот", "Газпром", "Магнит", "Тинькофф",
    "Росатом", "Лукойл", "ВКонтакте",
]
FILMS = [
    "Северный ветер", "Тихий океан", "Последний рейс", "Летний сад",
    "Зимняя дорога", "Седьмое небо",
]
MONTHS = [
    "январь", "февраль", "март", "апрель", "май", "июнь", "июль", "август",
    "сентябрь", "октябрь", "ноябрь", "декабрь",
]


def make_text(rng: random.Random) -> str:
    """Текст сообщения из шаблона."""
    template = rng.choice(TEMPLATES)
    return template.format(
        person=rng.choice(PEOPLE),
        city=rng.choice(CITIES),
        city2=rng.choice(CITIES),
        company=rng.choice(COMPANIES),
        company2=rng.choice(COMPANIES),
        film=rng.choice(FILMS),
        month=rng.choice(MONTHS),
    )


def make_event(rng: random.Random, message_id: int) -> dict:
    """Одно событие в формате, общем для обоих продюсеров."""
    channel_id = rng.choice(config.CHANNELS)
    user_id, username, full_name = rng.choice(USERS)
    return {
        "channel_id": channel_id,
        "channel": CHANNEL_TITLES.get(channel_id, str(channel_id)),
        "user_id": user_id,
        "username": username,
        "full_name": full_name,
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "ts": events.now_ms(),
        "message_id": message_id,
        "text": make_text(rng),
    }


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Синтетический поток сообщений в Kafka")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.TOPIC)
    parser.add_argument("--rate", type=float, default=4.0, help="сообщений в секунду")
    parser.add_argument("--duration-min", type=float, default=0.0, help="0 — до Ctrl+C")
    parser.add_argument("--seed", type=int, default=42, help="seed генератора")
    parser.add_argument("--dry-run", action="store_true", help="печатать вместо отправки")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    rng = random.Random(args.seed)
    if args.rate <= 0:
        raise SystemExit("--rate должен быть больше нуля")
    interval = 1.0 / args.rate
    deadline = time.time() + args.duration_min * 60 if args.duration_min else None

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer

        try:
            producer = KafkaProducer(
                bootstrap_servers=args.bootstrap,
                value_serializer=lambda value: value.encode("utf-8"),
                acks=1,
                linger_ms=50,
                # если брокер пропал, send не должен висеть бесконечно
                max_block_ms=10_000,
            )
        except Exception as error:
            print(f"Не удалось подключиться к Kafka {args.bootstrap}: {error}")
            print("Поднимите брокер: python hw3/kafka_tools.py start")
            print("Либо проверьте поток без Kafka: --dry-run")
            return 1
        print(f"Kafka: {args.bootstrap}, топик {args.topic}, {args.rate:g} сообщ./с")
    else:
        print(f"dry-run: {args.rate:g} сообщ./с, без отправки в Kafka")

    sent = 0
    started = time.time()
    try:
        while True:
            if deadline is not None and time.time() >= deadline:
                break
            event = make_event(rng, sent + 1)
            payload = events.to_json(event)
            if producer is None:
                print(payload)
            else:
                try:
                    producer.send(args.topic, payload)
                except Exception as error:
                    print(f"\nНе удалось отправить сообщение в Kafka: {error}")
                    print(f"Проверьте брокер {args.bootstrap}: python hw3/kafka_tools.py status")
                    return 1
            sent += 1
            if sent % int(max(args.rate, 1) * 10) == 0:
                if producer is not None:
                    producer.flush()
                print(f"  отправлено {sent} сообщений за {time.time() - started:.0f} с")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nОстановлено пользователем")
    finally:
        if producer is not None:
            producer.flush()
            producer.close()
    print(f"Итого отправлено: {sent} сообщений")
    return 0


if __name__ == "__main__":
    sys.exit(main())

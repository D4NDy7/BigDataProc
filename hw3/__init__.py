"""HW3. Обработка потоков данных посредством Spark Streaming.

Telegram → Python-продюсер → Kafka → Spark Streaming (DStreams).

Модули:

* :mod:`hw3.config` — каналы, адрес брокера, окна, каталоги;
* :mod:`hw3.events` — схема сообщения и разбор собственных имён;
* :mod:`hw3.kafka_tools` — запуск локального брокера KRaft и создание топика;
* :mod:`hw3.producer_telegram` — telethon → Kafka;
* :mod:`hw3.producer_synthetic` — генератор сообщений для отладки без Telegram;
* :mod:`hw3.task1_user_messages` — задание 1;
* :mod:`hw3.task2_proper_nouns` — задание 2.
"""

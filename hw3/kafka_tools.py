"""HW3. Локальный брокер Kafka (KRaft, одна нода) и работа с топиком.

Скрипт сам готовит конфигурацию KRaft, форматирует хранилище и умеет
запускать/останавливать брокер. Java берётся из портативного JDK в ``tools``
(тот же, что использует PySpark), поэтому JDK в системе не нужен.

Команды:

    python hw3/kafka_tools.py start      # поднять брокер и создать топик
    python hw3/kafka_tools.py status
    python hw3/kafka_tools.py topic      # создать топик, если его нет
    python hw3/kafka_tools.py consume    # посмотреть сообщения в топике
    python hw3/kafka_tools.py stop
    python hw3/kafka_tools.py reset      # стереть данные брокера и топик

Брокер запускается напрямую через ``java -cp libs/*``, а не через
``bin/windows/kafka-server-start.bat``: путь проекта содержит пробелы, и
пакетные обёртки в такой ситуации ломаются на classpath.
"""

import argparse
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и пути к портативному JDK

from hw3 import config  # noqa: E402,F401

KAFKA_CLASS = "kafka.Kafka"
STORAGE_CLASS = "kafka.tools.StorageTool"
# meta.properties KRaft лежит внутри log.dirs (data/kafka/logs), именно этот
# файл содержит cluster.id и признак уже отформатированного хранилища.
STORAGE_UUID_FILE = config.KAFKA_DATA_DIR / "logs" / "meta.properties"
PID_FILE = config.KAFKA_DATA_DIR / "kafka.pid"
SERVER_LOG = config.KAFKA_DATA_DIR / "server.log"


def java_executable() -> Path:
    """Путь к java.exe портативного JDK."""
    jdks = sorted((config.ROOT / "tools").glob("jdk-*"))
    if not jdks:
        raise FileNotFoundError("Нет портативного JDK в tools/ — см. hw3/setup_env.py")
    java = jdks[-1] / "bin" / "java.exe"
    if not java.exists():
        raise FileNotFoundError(f"Нет java.exe: {java}")
    return java


def classpath() -> str:
    """Classpath брокера: все jar-ы из tools/kafka/libs."""
    libs = config.KAFKA_HOME / "libs"
    if not libs.exists():
        raise FileNotFoundError(
            f"Не найден Kafka в {config.KAFKA_HOME}. Запустите: python hw3/setup_env.py"
        )
    return str(libs / "*")


def _as_property_path(path: Path) -> str:
    """Путь в стиле Java properties: прямые слэши, без экранирования."""
    return path.as_posix()


def kafka_config_text() -> str:
    """Содержимое конфигурации KRaft-брокера (broker + controller в одном)."""
    return "\n".join(
        [
            "process.roles=broker,controller",
            "node.id=1",
            # controller и broker в одном процессе: 9093 — controller, 9092 — клиенты.
            # Только IPv4: на Windows localhost резолвится в ::1, и Java, и Python
            # клиенты тогда «не видят» друг друга.
            "controller.quorum.voters=1@127.0.0.1:9093",
            "listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093",
            "advertised.listeners=PLAINTEXT://127.0.0.1:9092",
            "inter.broker.listener.name=PLAINTEXT",
            "controller.listener.names=CONTROLLER",
            "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            f"log.dirs={_as_property_path(config.KAFKA_DATA_DIR / 'logs')}",
            "num.partitions=3",
            "num.network.threads=3",
            "num.io.threads=8",
            "socket.send.buffer.bytes=102400",
            "socket.receive.buffer.bytes=102400",
            "socket.request.max.bytes=104857600",
            "num.recovery.threads.per.data.dir=1",
            "offsets.topic.replication.factor=1",
            "transaction.state.log.replication.factor=1",
            "transaction.state.log.min.isr=1",
            "log.retention.hours=168",
            "log.segment.bytes=1073741824",
            "log.retention.check.interval.ms=300000",
            "auto.create.topics.enable=true",
            "group.initial.rebalance.delay.ms=0",
            "",
        ]
    )


def write_config() -> Path:
    """Пишет конфигурацию брокера в tools/kafka/config/hw3-kraft.properties."""
    config.KAFKA_CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    config.KAFKA_CONFIG_PATH.write_text(kafka_config_text(), encoding="utf-8")
    return config.KAFKA_CONFIG_PATH


def _run_java(*args: str, env=None) -> subprocess.CompletedProcess:
    """Запускает java с classpath брокера и возвращает результат."""
    command = [str(java_executable()), "-cp", classpath(), *args]
    return subprocess.run(
        command,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
        timeout=180,
    )


def _storage_tool(*args: str) -> str:
    result = _run_java(STORAGE_CLASS, *args)
    if result.returncode != 0:
        raise RuntimeError(
            "Ошибка kafka-storage:\n" + (result.stdout or "") + (result.stderr or "")
        )
    return result.stdout


def format_storage(force: bool = False) -> None:
    """Форматирует каталог данных брокера (idempotent)."""
    config.KAFKA_DATA_DIR.mkdir(parents=True, exist_ok=True)
    config_path = write_config()
    if STORAGE_UUID_FILE.exists() and not force:
        print(f"  хранилище уже отформатировано: {STORAGE_UUID_FILE.parent}")
        return
    if force and (config.KAFKA_DATA_DIR / "logs").exists():
        shutil.rmtree(config.KAFKA_DATA_DIR / "logs")
    cluster_id = _storage_tool("random-uuid").strip()
    print(f"  форматирование хранилища, cluster id {cluster_id}")
    _storage_tool("format", "-t", cluster_id, "-c", str(config_path))


def port_open(host: str = "127.0.0.1", port: int = 9092, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def is_running() -> bool:
    """Брокер отвечает на 9092 (и pid-файл указывает на живой процесс)."""
    if not port_open():
        return False
    pid = read_pid()
    if pid is None:
        return True
    try:
        os.kill(pid, 0)  # на Windows просто проверка существования процесса
    except (OSError, SystemError):
        return True  # порт открыт — значит, брокер жив, просто pid не наш
    return True


def read_pid() -> int | None:
    if not PID_FILE.exists():
        return None
    try:
        return int(PID_FILE.read_text(encoding="utf-8").strip())
    except (ValueError, OSError):
        return None


def wait_ready(timeout_seconds: float = 120.0) -> bool:
    """Ждёт, пока порт брокера начнёт принимать соединения."""
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if port_open():
            return True
        if SERVER_LOG.exists():
            tail = SERVER_LOG.read_text(encoding="utf-8", errors="replace")[-4000:]
            if "ERROR" in tail and "FATAL" in tail:
                return False
        time.sleep(1.0)
    return False


def broker_command() -> list[str]:
    """Команда запуска брокера: java + логирование log4j + класс kafka.Kafka."""
    log4j = config.KAFKA_HOME / "config" / "log4j.properties"
    command = [str(java_executable()), "-Xmx512m", "-Xms256m"]
    if log4j.exists():
        command.append(f"-Dlog4j.configuration=file:{log4j.as_posix()}")
    command += ["-cp", classpath(), KAFKA_CLASS, str(config.KAFKA_CONFIG_PATH)]
    return command


def run() -> int:
    """Запускает брокер в текущем процессе (для отдельного окна консоли).

    Этот режим надёжнее detached-запуска: брокер живёт ровно столько, сколько
    открыто окно, и его логи видны прямо в консоли. Остановка — Ctrl+C.
    """
    format_storage()
    print(f"Брокер Kafka {config.KAFKA_BOOTSTRAP}, конфиг {config.KAFKA_CONFIG_PATH}")
    print("Остановка — Ctrl+C")
    try:
        return subprocess.call(broker_command())
    except KeyboardInterrupt:
        print("\nБрокер остановлен")
        return 0


def start(wait: bool = True, timeout_seconds: float = 120.0) -> bool:
    """Запускает брокер в фоне (переживает завершение скрипта)."""
    if is_running():
        print(f"Брокер уже запущен на {config.KAFKA_BOOTSTRAP}")
        return True
    format_storage()

    config.KAFKA_DATA_DIR.mkdir(parents=True, exist_ok=True)
    log_handle = SERVER_LOG.open("a", encoding="utf-8")
    log_handle.write(f"\n===== запуск {time.strftime('%Y-%m-%d %H:%M:%S')} =====\n")
    log_handle.flush()

    env = dict(os.environ)
    env["JAVA_HOME"] = str(java_executable().parent.parent)
    env["KAFKA_HEAP_OPTS"] = "-Xmx512m -Xms256m"

    creationflags = 0
    if os.name == "nt":
        # отдельная группа процессов, чтобы брокер не умер вместе с оболочкой
        creationflags = subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.DETACHED_PROCESS

    process = subprocess.Popen(
        broker_command(),
        stdout=log_handle,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        env=env,
        creationflags=creationflags,
        close_fds=True,
    )
    PID_FILE.write_text(str(process.pid), encoding="utf-8")
    print(f"  брокер запущен, pid {process.pid}, лог {SERVER_LOG}")

    if not wait:
        return True
    print("  ожидание готовности порта 9092…")
    if wait_ready(timeout_seconds):
        print(f"  готово: {config.KAFKA_BOOTSTRAP}")
        return True
    print(f"  брокер не поднялся за {timeout_seconds:.0f} с, смотрите {SERVER_LOG}")
    if SERVER_LOG.exists():
        print("  последние строки лога:")
        for line in SERVER_LOG.read_text(encoding="utf-8", errors="replace").splitlines()[-15:]:
            print("    " + line)
    return False


def stop(timeout_seconds: float = 60.0) -> bool:
    """Останавливает брокер по pid-файлу (или по открытому порту)."""
    pid = read_pid()
    if pid is None and not port_open():
        print("Брокер не запущен")
        return True
    if pid is not None:
        subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"] if os.name == "nt" else ["kill", str(pid)],
            capture_output=True,
        )
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if not port_open():
            PID_FILE.unlink(missing_ok=True)
            print("Брокер остановлен")
            return True
        time.sleep(1.0)
    print("Порт 9092 всё ещё занят — проверьте процессы java")
    return False


def ensure_topic(name: str = config.TOPIC, partitions: int = 3, timeout: float = 30.0) -> bool:
    """Создаёт топик, если его ещё нет (идемпотентно)."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        client = None
        try:
            client = KafkaAdminClient(
                bootstrap_servers=config.KAFKA_BOOTSTRAP, client_id="hw3-admin", request_timeout_ms=10000
            )
            client.create_topics([NewTopic(name=name, num_partitions=partitions, replication_factor=1)])
            print(f"  топик создан: {name} ({partitions} партиции)")
            return True
        except TopicAlreadyExistsError:
            print(f"  топик уже существует: {name}")
            return True
        except Exception as error:  # брокер мог ещё не доготовиться
            last_error = error
            time.sleep(2.0)
        finally:
            if client is not None:
                client.close()
    print(f"  не удалось создать топик {name}: {last_error}")
    return False


def consume(limit: int = 10, timeout_ms: int = 5000) -> int:
    """Печатает первые limit сообщений топика (для проверки пайплайна)."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        config.TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=timeout_ms,
        group_id=None,
    )
    try:
        for index, message in enumerate(consumer, start=1):
            value = message.value.decode("utf-8", errors="replace")
            print(f"{index:>3}. {value[:300]}")
            if index >= limit:
                break
    finally:
        consumer.close()
    return 0


def status() -> int:
    state = "запущен" if is_running() else "не запущен"
    print(f"Kafka: {state} ({config.KAFKA_BOOTSTRAP})")
    print(f"  KAFKA_HOME: {config.KAFKA_HOME}")
    print(f"  данные:     {config.KAFKA_DATA_DIR}")
    if not config.KAFKA_HOME.exists():
        print("  брокер не установлен: python hw3/setup_env.py")
        return 1
    if is_running():
        try:
            from kafka.admin import KafkaAdminClient

            client = KafkaAdminClient(
                bootstrap_servers=config.KAFKA_BOOTSTRAP, client_id="hw3-status", request_timeout_ms=8000
            )
            topics = sorted(client.list_topics())
            client.close()
            print(f"  топики: {', '.join(topics) if topics else '(нет)'}")
        except Exception as error:
            print(f"  топики недоступны: {error}")
    return 0


def reset() -> int:
    """Полная очистка: остановить брокер и удалить его данные."""
    stop()
    if config.KAFKA_DATA_DIR.exists():
        shutil.rmtree(config.KAFKA_DATA_DIR)
        print(f"Данные брокера удалены: {config.KAFKA_DATA_DIR}")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Локальный Kafka-брокер для HW3")
    sub = parser.add_subparsers(dest="command", required=True)

    start_parser = sub.add_parser("start", help="запустить брокер в фоне и создать топик")
    start_parser.add_argument("--topic", default=config.TOPIC)
    start_parser.add_argument("--no-topic", action="store_true", help="не создавать топик")
    start_parser.add_argument("--timeout", type=float, default=120.0)

    sub.add_parser("run", help="запустить брокер в текущем окне (Ctrl+C — остановка)")
    sub.add_parser("stop", help="остановить брокер")
    sub.add_parser("status", help="состояние брокера")
    sub.add_parser("reset", help="остановить и удалить данные брокера")

    topic_parser = sub.add_parser("topic", help="создать топик, если его нет")
    topic_parser.add_argument("--topic", default=config.TOPIC)

    consume_parser = sub.add_parser("consume", help="показать сообщения топика")
    consume_parser.add_argument("--limit", type=int, default=10)
    consume_parser.add_argument("--topic", default=config.TOPIC)

    args = parser.parse_args(argv)

    if args.command == "start":
        if not start(timeout_seconds=args.timeout):
            return 1
        if not args.no_topic:
            return 0 if ensure_topic(args.topic) else 1
        return 0
    if args.command == "run":
        return run()
    if args.command == "stop":
        return 0 if stop() else 1
    if args.command == "status":
        return status()
    if args.command == "reset":
        return reset()
    if args.command == "topic":
        return 0 if ensure_topic(args.topic) else 1
    if args.command == "consume":
        return consume(args.limit)
    parser.error("неизвестная команда")
    return 2


if __name__ == "__main__":
    sys.exit(main())

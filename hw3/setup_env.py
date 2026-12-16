"""HW3. Подготовка окружения: Kafka (KRaft) и jar-ы Kafka-коннектора Spark.

Скачивает в ./tools (каталог в .gitignore, как JDK и hadoop):

* Apache Kafka 3.8.1 (Scala 2.13) — брокер в режиме KRaft, без ZooKeeper;
* jar-ы `spark-streaming-kafka-0-10` и его зависимости для Spark 3.5.7.

Сеть нужна только на время скачивания. Скрипт идемпотентен: уже скачанные
файлы повторно не загружаются (перекачать — флаг `--force`).

Запуск из корня проекта:

    .venv/Scripts/python.exe hw3/setup_env.py
"""

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import sysconfig
import tarfile
import urllib.request
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — переключает stdout на UTF-8 и правит JAVA_HOME

TOOLS_DIR = ROOT / "tools"
DOWNLOADS_DIR = TOOLS_DIR / "downloads"
KAFKA_HOME = TOOLS_DIR / "kafka"
JARS_DIR = TOOLS_DIR / "spark-kafka-jars"

KAFKA_VERSION = "3.8.1"
KAFKA_SCALA = "2.13"
KAFKA_ARCHIVE = f"kafka_{KAFKA_SCALA}-{KAFKA_VERSION}.tgz"
KAFKA_BASE_URL = f"https://archive.apache.org/dist/kafka/{KAFKA_VERSION}"

SPARK_VERSION = "3.5.7"
SCALA_VERSION = "2.12"
MAVEN_BASE = "https://repo1.maven.org/maven2"

# jar-ы, нужные PySpark для Structured Streaming поверх Kafka:
# spark-sql-kafka-0-10 — источник данных `format("kafka")`,
# token-provider — делегирование токенов, kafka-clients и commons-pool2 —
# транспорт и пул соединений.
JARS = [
    (
        f"org/apache/spark/spark-sql-kafka-0-10_{SCALA_VERSION}/{SPARK_VERSION}/"
        f"spark-sql-kafka-0-10_{SCALA_VERSION}-{SPARK_VERSION}.jar"
    ),
    (
        f"org/apache/spark/spark-token-provider-kafka-0-10_{SCALA_VERSION}/{SPARK_VERSION}/"
        f"spark-token-provider-kafka-0-10_{SCALA_VERSION}-{SPARK_VERSION}.jar"
    ),
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
]


def _human(size: int) -> str:
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if size < 1024 or unit == "ГБ":
            return f"{size:.1f} {unit}" if unit != "Б" else f"{size} Б"
        size /= 1024
    return f"{size:.1f} ГБ"


def download(url: str, dest: Path, force: bool = False) -> Path:
    """Скачивает url в dest с индикатором прогресса."""
    if dest.exists() and not force and dest.stat().st_size > 0:
        print(f"  уже есть: {dest.name} ({_human(dest.stat().st_size)})")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"  скачивание: {url}")
    with urllib.request.urlopen(url, timeout=60) as response, tmp.open("wb") as out:
        total = int(response.headers.get("Content-Length") or 0)
        done = 0
        step = max(total // 20, 1) if total else 0
        next_mark = step
        while True:
            chunk = response.read(1 << 20)
            if not chunk:
                break
            out.write(chunk)
            done += len(chunk)
            if total and done >= next_mark:
                print(f"    {done * 100 // total:3d}%  {_human(done)} из {_human(total)}")
                next_mark += step
    tmp.replace(dest)
    print(f"  готово: {dest.name} ({_human(dest.stat().st_size)})")
    return dest


def verify_sha512(archive: Path, force: bool = False) -> None:
    """Сверяет контрольную сумму архива с .sha512 из каталога Apache.

    Формат файла у Apache — ``имя.tgz: B43FADA3 53B7DCA5 …`` (hex-группы
    через пробелы), поэтому из строки выбираются только hex-символы.
    """
    sha_file = archive.with_name(archive.name + ".sha512")
    download(f"{KAFKA_BASE_URL}/{sha_file.name}", sha_file, force)
    raw = sha_file.read_text(encoding="utf-8")
    if ":" in raw:
        raw = raw.split(":", 1)[1]
    expected = "".join(ch for ch in raw if ch in "0123456789abcdefABCDEF").lower()
    digest = hashlib.sha512()
    with archive.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    actual = digest.hexdigest()
    if actual != expected:
        raise RuntimeError(
            f"Контрольная сумма не совпала для {archive.name}:\n"
            f"  ожидалось {expected}\n  получено  {actual}"
        )
    print(f"  sha512 совпала: {actual[:16]}…")


def install_kafka(force: bool = False) -> Path:
    """Скачивает и распаковывает Kafka в tools/kafka."""
    print(f"Kafka {KAFKA_VERSION} → {KAFKA_HOME}")
    if (KAFKA_HOME / "bin").exists() and not force:
        print("  уже установлена, пропускаю")
        return KAFKA_HOME

    archive = download(f"{KAFKA_BASE_URL}/{KAFKA_ARCHIVE}", DOWNLOADS_DIR / KAFKA_ARCHIVE, force)
    verify_sha512(archive, force)

    unpack_dir = DOWNLOADS_DIR / "unpack"
    if unpack_dir.exists():
        shutil.rmtree(unpack_dir)
    unpack_dir.mkdir(parents=True)
    print(f"  распаковка: {archive.name}")
    with tarfile.open(archive, "r:gz") as tar:
        tar.extractall(unpack_dir)

    # внутри архива один каталог kafka_2.13-3.8.1
    extracted = next(p for p in unpack_dir.iterdir() if p.is_dir())
    if KAFKA_HOME.exists():
        shutil.rmtree(KAFKA_HOME)
    shutil.move(str(extracted), str(KAFKA_HOME))
    shutil.rmtree(unpack_dir)
    print(f"  установлено: {KAFKA_HOME}")
    return KAFKA_HOME


def install_jars(force: bool = False) -> Path:
    """Скачивает jar-ы Kafka-коннектора для Spark."""
    print(f"jar-ы коннектора Spark {SPARK_VERSION} → {JARS_DIR}")
    JARS_DIR.mkdir(parents=True, exist_ok=True)
    for relative in JARS:
        download(f"{MAVEN_BASE}/{relative}", JARS_DIR / Path(relative).name, force)
    return JARS_DIR


def check_hadoop_permissions() -> None:
    """Проверяет, что Hadoop сможет менять права в рабочей папке.

    Hadoop на Windows при каждой записи в локальную ФС вызывает chmod
    (через нативную hadoop.dll), а в папках с урезанным ACL — например,
    в песочнице или на сетевом диске — смена прав запрещена. Тогда Spark
    падает с «Mkdirs failed to create …». Проверяем заранее и объясняем.
    """
    hadoop_bin = TOOLS_DIR / "hadoop" / "bin"
    winutils = hadoop_bin / "winutils.exe"
    if not winutils.exists():
        print("winutils.exe не найден — пропускаю проверку прав")
        return

    probe = TOOLS_DIR / "chmod_probe"
    probe.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [str(winutils), "chmod", "777", str(probe)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    shutil.rmtree(probe, ignore_errors=True)
    if result.returncode == 0:
        print("chmod в рабочей папке работает: Spark сможет писать результаты")
        return
    print(
        "ВНИМАНИЕ: chmod в рабочей папке запрещён (урезанный ACL).\n"
        "  Hadoop вызывает chmod при каждой записи, поэтому Spark не сможет\n"
        "  сохранять checkpoint и файлы результата («Mkdirs failed to create …»).\n"
        "  Запускайте задачи из обычного терминала и держите проект в папке,\n"
        "  где вы владелец с полными правами (не сетевой диск, не песочница)."
    )


def check_java() -> str:
    """Проверяет портативный JDK из tools/ (его же использует common.py)."""
    jdks = sorted(TOOLS_DIR.glob("jdk-*"))
    if not jdks:
        raise FileNotFoundError(
            "Не найден портативный JDK в tools/jdk-* — см. README проекта."
        )
    java = jdks[-1] / "bin" / "java.exe"
    if not java.exists():
        raise FileNotFoundError(f"Нет java.exe: {java}")
    result = subprocess.run(
        [str(java), "-version"], capture_output=True, text=True, encoding="utf-8", errors="replace"
    )
    version = (result.stderr or result.stdout).strip().splitlines()[0]
    print(f"JDK: {java.parent.parent.name} ({version})")
    return str(jdks[-1])


def install_python_deps(force: bool = False) -> None:
    """Ставит в venv kafka-python и telethon с зависимостями."""
    print("Python-пакеты: kafka-python, telethon")

    def pip(*args: str) -> None:
        subprocess.run(
            [sys.executable, "-m", "pip", "install", "--no-input",
             "--disable-pip-version-check", "--timeout", "60", *args],
            check=True,
        )

    # rsa идёт wheel'ом, kafka-python тоже — эти ставятся штатно.
    pip("rsa==4.9", "kafka-python==2.0.2")
    # telethon из задания (1.24.0) сервер Telegram уже не принимает
    # (406 UPDATE_APP_TO_LOGIN), ставим актуальный; зависимости ставим сами.
    pip("--no-deps", "telethon==1.46.0")
    _install_pyaes(force)

    import kafka  # noqa: F401
    import telethon  # noqa: F401
    print(f"  telethon {telethon.__version__}, kafka-python {kafka.__version__}")


def _install_pyaes(force: bool = False) -> None:
    """Ставит pyaes обходом сломанной сборки.

    На PyPI у pyaes 1.6.1 только sdist, и его setup.py не собирается на
    свежих setuptools. Пакет чистый Python, поэтому распаковываем архив и
    копируем каталог ``pyaes`` в site-packages venv.
    """
    try:
        import pyaes  # noqa: F401
        print("  pyaes уже установлен")
        return
    except ImportError:
        pass

    meta = json.loads(
        urllib.request.urlopen("https://pypi.org/pypi/pyaes/1.6.1/json", timeout=60).read()
    )
    url = next(item["url"] for item in meta["urls"] if item["packagetype"] == "sdist")
    archive = download(url, DOWNLOADS_DIR / "pyaes-1.6.1.tar.gz", force)

    site_packages = Path(sysconfig.get_paths()["purelib"])
    unpack_dir = DOWNLOADS_DIR / "unpack-pyaes"
    if unpack_dir.exists():
        shutil.rmtree(unpack_dir)
    with tarfile.open(archive, "r:gz") as tar:
        tar.extractall(unpack_dir)
    package = next(unpack_dir.glob("pyaes-*/pyaes"))
    target = site_packages / "pyaes"
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(package, target)
    shutil.rmtree(unpack_dir)
    print(f"  pyaes скопирован в {target}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="перекачать архивы и jar-ы")
    args = parser.parse_args()

    TOOLS_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Проект: {ROOT}")
    check_java()
    check_hadoop_permissions()
    install_python_deps(args.force)
    install_jars(args.force)
    install_kafka(args.force)

    print("\nГотово. Дальше:")
    print("  1) python hw3/kafka_tools.py start     # поднять брокер и создать топик")
    print("  2) python hw3/producer_synthetic.py    # или producer_telegram.py")
    print("  3) python hw3/task1_user_messages.py")
    print("  4) python hw3/task2_proper_nouns.py")
    return 0


if __name__ == "__main__":
    sys.exit(main())

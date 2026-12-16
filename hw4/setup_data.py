"""HW4. Загрузка датасетов MovieLens (small уже в data/raw, полный — ml-latest).

Небольшой набор (ml-latest-small) ожидается в ``data/raw/ml-latest-small``.
Полный (ml-latest, ~350 МБ в zip) скачивается с files.grouplens.org и
распаковывается в ``data/raw/ml-latest``.

Сертификат files.grouplens.org не проходит стандартную проверку TLS из-за
системного времени окружения, поэтому при ошибке проверки сертификата
используется контекст без верификации (сайт официальный, данные открытые).

Запуск из корня проекта:

    .venv/Scripts/python.exe hw4/setup_data.py
"""

import argparse
import shutil
import ssl
import sys
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

HW4_DIR = Path(__file__).resolve().parent
ROOT = HW4_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод и окружение

from hw4 import config  # noqa: E402


def _human(size: float) -> str:
    for unit in ("Б", "КБ", "МБ", "ГБ"):
        if size < 1024 or unit == "ГБ":
            return f"{size:.1f} {unit}" if unit != "Б" else f"{size:.0f} Б"
        size /= 1024
    return f"{size:.1f} ГБ"


def download(url: str, dest: Path, force: bool = False) -> Path:
    """Скачивает файл с индикатором прогресса."""
    if dest.exists() and not force and dest.stat().st_size > 0:
        print(f"  уже есть: {dest.name} ({_human(dest.stat().st_size)})")
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"  скачивание: {url}")
    context = ssl.create_default_context()
    try:
        opener = urllib.request.build_opener(urllib.request.HTTPSHandler(context=context))
        response = opener.open(url, timeout=60)
    except urllib.error.URLError:
        # сертификат сайта не проходит проверку — качаем без верификации
        opener = urllib.request.build_opener(
            urllib.request.HTTPSHandler(context=ssl._create_unverified_context())
        )
        response = opener.open(url, timeout=60)
    with response, tmp.open("wb") as out:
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


def extract_zip(archive: Path, target_dir: Path, force: bool = False) -> Path:
    """Распаковывает zip в data/raw, возвращает каталог с movies.csv/ratings.csv."""
    if (target_dir / "ratings.csv").exists() and not force:
        print(f"  уже распаковано: {target_dir}")
        return target_dir
    print(f"  распаковка: {archive.name}")
    unpack_dir = target_dir.parent / "_unpack_movielens"
    if unpack_dir.exists():
        shutil.rmtree(unpack_dir)
    unpack_dir.mkdir(parents=True)
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(unpack_dir)
    # внутри архива один каталог (ml-latest/)
    inner = next(p for p in unpack_dir.iterdir() if p.is_dir())
    if target_dir.exists():
        shutil.rmtree(target_dir)
    shutil.move(str(inner), str(target_dir))
    shutil.rmtree(unpack_dir, ignore_errors=True)
    print(f"  распаковано: {target_dir}")
    return target_dir


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Загрузка полного MovieLens")
    parser.add_argument("--force", action="store_true", help="перекачать и распаковать заново")
    args = parser.parse_args(argv)

    small = config.DATASET_DIRS["small"]
    if not (small / "ratings.csv").exists():
        print(
            f"Не найден небольшой набор в {small}.\n"
            "Скачайте ml-latest-small.zip и распакуйте туда (в git данные не входят)."
        )
        return 1
    print(f"small: {small}")

    full = config.DATASET_DIRS["full"]
    if (full / "ratings.csv").exists() and not args.force:
        print(f"full: уже есть {full}")
        return 0

    print("full: ml-latest")
    archive = download(config.ML_LATEST_URL, config.ML_LATEST_ZIP, args.force)
    extract_zip(archive, full, args.force)
    print("Готово.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

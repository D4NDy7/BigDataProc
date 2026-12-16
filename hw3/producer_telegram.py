"""HW3. Продюсер Telegram → Kafka на telethon.

Скрипт подключается к каналам из задания (``JoinChannelRequest``), слушает
новые сообщения (``events.NewMessage``), определяет названия каналов
(``client.get_entity``) и отправляет каждое сообщение JSON-строкой в Kafka.

Учётные данные берутся из переменных окружения ``TG_API_ID``, ``TG_API_HASH``,
``TG_PHONE`` или из файла ``hw3/telegram.env`` (в git не входит)::

    TG_API_ID=1234567
    TG_API_HASH=0123456789abcdef0123456789abcdef
    TG_PHONE=+79990000000

Получить их: https://my.telegram.org → API development tools.

Запуск из корня проекта:

    .venv/Scripts/python.exe hw3/producer_telegram.py

Без учётных данных поток можно проверить на синтетике:
``hw3/producer_synthetic.py``.
"""

import argparse
import asyncio
import os
import sys
from pathlib import Path

HW3_DIR = Path(__file__).resolve().parent
ROOT = HW3_DIR.parent

sys.path.insert(0, str(ROOT))
import common  # noqa: E402,F401  — UTF-8 вывод окружения

from hw3 import config, events  # noqa: E402

SESSION_PATH = HW3_DIR / "telegram_session"
# одноразовый код подтверждения, если процесс запущен не из терминала
CODE_FILE = HW3_DIR / "telegram_code.txt"
CREDENTIAL_KEYS = ("TG_API_ID", "TG_API_HASH", "TG_PHONE", "TG_PROXY", "TG_PASSWORD")


def wait_for_code(path: Path, timeout_seconds: float = 600.0) -> str:
    """Ждёт одноразовый код из файла (для запуска не из интерактивной консоли).

    Файл читается и сразу удаляется; если кода нет — ждём до таймаута.
    """
    import time

    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        if path.exists():
            code = path.read_text(encoding="utf-8").strip()
            path.unlink(missing_ok=True)
            if code:
                return code
        time.sleep(1.0)
    raise SystemExit(
        f"Не дождались кода подтверждения в {path}.\n"
        "Запустите продюсер из своего терминала — он спросит код сам."
    )


def load_credentials() -> dict:
    """Читает api_id/api_hash/phone из окружения или hw3/telegram.env."""
    values = {key: os.environ.get(key, "").strip() for key in CREDENTIAL_KEYS}
    if config.TELEGRAM_CREDENTIALS_PATH.exists():
        for line in config.TELEGRAM_CREDENTIALS_PATH.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if key in values and not values[key]:
                values[key] = value.strip().strip('"').strip("'")

    missing = [key for key in ("TG_API_ID", "TG_API_HASH") if not values[key]]
    if missing:
        raise SystemExit(
            "Не заданы учётные данные Telegram: " + ", ".join(missing) + "\n\n"
            "Создайте приложение на https://my.telegram.org (API development tools)\n"
            f"и положите в {config.TELEGRAM_CREDENTIALS_PATH} строки:\n"
            "  TG_API_ID=1234567\n"
            "  TG_API_HASH=0123456789abcdef0123456789abcdef\n"
            "  TG_PHONE=+79990000000\n\n"
            "Или задайте переменные окружения с теми же именами.\n"
            "Проверить пайплайн без Telegram: python hw3/producer_synthetic.py"
        )

    # Проверяем формат заранее: телеграм на кривой api_hash отвечает невнятно
    api_id = values["TG_API_ID"].strip('"').strip("'")
    if not api_id.isdigit():
        raise SystemExit(f"TG_API_ID должен быть числом (digits), сейчас {api_id!r}")
    api_hash = values["TG_API_HASH"].strip('"').strip("'")
    if len(api_hash) != 32 or any(ch not in "0123456789abcdefABCDEF" for ch in api_hash):
        raise SystemExit(
            "TG_API_HASH не похож на настоящий: нужно ровно 32 hex-символа "
            f"(0-9, a-f), а сейчас {len(api_hash)} символов.\n"
            "Скопируйте поле «App api_hash» со страницы https://my.telegram.org "
            "→ API development tools."
        )
    values["TG_API_ID"] = api_id
    values["TG_API_HASH"] = api_hash
    return values


async def resolve_channel(client, channel):
    """Ищет канал по id (с префиксом -100 и без) или по @username."""
    from telethon.errors import RPCError

    text = str(channel).strip()
    candidates = []
    if text.lstrip("-").isdigit():
        raw = int(text)
        candidates = [raw, int(f"-100{raw}")]
    else:
        candidates = [text if text.startswith("@") else "@" + text]

    last_error = None
    for candidate in candidates:
        try:
            return await client.get_entity(candidate)
        except (ValueError, RPCError) as error:  # канал не найден в этом виде
            last_error = error
    print(f"  не удалось определить канал {channel}: {last_error}")
    return None


async def join_channel(client, entity) -> bool:
    """Подписывается на канал (если ещё не подписан)."""
    from telethon.errors import RPCError
    from telethon.tl.functions.channels import JoinChannelRequest

    try:
        await client(JoinChannelRequest(entity))
        return True
    except RPCError as error:
        # уже участник или канал закрыт — не считаем это фатальной ошибкой
        print(f"  не удалось подписаться на {getattr(entity, 'title', entity)}: {error}")
        return False


def build_event(event) -> dict:
    """Преобразует сообщение telethon в словарь события HW3."""
    sender = getattr(event, "sender", None)
    username = getattr(sender, "username", None)
    full_name = " ".join(
        part for part in (getattr(sender, "first_name", None), getattr(sender, "last_name", None)) if part
    )
    chat = getattr(event, "chat", None)
    sent_at = event.message.date
    return {
        "channel_id": getattr(chat, "id", None) or event.chat_id,
        "channel": getattr(chat, "title", None) or "",
        "user_id": event.sender_id,
        "username": username,
        "full_name": full_name or None,
        "date": sent_at.isoformat() if sent_at else None,
        "ts": int(sent_at.timestamp() * 1000) if sent_at else events.now_ms(),
        "message_id": event.message.id,
        "text": event.message.message or "",
    }


async def perform_login(client, phone, credentials, code_file) -> None:
    """Вход в аккаунт: запрос кода, ожидание кода и sign_in.

    После получения кода соединение пересоздаётся: socks5-прокси может тихо
    закрыть простаивающий сокет, и запрос на вход тогда «висит» без ответа.
    """
    from telethon.errors import (
        AuthRestartError,
        FloodWaitError,
        PasswordHashInvalidError,
        PhoneCodeExpiredError,
        PhoneCodeInvalidError,
        SessionPasswordNeededError,
    )

    await client.connect()
    if await client.is_user_authorized():
        return

    # Шаг 2FA: если пароль задан, пробуем завершить вход в уже начатой сессии
    # (код подтверждения при этом не нужен)
    password = credentials.get("TG_PASSWORD") or None
    if password:
        try:
            await client.sign_in(password=password)
            return
        except PasswordHashInvalidError:
            raise SystemExit("Неверный пароль 2FA (TG_PASSWORD). Поправьте hw3/telegram.env.")
        except Exception:
            # сессия не в состоянии ожидания пароля — идём обычным входом с кодом
            pass

    try:
        sent = await client.send_code_request(phone)
    except FloodWaitError as error:
        raise SystemExit(
            f"Telegram просит подождать {error.seconds} с перед следующим кодом. "
            "Подождите и перезапустите продюсер."
        )
    except AuthRestartError:
        Path(str(SESSION_PATH) + ".session").unlink(missing_ok=True)
        raise SystemExit(
            "Telegram попросил перезапустить авторизацию (AuthRestartError). "
            "Файл сессии удалён — просто запустите продюсер снова."
        )

    loop = asyncio.get_running_loop()
    if code_file:
        path = Path(code_file)
        print(f"Код подтверждения отправлен. Положите его в {path} (жду 10 минут)")
        code = await loop.run_in_executor(None, wait_for_code, path)
    elif sys.stdin.isatty():
        prompt = "Код подтверждения из Telegram: "
        code = (await loop.run_in_executor(None, input, prompt)).strip()
    else:
        print(f"Код подтверждения отправлен. Положите его в {CODE_FILE} (жду 10 минут)")
        code = await loop.run_in_executor(None, wait_for_code, CODE_FILE)

    # свежее соединение перед sign_in: прокси мог оборвать простаивающий сокет
    await client.disconnect()
    await client.connect()
    try:
        await client.sign_in(phone=phone, code=code, phone_code_hash=sent.phone_code_hash)
    except FloodWaitError as error:
        raise SystemExit(
            f"Слишком частые попытки: подождите {error.seconds} с и перезапустите продюсер."
        )
    except (PhoneCodeInvalidError, PhoneCodeExpiredError) as error:
        raise SystemExit(
            f"Код не подошёл ({type(error).__name__}). Запустите продюсер снова — придёт новый код."
        )
    except SessionPasswordNeededError:
        if not password:
            raise SystemExit(
                "У аккаунта включён пароль 2FA: добавьте TG_PASSWORD в hw3/telegram.env "
                "и запустите продюсер снова — новый код не потребуется."
            )
        try:
            await client.sign_in(password=password)
        except PasswordHashInvalidError:
            raise SystemExit("Неверный пароль 2FA (TG_PASSWORD). Поправьте hw3/telegram.env.")


async def run(args) -> int:
    from kafka import KafkaProducer
    from telethon import TelegramClient
    from telethon import events as tg_events

    credentials = load_credentials()
    api_id = int(credentials["TG_API_ID"])
    api_hash = credentials["TG_API_HASH"]
    phone = credentials["TG_PHONE"] or None

    proxy = args.proxy or credentials.get("TG_PROXY") or os.environ.get("HW3_TELEGRAM_PROXY") or None
    client_options = {}
    if proxy:
        # Для socks5 нужен пакет python-socks[asyncio]: telethon не умеет сам.
        client_options["proxy"] = parse_proxy(proxy)

    producer = None
    if not args.dry_run:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            value_serializer=lambda value: value.encode("utf-8"),
            acks=1,
            linger_ms=50,
        )

    client = TelegramClient(str(SESSION_PATH), api_id, api_hash, **client_options)
    code_file = args.code_file or (None if sys.stdin.isatty() else str(CODE_FILE))
    await perform_login(client, phone, credentials, code_file)
    print(f"Telegram: вошли как {(await client.get_me()).first_name}")

    # Диалоги пополняют кэш сущностей сессии: каналы, на которые вы подписаны,
    # после этого находятся по числовому id (иначе get_entity по id требует
    # username или access hash, которого у новых сессий нет).
    try:
        await client.get_dialogs()
    except Exception as error:  # не критично для уже известных каналов
        print(f"  не удалось загрузить диалоги: {error}")

    entities = []
    seen_ids = set()
    for channel in args.channels:
        entity = await resolve_channel(client, channel)
        if entity is None:
            continue
        channel_id = getattr(entity, "id", None)
        if channel_id in seen_ids:
            # @mash и @breakingmash — один и тот же канал
            continue
        seen_ids.add(channel_id)
        title = getattr(entity, "title", str(channel))
        if args.join:
            await join_channel(client, entity)
        entities.append(entity)
        print(f"  канал: {title} (id={channel_id})")

    if not entities:
        print("Ни один канал не найден — проверьте id/подписку и VPN")
        return 1

    sent = 0
    loop = asyncio.get_running_loop()

    @client.on(tg_events.NewMessage(chats=entities))
    async def handler(event):
        nonlocal sent
        payload = events.to_json(build_event(event))
        if producer is None:
            print(payload)
        else:
            # KafkaProducer синхронный: отправляем в пуле, чтобы не блокировать loop
            await loop.run_in_executor(None, producer.send, args.topic, payload)
        sent += 1
        if sent % 50 == 0:
            print(f"  отправлено {sent} сообщений")

    print(f"Kafka: {args.bootstrap}, топик {args.topic}. Слушаю каналы, Ctrl+C — выход")
    try:
        await client.run_until_disconnected()
    except KeyboardInterrupt:
        print("\nОстановлено пользователем")
    finally:
        if producer is not None:
            producer.flush()
            producer.close()
    print(f"Итого отправлено: {sent} сообщений")
    return 0


def parse_proxy(value: str):
    """Разбирает URL прокси (socks5://host:port) в кортеж для telethon."""
    try:
        from python_socks import parse_proxy_url
    except ImportError:
        raise SystemExit(
            "Для --proxy нужен пакет python-socks:\n"
            '  .venv/Scripts/python.exe -m pip install "python-socks[asyncio]"'
        )
    return parse_proxy_url(value)


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Telegram → Kafka через telethon")
    parser.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    parser.add_argument("--topic", default=config.TOPIC)
    parser.add_argument(
        "--channels", nargs="*", default=config.CHANNELS, help="id или @username каналов"
    )
    parser.add_argument("--join", action="store_true", default=True, help="подписываться на каналы")
    parser.add_argument("--no-join", dest="join", action="store_false")
    parser.add_argument("--proxy", default=None, help="socks5://host:port для доступа к Telegram")
    parser.add_argument(
        "--code-file",
        default=None,
        help=f"файл с одноразовым кодом подтверждения (по умолчанию {CODE_FILE.name})",
    )
    parser.add_argument("--dry-run", action="store_true", help="печатать вместо отправки в Kafka")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    return asyncio.run(run(parse_args(argv)))


if __name__ == "__main__":
    sys.exit(main())

"""HW3. Схема сообщения и разбор текста: собственные имена существительные.

Сообщение в Kafka — одна JSON-строка на сообщение (UTF-8):

.. code-block:: json

    {"channel_id": 1050820672, "channel": "Название канала",
     "user_id": 123456, "username": "durov", "full_name": "Павел Дуров",
     "date": "2026-04-01T12:00:00+00:00", "ts": 1775390400000, "message_id": 42,
     "text": "Текст сообщения"}

``ts`` — время сообщения в миллисекундах с epoch: по нему считаются окна,
чтобы задержки доставки через Kafka не сдвигали срезы.

Формат плоский и не зависит от источника: и ``telethon``-продюсер, и
синтетический генератор пишут одинаковые записи, поэтому задачи Spark
Streaming не знают, откуда пришли данные.
"""

import json
import re
from datetime import datetime, timezone

# Слово на русском: только буквы алфавита, допускаем дефис внутри
# («Санкт-Петербург», «Ростов-на-Дону»).
RUS_WORD_RE = re.compile(r"[А-ЯЁа-яё]+(?:-[А-ЯЁа-яё]+)*")

# Гласные русского алфавита (для нормализации «удаляйте гласные и й в конце»).
VOWELS = "аеёиоуыэюяАЕЁИОУЫЭЮЯ"
TRAILING_DROP = VOWELS + "йЙ"

# Границы предложений: после них первое слово не считаем собственным именем
# (это обычное слово с заглавной буквы).
SENTENCE_END_CHARS = ".!?…\n\r\t"


def to_json(event: dict) -> str:
    """Сериализует событие в строку для Kafka."""
    return json.dumps(event, ensure_ascii=False, separators=(",", ":"))


def now_ms() -> int:
    """Текущее время в миллисекундах с epoch (поле ``ts`` события)."""
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def from_json(raw) -> dict | None:
    """Разбирает значение из Kafka (bytes/str) в событие; None для мусора."""
    if raw is None:
        return None
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(raw, str) or not raw:
        return None
    try:
        event = json.loads(raw)
    except json.JSONDecodeError:
        return None
    return event if isinstance(event, dict) else None


def display_user(event: dict) -> str:
    """Имя пользователя для вывода: @username, полное имя или id."""
    username = (event.get("username") or "").strip()
    if username:
        return username if username.startswith("@") else "@" + username
    full_name = (event.get("full_name") or "").strip()
    if full_name:
        return full_name
    user_id = event.get("user_id")
    return f"id{user_id}" if user_id is not None else "unknown"


def normalize_word(word: str, mode: str = "trailing") -> str:
    """Приводит слово к основе по правилу задания.

    * ``trailing`` (по умолчанию) — удаляем гласные и «й» в конце слова:
      «Москве» → «Москв», «Андрей» → «Андр», «Илья» → «Иль»;
    * ``all`` — удаляем все гласные и «й» («Москве» → «Мскв»);
    * ``none`` — оставляем слово как есть.

    Если от слова ничего не осталось (например, «Я»), возвращается исходное
    слово: пустые ключи бессмысленны в подсчёте.
    """
    if mode == "none":
        return word
    if mode == "all":
        stripped = "".join(ch for ch in word if ch not in VOWELS and ch not in "йЙ")
    elif mode == "trailing":
        stripped = word.rstrip(TRAILING_DROP)
    else:
        raise ValueError(f"неизвестный режим нормализации: {mode!r}")
    return stripped or word


def iter_words(text: str):
    """Идёт по словам текста и сообщает, открывает ли слово предложение."""
    first_in_sentence = True
    position = 0
    for match in RUS_WORD_RE.finditer(text):
        # Если между предыдущим словом и этим есть знак конца предложения,
        # слово считается первым в предложении.
        gap = text[position:match.start()]
        if position and any(ch in SENTENCE_END_CHARS for ch in gap):
            first_in_sentence = True
        yield match.group(0), first_in_sentence
        first_in_sentence = False
        position = match.end()


def extract_proper_nouns(
    text: str,
    stopwords=frozenset(),
    normalize: str = "trailing",
    skip_first_in_sentence: bool = True,
) -> list[str]:
    """Собственные имена существительные из текста (в нормализованном виде).

    «Собственное имя» по заданию — слово из букв русского алфавита с заглавной
    буквы. Первое слово предложения по умолчанию пропускается: в начале фразы
    с заглавной пишется любое слово.
    """
    if not text:
        return []
    nouns = []
    for word, first_in_sentence in iter_words(text):
        if not word[0].isupper():
            continue
        if first_in_sentence and skip_first_in_sentence:
            continue
        if word.lower() in stopwords:
            continue
        normalized = normalize_word(word, normalize)
        if normalized.lower() in stopwords:
            continue
        nouns.append(normalized)
    return nouns

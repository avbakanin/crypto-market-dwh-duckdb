"""Sending alerts with the standard library only: no package in Airflow's environment.

The Telegram provider is not in the image, and its client goes through httpx, which logs
every request URL at INFO; the bot token is part of that URL (/bot<token>/sendMessage).
Here the token is used only to build the request, and no error carries the URL.

Every text is also kept in OUTBOX, one JSON line each with its time and whether Telegram
took it: a bot cannot read back what it sent. `python -m signals.outbox` prints the new ones.

Test the channel from the scheduler or the DAG processor (both have the variables):

    docker compose exec -w /opt/project/dags airflow-scheduler python -m alerting.channels
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

TELEGRAM_API = "https://api.telegram.org"
# The DuckDB port shares the bot with the Snowflake original, and both DAGs are called
# crypto_pipeline: every message says which pipeline sent it.
MESSAGE_PREFIX = "[duckdb] "
# Telegram's limit is 4096 characters; leave room for how it counts some emoji.
MAX_TEXT = 4000
# A longer text goes as several messages split at line ends (the morning message with its
# market context reached 5,200 characters on 2026-12-04 and lost its end); beyond this
# many parts the last one is cut.
MAX_PARTS = 4
TIMEOUT_S = 10.0
PING_ATTEMPTS = 3
PING_PAUSE_S = 5.0
# An unreachable Telegram is retried (a timeout at 09:28 UTC on 2026-12-08 failed the run
# and its own alert); a refusal is not. A timeout after delivery may send a message twice:
# better than none.
SEND_PAUSES_S = (10.0, 30.0)  # attempts = pauses + 1

# Mounted into every container that sends (the scheduler, the DAG processor, project).
OUTBOX = Path(__file__).resolve().parents[2] / "data" / "telegram" / "outbox.jsonl"

Opener = Callable[..., Any]


class AlertDeliveryError(RuntimeError):
    """An alert did not reach its channel. The message never contains the secret."""


class Unreachable(AlertDeliveryError):
    """No answer from the channel: worth another attempt."""


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "")
    if not value:
        raise AlertDeliveryError(f"{name} is not set")
    return value


def truncate(text: str, limit: int = MAX_TEXT) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def split_text(text: str, limit: int = MAX_TEXT, max_parts: int = MAX_PARTS) -> list[str]:
    """Parts of at most `limit` characters, split after a line end; a single line longer
    than the limit is cut. The last allowed part takes the rest, cut to the limit."""
    parts: list[str] = []
    current = ""
    for line in text.splitlines(keepends=True):
        if current and len(current) + len(line) > limit:
            parts.append(current)
            current = ""
        current += line
    parts.append(current)
    if len(parts) > max_parts:
        parts = parts[: max_parts - 1] + ["".join(parts[max_parts - 1 :])]
    return [truncate(part.rstrip("\n"), limit) for part in parts]


def record(text: str, error: str | None = None) -> None:
    """Append a sent (or refused) text to OUTBOX. Never raises: the message matters more
    than its copy. The errors of this module carry no secret, so they can be kept."""
    entry = {
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
        "delivered": error is None,
        "error": error,
        "text": text,
    }
    try:
        OUTBOX.parent.mkdir(parents=True, exist_ok=True)
        with OUTBOX.open("ab") as out:
            out.write((json.dumps(entry, ensure_ascii=False) + "\n").encode())
    except (OSError, ValueError) as failure:
        print(f"WARNING: the message is not in the outbox: {type(failure).__name__}")


def send_telegram(
    text: str,
    env: Mapping[str, str] = os.environ,
    urlopen: Opener = urllib.request.urlopen,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Deliver the text (_deliver) and keep it in OUTBOX, delivered or not."""
    try:
        _deliver(text, env, urlopen, sleep)
    except AlertDeliveryError as error:
        record(text, str(error))
        raise
    record(text)


def _deliver(
    text: str, env: Mapping[str, str], urlopen: Opener, sleep: Callable[[float], None]
) -> None:
    """Send plain text after MESSAGE_PREFIX (no parse mode: underscores in test names would
    break Markdown); a text over Telegram's limit goes as several messages, each with the
    prefix, in order (split_text). A part Telegram does not answer is sent again after
    each of SEND_PAUSES_S."""
    token = _required(env, "TELEGRAM_BOT_TOKEN")
    chat_id = _required(env, "TELEGRAM_CHAT_ID")
    api = env.get("TELEGRAM_API_URL") or TELEGRAM_API
    for part in split_text(text, MAX_TEXT - len(MESSAGE_PREFIX)):
        for pause in (*SEND_PAUSES_S, None):
            try:
                _send(MESSAGE_PREFIX + part, token, chat_id, api, urlopen)
                break
            except Unreachable:
                if pause is None:
                    raise
                sleep(pause)


def _send(message: str, token: str, chat_id: str, api: str, urlopen: Opener) -> None:
    body = {"chat_id": chat_id, "text": message, "disable_web_page_preview": True}
    request = urllib.request.Request(
        f"{api}/bot{token}/sendMessage",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=TIMEOUT_S) as response:
            reply = json.load(response)
    except urllib.error.HTTPError as error:
        # The body of a refusal names the reason ("chat not found"), never the token.
        try:
            description = json.load(error).get("description", "")
        except (ValueError, AttributeError, OSError):
            description = ""
        reason = f"HTTP {error.code} {description}".strip().replace(token, "***")
        raise AlertDeliveryError(f"Telegram refused the message: {reason}") from None
    except (OSError, ValueError) as error:
        # URLError is an OSError; its reason names the host at most, but stay safe.
        detail = f"{type(error).__name__}: {error}".replace(token, "***")
        raise Unreachable(f"Telegram is unreachable: {detail}") from None
    if not reply.get("ok"):
        raise AlertDeliveryError("Telegram did not accept the message")


def ping(
    url: str,
    urlopen: Opener = urllib.request.urlopen,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """GET the watchdog URL, a few attempts apart: a missed ping is a false alarm later."""
    for attempt in range(1, PING_ATTEMPTS + 1):
        try:
            with urlopen(url, timeout=TIMEOUT_S):
                return
        except (OSError, ValueError) as error:
            if attempt == PING_ATTEMPTS:
                raise AlertDeliveryError(
                    f"heartbeat ping failed {PING_ATTEMPTS} times: {type(error).__name__}"
                ) from None
            sleep(PING_PAUSE_S)


def main(argv: list[str] | None = None) -> int:
    words = argv if argv is not None else sys.argv[1:]
    text = " ".join(words) or "Test alert from crypto-market-dwh-duckdb"
    try:
        send_telegram(text)
    except AlertDeliveryError as error:
        print(f"ERROR: {error}")
        return 1
    print("OK: message sent")
    return 0


if __name__ == "__main__":
    sys.exit(main())

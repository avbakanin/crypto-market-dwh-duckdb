"""The dashboard's language: English (the text in the code) or Russian (the tables below).

t(text) takes the English text as the key, so the page reads as before and a missing
translation shows the English instead of breaking the page. Templates keep their
{placeholders}: translate first, then format. tests/test_dashboard_i18n.py checks that
every text of the page has its Russian and that the placeholders match.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import streamlit as st

LANGUAGES = {"en": "EN", "ru": "RU"}
KEY = "lang"  # the switch's widget key and the URL query parameter
# Texts asked for in Russian and not found, for the tests (the page shows the English).
MISSED: set[str] = set()


def init() -> None:
    """The first run of a session takes the language from the URL (?lang=ru)."""
    if KEY not in st.session_state:
        wanted = st.query_params.get(KEY, "en")
        st.session_state[KEY] = wanted if wanted in LANGUAGES else "en"


def remember() -> None:
    """Keep the choice in the URL, so a reload or a bookmark opens the same language."""
    st.query_params[KEY] = st.session_state[KEY]


def language() -> str:
    return st.session_state.get(KEY, "en")


def t(text: str) -> str:
    return translate(text, language())


def translator() -> Callable[[str], str]:
    """t with the language of this run fixed: for a widget's format_func, which Streamlit
    may call again outside the script run (AppTest does), where the session is unknown."""
    lang = language()
    return lambda text: translate(text, lang)


def translate(text: str, lang: str) -> str:
    if lang == "en":
        return text
    found = RU.get(text)
    if found is None:
        MISSED.add(text)
        return text
    return found


def column(name: str, lang: str = "ru") -> str:
    """A table column's header: a mart's column name made readable."""
    if lang == "en":
        return COLUMNS_EN.get(name, name)
    found = COLUMNS_RU.get(name)
    if found is None:
        MISSED.add(name)
        return name
    return found


def value(text: object) -> object:
    """A code from the data (a funnel stage, a side, a status): translated when known, else
    as it is. "history 2020-01-01..2025-06-30" translates its first word."""
    if not isinstance(text, str):
        return text
    found = VALUES_RU.get(text)
    if found is not None:
        return found
    head, _, rest = text.partition(" ")
    if rest[:1].isdigit() and head in VALUES_RU:
        return f"{VALUES_RU[head]} {rest}"
    return text


RU: dict[str, str] = {
    # --- page, header ----------------------------------------------------------------------
    "Crypto market signals": "Сигналы крипторынка",
    "unknown": "неизвестно",
    "Binance USD-M perpetuals, the top-100 by turnover: a forward paper test of frozen "
    "models, rule candidates from the hypothesis engine, their monitoring and the data "
    "quality behind them. Pumps and Profile: the first study, 23 liquid coins hour by hour.": (
        "Бессрочные фьючерсы Binance USD-M, топ-100 по обороту: forward paper-тест "
        "замороженных моделей, кандидаты-правила от движка гипотез, их мониторинг и качество "
        "данных под ними. Пампы и Профиль — первое исследование: 23 ликвидные монеты по часам."
    ),
    "Data as of **{as_of}** (end of the last hourly candle) · exported {exported} · "
    "export `{export_id}`": (
        "Данные на **{as_of}** (конец последней часовой свечи) · выгружено {exported} · "
        "выгрузка `{export_id}`"
    ),
    "The export is {hours:.0f} hours old; the pipeline exports every 3 hours. "
    "Check the crypto_pipeline DAG.": (
        "Выгрузке {hours:.0f} ч; конвейер выгружает каждые 3 часа. Проверь DAG crypto_pipeline."
    ),
    "Cannot read the newest export: {error}": "Не удалось прочитать последнюю выгрузку: {error}",
    "Cannot load the newest export: {error}": "Не удалось загрузить последнюю выгрузку: {error}",
    "No complete export in {directory} yet: the pipeline writes one after each successful "
    "run (task export_marts).": (
        "В {directory} пока нет полной выгрузки: конвейер пишет её после каждого успешного "
        "прогона (задача export_marts)."
    ),
    "Pumps": "Пампы",
    "Profile ±24 h": "Профиль ±24 ч",
    "Data quality": "Качество данных",
    "Signals (paper test)": "Сигналы (paper-тест)",
    "Candidates": "Кандидаты",
    "Monitor": "Мониторинг",
    "Events": "События",
    # --- shared ----------------------------------------------------------------------------
    "Scope": "Охват",
    "All events": "Все события",
    "Single coin": "Одна монета",
    "Market move (2+ coins)": "Движение рынка (2+ монеты)",
    "Hour": "Час",
    "Coin": "Монета",
    "Event": "Событие",
    "Group": "Группа",
    "Date": "Дата",
    "Series": "Ряд",
    "%": "%",
    "x": "×",
    "bp": "б.п.",
    # --- pumps -----------------------------------------------------------------------------
    "No pump events in this export.": "В этой выгрузке нет пампов.",
    "Symbols (all when empty)": "Монеты (пусто — все)",
    "Event dates (UTC)": "Даты событий (UTC)",
    "Minimum rise in the hour, %": "Минимальный рост за час, %",
    "Leave out events whose window overlaps the previous one of the coin": (
        "Исключить события, чьё окно пересекается с предыдущим событием монеты"
    ),
    "Another event of the same coin less than 48 hours earlier.": (
        "Другое событие той же монеты меньше чем за 48 часов до этого."
    ),
    "Days with events": "Дней с событиями",
    "Coins": "Монет",
    "Single coin / market": "Одна монета / рынок",
    "Median rise": "Медианный рост",
    "Coins that rise in the same hour are one market move: days, not events, are the "
    "independent observations.": (
        "Монеты, выросшие в один час, — одно движение рынка: независимые наблюдения — дни, "
        "а не события."
    ),
    "No events match the filters.": "Под фильтры не подходит ни одно событие.",
    "Rise in the hour, %": "Рост за час, %",
    "Rise, %": "Рост, %",
    "Coins rising that hour": "Монет росло в этот час",
    "Hour (UTC)": "Час (UTC)",
    "Coins that hour": "Монет в этот час",
    "Rise 1 h, %": "Рост 1 ч, %",
    "Rise 4 h, %": "Рост 4 ч, %",
    "Price 24 h before, %": "Цена за 24 ч до, %",
    "Price 24 h after, %": "Цена через 24 ч, %",
    "Volume before, ×": "Объём до, ×",
    "Volume in the hour, ×": "Объём в этот час, ×",
    "Volume after, ×": "Объём после, ×",
    "OI before, %": "OI до, %",
    "OI after, %": "OI после, %",
    "Funding before, bp/8 h": "Фандинг до, б.п./8 ч",
    "Hours ≥ 5 %": "Часов ≥ 5 %",
    "Overlaps": "Пересекается",
    "–: the window has no data there. Open interest starts on 2026-10-22, and events at the "
    "edges of the history lack a full 24 hours before or after.": (
        "–: в окне нет данных. Открытый интерес начинается 2026-10-22, а у событий на краях "
        "истории нет полных 24 часов до или после."
    ),
    "One event, hour by hour": "Одно событие по часам",
    "Hours from the pump hour": "Часов от часа пампа",
    "Price vs start, %": "Цена к старту, %",
    "Volume vs 7-day baseline, ×": "Объём к базе за 7 дней, ×",
    # --- profile ---------------------------------------------------------------------------
    "No profile in this export.": "В этой выгрузке нет профиля.",
    "Metric": "Метрика",
    "No values for this metric in this scope.": "Для этой метрики в этом охвате нет значений.",
    "**{events} pump events** against {controls} ordinary hours of the same coins at the "
    "pump hour; fewer at the edges of the history.": (
        "**{events} пампов** против {controls} обычных часов тех же монет в час пампа; "
        "на краях истории меньше."
    ),
    "Event median, {unit}": "Медиана событий, {unit}",
    "25th pct": "25-й перц.",
    "75th pct": "75-й перц.",
    "Ordinary hours, {unit}": "Обычные часы, {unit}",
    "Median excess": "Медианное превышение",
    "Median excess: the median over events of (event value − the median of its own ordinary "
    "hours). Hour 0 is the pump hour; values are at the end of each hour.": (
        "Медианное превышение: медиана по событиям от (значение события − медиана его "
        "собственных обычных часов). Час 0 — час пампа; значения на конец каждого часа."
    ),
    "Pump events (median)": "Пампы (медиана)",
    "Ordinary hours (median)": "Обычные часы (медиана)",
    "Event median": "Медиана событий",
    "Ordinary hours": "Обычные часы",
    "Band: the middle half of the events (25th to 75th percentile).": (
        "Полоса: средняя половина событий (от 25-го до 75-го перцентиля)."
    ),
    # Metrics (dashboard/data.py METRICS)
    "Price vs start": "Цена к старту",
    "Close against the close of hour -1, the start of the event.": (
        "Закрытие против закрытия часа -1, начала события."
    ),
    "Price after the pump hour": "Цена после часа пампа",
    "Close against the close of hour 0: what buying at the end of the pump hour saw.": (
        "Закрытие против закрытия часа 0: что видел тот, кто купил в конце часа пампа."
    ),
    "Volume vs 7-day baseline": "Объём к базе за 7 дней",
    "Quote volume of the hour over the 7 days before.": (
        "Объём часа в котируемой валюте к 7 дням перед ним."
    ),
    "Taker buy share": "Доля покупок тейкеров",
    "Share of the hour's volume bought by takers (about 50 %).": (
        "Доля объёма часа, купленная тейкерами (около 50 %)."
    ),
    "Funding premium": "Премия фандинга",
    "Funding per 8 h minus the contract's interest rate; below zero shorts pay longs.": (
        "Фандинг за 8 ч минус процентная ставка контракта; ниже нуля шорты платят лонгам."
    ),
    "Open interest vs start": "Открытый интерес к старту",
    "Open interest in coins against hour -1 (~30 days).": (
        "Открытый интерес в монетах против часа -1 (~30 дней)."
    ),
    "Top traders' long/short (positions) vs start": "Лонг/шорт топ-трейдеров (позиции) к старту",
    "Long/short ratio of the top traders' positions against hour -1 (~30 days).": (
        "Отношение лонг/шорт позиций топ-трейдеров против часа -1 (~30 дней)."
    ),
    "Top traders' long/short (accounts) vs start": "Лонг/шорт топ-трейдеров (аккаунты) к старту",
    "Long/short ratio of the top traders' accounts against hour -1 (~30 days).": (
        "Отношение лонг/шорт аккаунтов топ-трейдеров против часа -1 (~30 дней)."
    ),
    "All accounts' long/short vs start": "Лонг/шорт всех аккаунтов к старту",
    "Long/short ratio of all accounts against hour -1 (~30 days).": (
        "Отношение лонг/шорт всех аккаунтов против часа -1 (~30 дней)."
    ),
    "No description yet.": "Описания пока нет.",
    # Notes (app.py NOTES, RATIO_NOTE)
    "**The move is the pump hour itself**, after a quiet run-up: the price is about 1.6 % "
    "higher over the 6 hours before the start than ordinary hours would give. See *Price "
    "after the pump hour* for what follows.": (
        "**Движение — это сам час пампа**, после тихого разгона: за 6 часов до старта цена "
        "примерно на 1,6 % выше, чем дали бы обычные часы. Что дальше — см. *Цена после часа "
        "пампа*."
    ),
    "**No follow-through.** Measured from the close of the pump hour, the median barely "
    "moves over 24 hours and is up about as often as ordinary hours are. Buying at the end "
    "of the pump hour has no edge even before costs.": (
        "**Продолжения нет.** От закрытия часа пампа медиана за 24 часа почти не двигается и "
        "растёт примерно так же часто, как в обычные часы. Покупка в конце часа пампа не даёт "
        "преимущества даже без учёта издержек."
    ),
    "**The footprint before the pump.** Volume runs above its 7-day baseline for the three "
    "hours before the pump, while ordinary hours sit below it. As a predictor it is weak: a "
    "pump follows 0.13 % of hours, so almost every volume spike is a false alarm.": (
        "**След перед пампом.** Три часа до пампа объём выше своей базы за 7 дней, а в обычные "
        "часы — ниже. Как предиктор слаб: памп следует за 0,13 % часов, так что почти каждый "
        "всплеск объёма — ложная тревога."
    ),
    "Aggressive buying shows in the pump hour only; before it the taker share stays within "
    "the range of ordinary hours.": (
        "Агрессивные покупки видны только в час пампа; до него доля тейкеров в пределах "
        "обычных часов."
    ),
    "**No short squeeze in funding.** The premium is below zero before most pumps, but just "
    "as often in ordinary hours: shorts paying longs is the norm, not a setup.": (
        "**Шорт-сквиза в фандинге нет.** Премия ниже нуля перед большинством пампов, но так же "
        "часто и в обычные часы: шорты платят лонгам — норма, а не сетап."
    ),
    "About 30 days of open-interest history: too few events for a conclusion.": (
        "Истории открытого интереса около 30 дней: слишком мало событий для вывода."
    ),
    "**A hypothesis, not a finding.** Before the pumps of November 2026 the top traders' "
    "long/short position ratio was about 8 % higher 24 hours earlier than at the start, "
    "while ordinary hours stayed flat: they leaned short into the rise. The events with "
    "long/short history (since 2026-10-23) are 28 on 6 days, mostly three market rallies: a "
    "few observations, not dozens.": (
        "**Гипотеза, а не вывод.** Перед пампами ноября 2026 отношение лонг/шорт позиций "
        "топ-трейдеров за 24 часа до старта было примерно на 8 % выше, чем на старте, а в "
        "обычные часы не менялось: они смещались в шорт на росте. Событий с историей лонг/шорт "
        "(с 2026-10-23) — 28 за 6 дней, в основном три ралли рынка: единицы наблюдений, а не "
        "десятки."
    ),
    # --- data quality ----------------------------------------------------------------------
    "No dbt build in the DQ log of this export.": "В DQ-журнале этой выгрузки нет сборки dbt.",
    "Newest dbt build: **{moment}**": "Последняя сборка dbt: **{moment}**",
    "Checks": "Проверки",
    "✅ Passed": "✅ Прошли",
    "⚠️ Warnings": "⚠️ Предупреждения",
    "❌ Failed": "❌ Упали",
    "Stop checks protect the marts: one failing stops the pipeline before the export. Warn "
    "checks describe the source (gaps Binance never filled, outliers) and are kept as "
    "findings in the warehouse's dq schema.": (
        "Стоп-проверки защищают витрины: одна упавшая останавливает конвейер до выгрузки. "
        "Warn-проверки описывают источник (пропуски, которые Binance так и не заполнил, "
        "выбросы) и хранятся как находки в схеме dq хранилища."
    ),
    "Coverage": "Покрытие",
    "This export predates the coverage table (dq_data_coverage).": (
        "Эта выгрузка старше таблицы покрытия (dq_data_coverage)."
    ),
    "Dataset": "Датасет",
    "Rows": "Строк",
    "Symbols": "Монет",
    "From (UTC)": "С (UTC)",
    "To (UTC)": "По (UTC)",
    "Newest batch": "Последний батч",
    "Hours before the export": "Часов до выгрузки",
    "✅ pass": "✅ пройдена",
    "⚠️ warn": "⚠️ предупреждение",
    "❌ fail": "❌ провал",
    "❌ error": "❌ ошибка",
    "⏭️ skipped": "⏭️ пропущена",
    "Checks that need a look": "Проверки, на которые стоит взглянуть",
    "All checks pass": "Все проверки проходят",
    "Check": "Проверка",
    "Status": "Статус",
    "Rows found": "Найдено строк",
    "Severity": "Уровень",
    "Model": "Модель",
    "Findings table": "Таблица находок",
    "Type": "Тип",
    "Logged (UTC)": "Записано (UTC)",
    "In newest build": "В последней сборке",
    "All {count} checks, latest result of each": "Все {count} проверок, последний результат каждой",
    "Warn findings over time": "Находки warn-проверок во времени",
    "No warn check has found anything so far.": "Пока ни одна warn-проверка ничего не нашла.",
    "dbt build, UTC": "Сборка dbt, UTC",
    "Build": "Сборка",
    # --- forward test ----------------------------------------------------------------------
    "Forward test of the signal versions registered on 2026-11-28 (docs/forward_test.md): "
    "decided at 00:07 UTC from the closed day, entered at 01:00 UTC, logged before the entry "
    "in a chained, append-only log. A paper test until a version runs 183 days with 100 "
    "closed trades and a 95 % interval above 0: not a confirmed signal.": (
        "Forward-тест версий сигналов, зарегистрированных 2026-11-28 (docs/forward_test.md): "
        "решение в 00:07 UTC по закрытому дню, вход в 01:00 UTC, запись до входа в "
        "цепочечный журнал только на дописывание. Paper-тест, пока версия не проработает "
        "183 дня со 100 закрытыми сделками и 95 % интервалом выше 0: не подтверждённый сигнал."
    ),
    "This export has no forward-test tables yet.": "В этой выгрузке ещё нет таблиц forward-теста.",
    "Results per version": "Результаты по версиям",
    "Decisions": "Решения",
    "Nothing logged yet: the first decision day is 2026-11-29.": (
        "Записей пока нет: первый день решений — 2026-11-29."
    ),
    # --- hypothesis engine -----------------------------------------------------------------
    "Hypothesis engine (docs/hypothesis_engine.md): simple rules through gates 1-5 on the "
    "history, weekly; survivors are followed as CANDIDATES in a paper record (entries logged "
    "before 01:00 UTC, chained). Gate 6 needs 60 trade days (decision days with closed "
    "entries), 183 days and P(edge > 0) >= 0.95 on the prior and on the forward record "
    "alone; a rule becomes a signal only by the owner's confirmation.": (
        "Движок гипотез (docs/hypothesis_engine.md): простые правила проходят гейты 1-5 на "
        "истории, раз в неделю; выжившие ведутся как КАНДИДАТЫ в paper-журнале (входы "
        "записываются до 01:00 UTC, цепочкой). Гейту 6 нужны 60 торговых дней (дни решений с "
        "закрытыми входами), 183 дня и P(edge > 0) >= 0.95 с априорной оценкой и по одному "
        "forward-журналу; сигналом правило становится только после подтверждения владельца."
    ),
    "This export has no hypothesis-engine tables yet.": (
        "В этой выгрузке ещё нет таблиц движка гипотез."
    ),
    "Funnel": "Воронка",
    "Calibration of the quoted hit probability": "Калибровка заявленной вероятности успеха",
    "No closed entry yet: the first outcomes come a horizon after the first entry.": (
        "Закрытых входов пока нет: первые исходы — через горизонт после первого входа."
    ),
    "Entries": "Входы",
    # --- monitor ---------------------------------------------------------------------------
    "Monitoring of the paper test and the candidates (signals/monitor.py), each morning: "
    "realized net against the prediction (the model's score; the expected net logged with a "
    "candidate's entry), drift of the decision days against the history the estimate comes "
    "from, outcomes late more than 4 days after their exit, missed days. Alerts go to "
    "Telegram when they appear and when they clear.": (
        "Мониторинг paper-теста и кандидатов (signals/monitor.py), каждое утро: фактический "
        "net против прогноза (оценка модели; ожидаемый net, записанный со входом кандидата), "
        "дрейф дней решений относительно истории, из которой взята оценка, исходы, опоздавшие "
        "больше чем на 4 дня после выхода, пропущенные дни. Алерты уходят в Telegram при "
        "появлении и при снятии."
    ),
    "This export has no monitor tables yet.": "В этой выгрузке ещё нет таблиц мониторинга.",
    "The monitor has not run yet: it runs with the morning message.": (
        "Мониторинг ещё не запускался: он идёт вместе с утренним сообщением."
    ),
    "Alerts": "Алерты",
    "No alert in force.": "Действующих алертов нет.",
    "Calibration, lag and missed days": "Калибровка, задержка и пропущенные дни",
    "Drift of the decision days": "Дрейф дней решений",
    "Alert: at least 20 decision days, a reference of at least 100 days, and 15 % of the days "
    "outside its p1-p99 (2 % expected). PSI and KS are shown only: few days make them large "
    "without drift.": (
        "Алерт: не меньше 20 дней решений, эталон не меньше 100 дней и 15 % дней вне его "
        "p1-p99 (ожидается 2 %). PSI и KS только показываются: на малом числе дней они велики "
        "и без дрейфа."
    ),
    # --- events ----------------------------------------------------------------------------
    "all events": "все события",
    "2y yield up ≥5 bp": "доходность 2y выросла ≥5 б.п.",
    "2y yield down ≥5 bp": "доходность 2y упала ≥5 б.п.",
    "2y yield flat": "доходность 2y без изменений",
    "hike": "повышение",
    "cut": "снижение",
    "hold": "без изменений",
    "quarterly": "квартальная",
    "monthly": "месячная",
    "2y yield move": "движение доходности 2y",
    "rate decision": "решение по ставке",
    "quarterly / monthly": "квартальная / месячная",
    "FOMC rate decision": "Решение FOMC по ставке",
    "US CPI": "Инфляция США (CPI)",
    "US payrolls (NFP)": "Занятость США (NFP)",
    "Deribit option expiry": "Экспирация опционов Deribit",
    "US macro events (FOMC, CPI, NFP) and Deribit option expiries since 2020 with what "
    "followed them (docs/events.md). Size of the move against the same hours of 30 ordinary "
    "weekdays before each event; direction with the median's 95 % interval (from 10 "
    "events); survival of a 10x position over 24 hours. Surprise = the 2-year yield's move "
    "over the release day (no consensus forecast is free). Context, not a signal: few "
    "events, and the windows of an 08:30 release open 30 minutes before it.": (
        "Макрособытия США (FOMC, CPI, NFP) и экспирации опционов Deribit с 2020 года и что "
        "было после них (docs/events.md). Размер движения — против тех же часов 30 обычных "
        "будней перед каждым событием; направление — с 95 % интервалом медианы (от 10 "
        "событий); выживание позиции 10x за 24 часа. Сюрприз = движение доходности 2-летних "
        "облигаций за день релиза (бесплатного консенсус-прогноза нет). Контекст, а не "
        "сигнал: событий мало, а окна релиза в 08:30 открываются за 30 минут до него."
    ),
    "This export has no event tables yet.": "В этой выгрузке ещё нет таблиц событий.",
    "Next 45 days": "Ближайшие 45 дней",
    "Contract": "Контракт",
    "Split by": "Разбивка",
    "What usually happened": "Что обычно происходило",
    "History": "История",
    "Hours from the event's hour": "Часов от часа события",
    "Median price vs the event hour's open, %": "Медианная цена к открытию часа события, %",
    "Detail": "Детали",
    "Outcome": "Исход",
    "2y yield, bp": "Δ2y, б.п.",
    "Move 4 h vs normal": "Ход 4 ч к норме",
    "|Move| 4 h": "|Ход| 4 ч",
    "|Move| 4 h, normal": "|Ход| 4 ч, норма",
    "Move 24 h vs normal": "Ход 24 ч к норме",
    "Up after 24 h": "Рост через 24 ч",
    "Return 24 h": "Доходность 24 ч",
    "Return 24 h, 95 % low": "Доходность 24 ч, 95 % низ",
    "Return 24 h, 95 % high": "Доходность 24 ч, 95 % верх",
    "Return 24 h before": "Доходность за 24 ч до",
    "Long 10x survived": "Лонг 10x выжил",
    "Long 10x survived, normal": "Лонг 10x выжил, норма",
    "Short 10x survived": "Шорт 10x выжил",
    "Short 10x survived, normal": "Шорт 10x выжил, норма",
    "24 h before": "24 ч до",
    "1 h": "1 ч",
    "72 h": "72 ч",
    "Range 24 h": "Диапазон 24 ч",
    # --- BTC -------------------------------------------------------------------------------
    "Daily (decision 00:07 UTC)": "Дневной (решение 00:07 UTC)",
    "Intraday (every 3 hours)": "Внутридневной (каждые 3 часа)",
    "1 day": "1 день",
    "3 days": "3 дня",
    "7 days": "7 дней",
    "14 days": "14 дней",
    "4 hours": "4 часа",
    "12 hours": "12 часов",
    "24 hours": "24 часа",
    "BTCUSDT perpetual alone, ten years of hourly history (Bitstamp 2015, Binance spot 2017, "
    "the perpetual from 2020, spliced: docs/btc_track.md). Outcomes are net of 14 bps and of "
    "funding (from 2020), entry at the open of the hour after the decision. Context, not a "
    "signal: the quintiles are of the whole history, neighbouring outcomes overlap, and with "
    "~40 features some quintile always looks good by chance.": (
        "Только бессрочный BTCUSDT, десять лет часовой истории (Bitstamp 2015, спот Binance "
        "2017, бессрочный с 2020, склеено: docs/btc_track.md). Исходы — за вычетом 14 б.п. и "
        "фандинга (с 2020), вход по открытию часа после решения. Контекст, а не сигнал: "
        "квинтили — по всей истории, соседние исходы перекрываются, а при ~40 признаках "
        "какой-то квинтиль всегда случайно выглядит хорошо."
    ),
    "This export has no BTC tables yet.": "В этой выгрузке ещё нет таблиц BTC.",
    "No BTC decision yet.": "Решений по BTC пока нет.",
    "Close of {moment}": "Закрытие {moment}",
    "24 h": "24 ч",
    "7 d": "7 д",
    "30 d": "30 д",
    "from 365 d high": "от максимума 365 д",
    "funding 7 d": "фандинг 7 д",
    "vol 30 d, a year": "волатильность 30 д, годовая",
    "Decision": "Решение",
    "Hold": "Удержание",
    "History in this situation": "История в такой ситуации",
    "Every decision since 2015 ({n:,.0f}): always long **{mean_long:+.2%}** (wins "
    "{hit_long:.0%}), always short **{mean_short:+.2%}**; the worst 10 % of longs went "
    "{mae_long_p10:.1%} against, of shorts {mae_short_p10:.1%}. Below, per feature, the "
    "decisions in the quintile it is in now.": (
        "Все решения с 2015 года ({n:,.0f}): всегда лонг **{mean_long:+.2%}** (в плюсе "
        "{hit_long:.0%}), всегда шорт **{mean_short:+.2%}**; худшие 10 % лонгов уходили против "
        "на {mae_long_p10:.1%}, шортов — на {mae_short_p10:.1%}. Ниже по каждому признаку — "
        "решения в том квинтиле, где он сейчас."
    ),
    "feature": "признак",
    "now": "сейчас",
    "lev_*_p10: the highest isolated leverage that 90 % of those positions survived (1 % "
    "maintenance). vs_always_long: mean long minus the always-long mean over the decisions "
    "that have the feature (the perpetual's features start in 2020).": (
        "Плечо p10: наибольшее изолированное плечо, которое пережили 90 % этих позиций (1 % "
        "поддерживающей маржи). К «всегда лонг»: средний лонг минус средний «всегда лонг» по "
        "решениям, где признак есть (признаки бессрочного контракта начинаются в 2020)."
    ),
    "Leverage that survived": "Плечо, которое выжило",
    "leverage": "плечо",
    "Seasonality": "Сезонность",
    "Group by": "Группировка",
    "Rules": "Правила",
    "No BTC rule has passed its gates: btc_v1 has no survivor, btc_v2 was not registered for "
    "lack of power; btc_v3 (BTCUSDT liquidations) is judged on forward data only and shows in "
    "the BTC Telegram message (docs/btc_track.md).": (
        "Ни одно правило BTC не прошло гейты: у btc_v1 выживших нет, btc_v2 не зарегистрирован "
        "из-за нехватки мощности; btc_v3 (ликвидации BTCUSDT) проверяется только на будущих "
        "данных и виден в сообщении BTC в Telegram (docs/btc_track.md)."
    ),
    "Expected volatility and leverage": "Ожидаемая волатильность и плечо",
    "Decision {moment}. Sigma: the forecast standard deviation of the hold's return (HAR / "
    "EWMA on hourly realized variance, fit 2016-2025H1); with events: FOMC and CPI inside "
    "the hold add their measured extra variance. Leverage: the highest isolated leverage (1 % "
    "maintenance) whose liquidation the adverse move of 90 / 95 / 99 % of positions did not "
    "reach; out of sample (2022-2025H1) 89-94 / 93-97 / 98.5-100 % survived. Context, not a "
    "signal.": (
        "Решение {moment}. Сигма: прогноз стандартного отклонения доходности за удержание "
        "(HAR / EWMA по часовой реализованной дисперсии, обучение 2016-2025H1); с событиями: "
        "FOMC и CPI внутри удержания добавляют измеренную дополнительную дисперсию. Плечо: "
        "наибольшее изолированное плечо (1 % поддерживающей маржи), до ликвидации которого не "
        "дошло неблагоприятное движение 90 / 95 / 99 % позиций; вне выборки (2022-2025H1) "
        "выжили 89-94 / 93-97 / 98,5-100 %. Контекст, а не сигнал."
    ),
    "4 h": "4 ч",
    "12 h": "12 ч",
    "3 d": "3 д",
    "14 d": "14 д",
    "close": "закрытие",
    "USD (log)": "USD (лог.)",
    "Mean net long, %": "Средний net лонга, %",
    "Wins": "В плюсе",
    "hour (UTC) of the decision, next 4 h": "час решения (UTC), следующие 4 ч",
    "weekday of the decision, next day": "день недели решения, следующий день",
    "month, next day": "месяц, следующий день",
    "year of the halving cycle, next day": "год цикла халвинга, следующий день",
    # BTC features (dashboard/data.py BTC_DAILY_FEATURES, BTC_3H_FEATURES)
    "return 1 d": "доходность 1 д",
    "return 7 d": "доходность 7 д",
    "return 30 d": "доходность 30 д",
    "return 90 d": "доходность 90 д",
    "return 365 d": "доходность 365 д",
    "close vs SMA 50": "закрытие к SMA 50",
    "close vs SMA 200": "закрытие к SMA 200",
    "SMA 50 vs SMA 200": "SMA 50 к SMA 200",
    "realized vol 7 d (daily)": "реализованная волатильность 7 д (по дням)",
    "realized vol 30 d (daily)": "реализованная волатильность 30 д (по дням)",
    "vol 7 d / 90 d": "волатильность 7 д / 90 д",
    "drawdown from 365 d high": "просадка от максимума 365 д",
    "rise from 365 d low": "рост от минимума 365 д",
    "position in 30 d range": "положение в диапазоне 30 д",
    "days since halving": "дней после халвинга",
    "funding 1 d": "фандинг 1 д",
    "funding z 30 d": "фандинг z 30 д",
    "open interest 1 d": "открытый интерес 1 д",
    "open interest 7 d": "открытый интерес 7 д",
    "accounts long/short": "лонг/шорт аккаунтов",
    "accounts long/short 7 d": "лонг/шорт аккаунтов 7 д",
    "top traders long/short": "лонг/шорт топ-трейдеров",
    "taker buy share 1 d": "доля покупок тейкеров 1 д",
    "taker buy share 7 d": "доля покупок тейкеров 7 д",
    "turnover z 30 d": "оборот z 30 д",
    "alts above SMA 20": "альты выше SMA 20",
    "alts median return 7 d": "медианная доходность альтов 7 д",
    "perp premium 1 d": "премия бессрочного 1 д",
    "perp premium 7 d": "премия бессрочного 7 д",
    "spot share of volume 7 d": "доля спота в объёме 7 д",
    "DVOL": "DVOL",
    "DVOL 7 d": "DVOL 7 д",
    "stablecoins 30 d": "стейблкоины 30 д",
    "VIX": "VIX",
    "VIX 7 d": "VIX 7 д",
    "S&P 500 30 d": "S&P 500 30 д",
    "10y yield 30 d": "доходность 10y 30 д",
    "return 1 h": "доходность 1 ч",
    "return 3 h": "доходность 3 ч",
    "return 6 h": "доходность 6 ч",
    "return 12 h": "доходность 12 ч",
    "return 24 h": "доходность 24 ч",
    "return 72 h": "доходность 72 ч",
    "realized vol 24 h": "реализованная волатильность 24 ч",
    "vol 24 h / 30 d": "волатильность 24 ч / 30 д",
    "close vs SMA 24 h": "закрытие к SMA 24 ч",
    "close vs SMA 7 d": "закрытие к SMA 7 д",
    "position in 24 h range": "положение в диапазоне 24 ч",
    "perp premium 1 h": "премия бессрочного 1 ч",
    "perp premium 24 h": "премия бессрочного 24 ч",
    "taker buy share 3 h": "доля покупок тейкеров 3 ч",
    "taker buy share 24 h": "доля покупок тейкеров 24 ч",
    "volume 3 h vs 30 d": "объём 3 ч к 30 д",
    "open interest 3 h": "открытый интерес 3 ч",
    "open interest 24 h": "открытый интерес 24 ч",
    "last funding rate": "последняя ставка фандинга",
}

# Russian headers of the mart columns the page's tables show.
COLUMNS_RU: dict[str, str] = {
    # forward test
    "version": "версия",
    "days_running": "дней идёт",
    "days_logged": "дней записано",
    "days_missed": "дней пропущено",
    "trades": "сделок",
    "open_trades": "открытых",
    "closed_trades": "закрытых",
    "stopped_trades": "по стопу",
    "hit_rate": "доля в плюсе",
    "mean_net": "средний net",
    "ci_low": "ДИ низ",
    "ci_high": "ДИ верх",
    "mean_excess": "среднее превышение",
    "survive_3x_share": "выжило при 3x",
    "worst_net": "худший net",
    "criteria_met": "критерии выполнены",
    "decision_date": "дата решения",
    "status": "статус",
    "reason": "причина",
    "symbol": "монета",
    "side": "сторона",
    "hedge_symbol": "хедж",
    "hedge_side": "сторона хеджа",
    "hedge_ratio": "доля хеджа",
    "stop_loss": "стоп-лосс",
    "planned_exit_time": "плановый выход",
    "outcome_status": "статус исхода",
    "exit_reason": "причина выхода",
    "net_return": "net доходность",
    "mae": "MAE",
    "excess_return": "превышение",
    # hypothesis engine
    "step": "шаг",
    "stage": "этап",
    "kind": "вид",
    "rules": "правил",
    "rule_text": "правило",
    "state": "состояние",
    "state_since": "с",
    "registered_on": "зарегистрировано",
    "entries_logged": "входов записано",
    "closed_trade_days": "дней с закрытыми",
    "post_p_edge": "P(edge) апостериорная",
    "forward_p_edge": "P(edge) forward",
    "post_p_hit": "P(успех) апостериорная",
    "post_mean_net": "net апостериорный",
    "realized_mean_net": "net фактический",
    "realized_hit_rate": "доля в плюсе факт",
    "history_events": "событий в истории",
    "history_mean_net": "net в истории",
    "history_hit_rate": "доля в плюсе в истории",
    "history_mean_excess": "превышение в истории",
    "horizon_days": "горизонт, дней",
    "p_edge": "P(edge)",
    "p_hit": "P(успех)",
    "is_closed": "закрыт",
    "mfe": "MFE",
    "p_hit_bin": "корзина P(успех)",
    "closed_entries": "закрытых входов",
    "predicted_hit_rate": "доля в плюсе прогноз",
    "is_off": "мимо",
    # monitor
    "stream": "поток",
    "subject": "объект",
    "closed_days": "закрытых дней",
    "predicted_net": "net прогноз",
    "realized_net": "net факт",
    "t_stat": "t-стат.",
    "spearman": "Спирмен",
    "open_entries": "открытых входов",
    "overdue_entries": "просроченных",
    "missed_days": "пропущено дней",
    "last_missed": "последний пропуск",
    "alerts": "алерты",
    "as_of": "на дату",
    "labels_through": "метки по",
    "feature": "признак",
    "reference": "эталон",
    "live_days": "дней в работе",
    "reference_days": "дней эталона",
    "out_share": "доля вне p1-p99",
    "psi": "PSI",
    "ks": "KS",
    "is_alert": "алерт",
    # events
    "event_type": "событие",
    "detail": "детали",
    "group_value": "группа",
    "n_events": "событий",
    "ratio_abs_ret_4h": "|ход| 4 ч к норме",
    "abs_ret_4h": "|ход| 4 ч",
    "base_abs_ret_4h": "|ход| 4 ч норма",
    "ratio_abs_ret_24h": "|ход| 24 ч к норме",
    "up_share_24h": "доля роста 24 ч",
    "ret_24h": "доходность 24 ч",
    "ret_24h_low": "доходность 24 ч низ",
    "ret_24h_high": "доходность 24 ч верх",
    "ret_pre_24h": "доходность за 24 ч до",
    "survive_long_10x": "лонг 10x выжил",
    "base_survive_long_10x": "лонг 10x выжил, норма",
    "survive_short_10x": "шорт 10x выжил",
    "base_survive_short_10x": "шорт 10x выжил, норма",
    "outcome_text": "исход",
    "dgs2_change_bp": "Δ2y, б.п.",
    "ret_1h": "доходность 1 ч",
    "ret_4h": "доходность 4 ч",
    "ret_72h": "доходность 72 ч",
    "range_24h": "диапазон 24 ч",
    # BTC
    "percentile": "перцентиль",
    "quintile": "квинтиль",
    "n": "n",
    "mean_long": "средний лонг",
    "vs_always_long": "к «всегда лонг»",
    "hit_long": "лонг в плюсе",
    "mean_short": "средний шорт",
    "lev_long_p10": "плечо лонга p10",
    "lev_short_p10": "плечо шорта p10",
    "long_all": "лонг, вся история",
    "short_all": "шорт, вся история",
    "long_perp": "лонг, с 2020",
    "short_perp": "шорт, с 2020",
    "hold": "удержание",
    "sigma": "сигма",
    "with events": "с событиями",
    "events": "события",
    "long 90 %": "лонг 90 %",
    "long 95 %": "лонг 95 %",
    "long 99 %": "лонг 99 %",
    "short 90 %": "шорт 90 %",
    "short 95 %": "шорт 95 %",
    "short 99 %": "шорт 99 %",
}

# The same columns' English headers: every key of COLUMNS_RU has one (a test checks).
COLUMNS_EN: dict[str, str] = {
    "version": "Version",
    "days_running": "Days running",
    "days_logged": "Days logged",
    "days_missed": "Days missed",
    "trades": "Trades",
    "open_trades": "Open",
    "closed_trades": "Closed",
    "stopped_trades": "Stopped",
    "hit_rate": "Hit rate",
    "mean_net": "Mean net",
    "ci_low": "CI low",
    "ci_high": "CI high",
    "mean_excess": "Mean excess",
    "survive_3x_share": "Survived 3x",
    "worst_net": "Worst net",
    "criteria_met": "Criteria met",
    "decision_date": "Decision date",
    "status": "Status",
    "reason": "Reason",
    "symbol": "Symbol",
    "side": "Side",
    "hedge_symbol": "Hedge",
    "hedge_side": "Hedge side",
    "hedge_ratio": "Hedge ratio",
    "stop_loss": "Stop loss",
    "planned_exit_time": "Planned exit",
    "outcome_status": "Outcome",
    "exit_reason": "Exit reason",
    "net_return": "Net return",
    "mae": "MAE",
    "excess_return": "Excess return",
    "step": "Step",
    "stage": "Stage",
    "kind": "Kind",
    "rules": "Rules",
    "rule_text": "Rule",
    "state": "State",
    "state_since": "Since",
    "registered_on": "Registered",
    "entries_logged": "Entries logged",
    "closed_trade_days": "Closed trade days",
    "post_p_edge": "P(edge) posterior",
    "forward_p_edge": "P(edge) forward",
    "post_p_hit": "P(hit) posterior",
    "post_mean_net": "Net posterior",
    "realized_mean_net": "Net realized",
    "realized_hit_rate": "Hit rate realized",
    "history_events": "Events in history",
    "history_mean_net": "Net in history",
    "history_hit_rate": "Hit rate in history",
    "history_mean_excess": "Excess in history",
    "horizon_days": "Horizon, days",
    "p_edge": "P(edge)",
    "p_hit": "P(hit)",
    "is_closed": "Closed",
    "mfe": "MFE",
    "p_hit_bin": "P(hit) bin",
    "closed_entries": "Closed entries",
    "predicted_hit_rate": "Hit rate predicted",
    "is_off": "Off",
    "stream": "Stream",
    "subject": "Subject",
    "closed_days": "Closed days",
    "predicted_net": "Net predicted",
    "realized_net": "Net realized",
    "t_stat": "t-stat",
    "spearman": "Spearman",
    "open_entries": "Open entries",
    "overdue_entries": "Overdue",
    "missed_days": "Missed days",
    "last_missed": "Last missed",
    "alerts": "Alerts",
    "as_of": "As of",
    "labels_through": "Labels through",
    "feature": "Feature",
    "reference": "Reference",
    "live_days": "Live days",
    "reference_days": "Reference days",
    "out_share": "Outside p1-p99",
    "psi": "PSI",
    "ks": "KS",
    "is_alert": "Alert",
    "event_type": "Event",
    "detail": "Detail",
    "group_value": "Group",
    "n_events": "Events",
    "ratio_abs_ret_4h": "Move 4 h vs normal",
    "abs_ret_4h": "|Move| 4 h",
    "base_abs_ret_4h": "|Move| 4 h, normal",
    "ratio_abs_ret_24h": "Move 24 h vs normal",
    "up_share_24h": "Up after 24 h",
    "ret_24h": "Return 24 h",
    "ret_24h_low": "Return 24 h, 95 % low",
    "ret_24h_high": "Return 24 h, 95 % high",
    "ret_pre_24h": "Return 24 h before",
    "survive_long_10x": "Long 10x survived",
    "base_survive_long_10x": "Long 10x survived, normal",
    "survive_short_10x": "Short 10x survived",
    "base_survive_short_10x": "Short 10x survived, normal",
    "outcome_text": "Outcome",
    "dgs2_change_bp": "2y yield, bp",
    "ret_1h": "Return 1 h",
    "ret_4h": "Return 4 h",
    "ret_72h": "Return 72 h",
    "range_24h": "Range 24 h",
    "percentile": "Percentile",
    "quintile": "Quintile",
    "n": "n",
    "mean_long": "Mean long",
    "vs_always_long": "vs always long",
    "hit_long": "Long hit rate",
    "mean_short": "Mean short",
    "lev_long_p10": "Long leverage p10",
    "lev_short_p10": "Short leverage p10",
    "long_all": "Long, all history",
    "short_all": "Short, all history",
    "long_perp": "Long, since 2020",
    "short_perp": "Short, since 2020",
    "hold": "Hold",
    "sigma": "Sigma",
    "with events": "With events",
    "events": "Events",
    "long 90 %": "Long 90 %",
    "long 95 %": "Long 95 %",
    "long 99 %": "Long 99 %",
    "short 90 %": "Short 90 %",
    "short 95 %": "Short 95 %",
    "short 99 %": "Short 99 %",
}

# Table columns that hold codes from the data, translated cell by cell with VALUES_RU.
CODE_COLUMNS = frozenset(
    {
        "status", "reason", "side", "hedge_side", "outcome_status", "exit_reason", "state",
        "stream", "stage", "kind", "reference", "severity", "check_type", "scope", "detail",
    }
)  # fmt: skip

# Codes from the data: the funnel's stages, statuses, sides, reasons.
VALUES_RU: dict[str, str] = {
    # forward test (signals/, fct_signal_log)
    "trade": "сделка",
    "no_trade": "без сделки",
    "missed": "пропущено",
    "late": "опоздание",
    "max_open": "лимит открытых",
    "no_positive_score": "нет положительной оценки",
    "symbols_open": "монеты уже в позиции",
    "long": "лонг",
    "short": "шорт",
    "open": "открыта",
    "closed": "закрыта",
    "pending": "ожидает",
    "stop": "стоп",
    "horizon": "горизонт",
    "target": "цель",
    # candidates and the monitor
    "candidate": "кандидат",
    "ready": "готово",
    "killed": "закрыто",
    "demoted": "понижено",
    "forward": "forward-тест",
    "forward_test": "forward-тест",
    "history": "история",
    "training": "обучение",
    "filter": "фильтр",
    "evidence": "доказательство",
    # data quality
    "error": "ошибка",
    "warn": "предупреждение",
    "generic": "общая",
    "singular": "SQL-проверка",
    "unit": "юнит-тест",
    "signal system": "система сигналов",
    "first study": "первое исследование",
    # events
    "scheduled": "плановое",
    "unscheduled": "внеплановое",
    "monthly": "месячная",
    "quarterly": "квартальная",
    # the funnel's stages
    "grammar": "грамматика",
    "gate 1 discovery": "гейт 1 поиск",
    "gate 2 robustness": "гейт 2 устойчивость",
    "gate 3 validation (BH)": "гейт 3 проверка (BH)",
    "gate 4 matched placebo": "гейт 4 парное плацебо",
    "gate 5 one per bet": "гейт 5 одно на ставку",
    "registered (paper)": "зарегистрировано (paper)",
    "gate 6 ready (awaits the owner)": "гейт 6 готово (ждёт владельца)",
    "signal": "сигнал",
    "killed or demoted": "закрыто или понижено",
}

# Vega's time locale for the charts in Russian (d3 format: %b on the axes, %A in tooltips).
TIME_LOCALE_RU: dict[str, Any] = {
    "dateTime": "%A, %e %B %Y г. %X",
    "date": "%d.%m.%Y",
    "time": "%H:%M:%S",
    "periods": ["AM", "PM"],
    "days": ["воскресенье", "понедельник", "вторник", "среда", "четверг", "пятница", "суббота"],
    "shortDays": ["вс", "пн", "вт", "ср", "чт", "пт", "сб"],
    "months": [
        "январь", "февраль", "март", "апрель", "май", "июнь", "июль", "август", "сентябрь",
        "октябрь", "ноябрь", "декабрь",
    ],
    "shortMonths": [
        "янв", "фев", "мар", "апр", "май", "июн", "июл", "авг", "сен", "окт", "ноя", "дек",
    ],
}  # fmt: skip

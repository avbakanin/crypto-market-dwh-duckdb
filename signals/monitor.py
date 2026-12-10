"""Monitoring of the forward test and the candidates, once a day with the morning message
(docs/forward_test.md, "Monitoring"): one line in the message, and an alert only when it is
time to act.

- Calibration. Forward test: the closed trades' mean net against the model's score, an
  alert when at least FWD_MIN_CLOSED are closed and the 95 % interval of the mean lies
  below 0 (normal, ignores the overlap of 14-day holdings: a reason to look, the paper
  decision runs the block bootstrap). Candidates: per decision day, the closed entries'
  mean net minus the expected net logged with them (the posterior mean of that day); an
  alert when CAND_MIN_DAYS days are closed and t < CAND_MAX_T (a day's coins move
  together, so the day is the unit, as in gate 6).
- Drift: a feature's daily value (the median over the day's entries) on the decision days
  against its daily values in a reference: the model's training window (the forward test
  decides every day), or the days the rule fired in discovery and validation together
  (candidates: all days would differ by construction; either period alone can be ~30
  days, whose p1-p99 is nearly the min and max, out ~7 % of days without drift). An alert
  when DRIFT_MIN_DAYS days are seen, the reference has DRIFT_MIN_REFERENCE_DAYS, and at
  least DRIFT_MAX_OUT_SHARE of the days fall outside its p1-p99 (2 % expected; PSI and KS
  are shown, not alerted: PSI of 20 days is ~0.45 without drift).
- Lag: outcomes still open LAG_DAYS after their planned exit; the 1-day labels ending
  more than LAG_DAYS ago (14-day labels lag 16 days by design).
- Missed: a new missed day of the candidates' log (the forward test's own message
  already tells its missed days).
- Backup: the last clean run of signals/backup.py (monitor/backup.json, written on the
  host) older than BACKUP_MAX_DAYS, or none recorded.

An alert is sent when it appears and once more when it clears; a missed day once
(data/signals/monitor/state.json). data/signals/monitor/status.json holds the numbers for
the dashboard (dbt stg_signals__monitor_*).
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ingestion.files import write_atomic
from research import config, engine
from research.grammar import Rule
from signals import candidates, journal, models

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SIGNALS_DIR = PROJECT_ROOT / "data" / "signals"

FWD_MIN_CLOSED = 30
CAND_MIN_DAYS = 20
CAND_MAX_T = -2.0
DRIFT_MIN_DAYS = 20
DRIFT_MAX_OUT_SHARE = 0.15
DRIFT_MIN_REFERENCE_DAYS = 100
DRIFT_TAILS = (0.01, 0.99)
PSI_BINS = 10
LAG_DAYS = 4
MIN_SPEARMAN = 10  # closed trades before the rank correlation is shown
MISSED_RECENT_DAYS = 7  # older missed days are history (the dashboard), not news
BACKUP_MAX_DAYS = 2  # the backup runs daily: one failed night is not yet an alert
Z95 = 1.959963984540054

FORWARD, CANDIDATE = "forward", "candidate"


@dataclass(frozen=True)
class Alert:
    key: str
    text: str
    event: bool = False  # told once, never clears (a missed day)


@dataclass
class Report:
    line: str
    messages: list[str] = field(default_factory=list)  # alerts and clearances to send
    state: dict = field(default_factory=dict)  # to save once the messages are sent


# --- statistics -----------------------------------------------------------------------


def number(value: Any) -> float | None:
    return None if value is None or pd.isna(value) else float(value)


def spearman(x: pd.Series, y: pd.Series) -> float | None:
    if len(x) < MIN_SPEARMAN or x.nunique() < 2 or y.nunique() < 2:
        return None
    return number(x.rank().corr(y.rank()))


def compare(live: np.ndarray, reference: np.ndarray) -> dict:
    """Daily values of the decision days against a reference's: the share outside the
    reference's p1-p99, PSI on its deciles and the two-sample KS statistic."""
    live = live[~np.isnan(live)]
    reference = reference[~np.isnan(reference)]
    out: dict[str, Any] = {
        "live_days": int(live.size),
        "reference_days": int(reference.size),
        "out_share": None,
        "psi": None,
        "ks": None,
    }
    if live.size == 0 or reference.size < PSI_BINS:
        return out
    low, high = np.quantile(reference, DRIFT_TAILS)
    out["out_share"] = float(((live < low) | (live > high)).mean())
    edges = np.unique(np.quantile(reference, np.linspace(0, 1, PSI_BINS + 1)[1:-1]))
    expected = np.bincount(np.searchsorted(edges, reference, "right"), minlength=edges.size + 1)
    actual = np.bincount(np.searchsorted(edges, live, "right"), minlength=edges.size + 1)
    e = np.maximum(expected / reference.size, 1e-4)
    a = np.maximum(actual / live.size, 1e-4)
    out["psi"] = float(((a - e) * np.log(a / e)).sum())
    grid = np.sort(np.concatenate([live, reference]))
    cdf_live = np.searchsorted(np.sort(live), grid, "right") / live.size
    cdf_ref = np.searchsorted(np.sort(reference), grid, "right") / reference.size
    out["ks"] = float(np.abs(cdf_live - cdf_ref).max())
    return out


# --- calibration, lag and missed days -------------------------------------------------


def forward_subjects(log: pd.DataFrame, now: datetime) -> list[dict]:
    """Per forward-test version (rows of marts.fct_signal_log)."""
    out = []
    for version, rows in log.groupby("version", sort=True):
        closed = rows.loc[rows["outcome_status"] == "closed"]
        net = closed["net_return"].astype(float)
        n = len(closed)
        mean = number(net.mean()) if n else None
        sd = number(net.std(ddof=1)) if n > 1 else None
        half = Z95 * sd / math.sqrt(n) if sd is not None else None
        open_trades = rows.loc[rows["outcome_status"] == "open"]
        due = pd.to_datetime(open_trades["planned_exit_time"], utc=True)
        overdue = due < pd.Timestamp(now - timedelta(days=LAG_DAYS))
        missed = rows.loc[rows["status"] == journal.MISSED, "decision_date"]
        recent = pd.Timestamp(now.date() - timedelta(days=MISSED_RECENT_DAYS))
        out.append(
            {
                "stream": FORWARD,
                "subject": str(version),
                "subject_text": str(version),
                "days_logged": len(rows),
                "closed": n,
                "closed_days": n,  # one trade per version and day
                "predicted": number(closed["score"].astype(float).mean()) if n else None,
                "realized": mean,
                "ci_low": None if half is None or mean is None else mean - half,
                "ci_high": None if half is None or mean is None else mean + half,
                "t_stat": None,
                "spearman": spearman(closed["score"].astype(float), net),
                "predicted_hit": None,
                "realized_hit": number((net > 0).mean()) if n else None,
                "open": len(open_trades),
                "overdue": int(overdue.sum()),
                "oldest_overdue_exit": iso(due[overdue].min()) if overdue.any() else None,
                "missed_days": len(missed),
                "missed_recent": int((pd.to_datetime(missed) >= recent).sum()),
                "last_missed": iso(pd.to_datetime(missed).max()) if len(missed) else None,
            }
        )
    return out


def iso(value: Any) -> str | None:
    return None if value is None or pd.isna(value) else pd.Timestamp(value).date().isoformat()


def candidate_missed_days(documents: Iterable[dict]) -> list[date]:
    return [
        date.fromisoformat(doc["decision_date"])
        for doc in documents
        if any(r["status"] == candidates.MISSED for r in doc["rules"])
    ]


def candidate_subjects(status: dict, documents: list[dict], now: datetime) -> list[dict]:
    """Per candidate rule of status.json (entries with outcomes) and its log."""
    entries = pd.DataFrame(status.get("entries", []))
    if entries.empty:
        entries = pd.DataFrame(
            columns=["decision_date", "hash", "horizon_days", "closed", "net", "p_hit"]
        )
    if "expected_net" not in entries:
        entries["expected_net"] = np.nan
    missed = sorted(candidate_missed_days(documents))
    recent = now.date() - timedelta(days=MISSED_RECENT_DAYS)
    out = []
    for rule in status.get("rules", []):
        mine = entries.loc[entries["hash"] == rule["hash"]]
        closed = mine.loc[mine["closed"].astype(bool)]
        net = closed["net"].astype(float)
        by_day = (
            closed.assign(net=net, expected_net=closed["expected_net"].astype(float))
            .groupby("decision_date")[["net", "expected_net"]]
            .mean()
        )
        diff = (by_day["net"] - by_day["expected_net"]).dropna()
        t_stat = None
        if len(diff) > 1 and float(diff.std(ddof=1)) > 0:
            t_stat = float(diff.mean() / (diff.std(ddof=1) / math.sqrt(len(diff))))
        still_open = mine.loc[~mine["closed"].astype(bool)]
        exits = pd.to_datetime(still_open["decision_date"]) + pd.to_timedelta(
            still_open["horizon_days"].astype(int), unit="D"
        )
        exits = exits.dt.tz_localize(UTC) + journal.ENTRY_DELAY
        overdue = exits < pd.Timestamp(now - timedelta(days=LAG_DAYS))
        out.append(
            {
                "stream": CANDIDATE,
                "subject": rule["hash"],
                "subject_text": rule["text"],
                "days_logged": None,
                "closed": len(closed),
                "closed_days": len(by_day),
                "predicted": number(by_day["expected_net"].mean()) if len(by_day) else None,
                "realized": number(by_day["net"].mean()) if len(by_day) else None,
                "ci_low": None,
                "ci_high": None,
                "t_stat": t_stat,
                "spearman": None,
                "predicted_hit": number(closed["p_hit"].astype(float).mean()) if len(net) else None,
                "realized_hit": number((net > 0).mean()) if len(net) else None,
                "open": len(still_open),
                "overdue": int(overdue.sum()),
                "oldest_overdue_exit": iso(exits[overdue].min()) if overdue.any() else None,
                "missed_days": len(missed),
                "missed_recent": sum(d >= recent for d in missed),
                "last_missed": missed[-1].isoformat() if missed else None,
            }
        )
    return out


# --- drift ----------------------------------------------------------------------------


def daily_values(features: pd.DataFrame, rows: np.ndarray, names: list[str]) -> pd.DataFrame:
    """The median of each feature over the chosen rows of each decision day."""
    picked = features.loc[rows, ["decision_date", *names]]
    return picked.groupby("decision_date")[names].median()


def drift_rows(
    stream: str,
    subject: str,
    subject_text: str,
    live: pd.DataFrame,
    references: dict[str, pd.DataFrame],
) -> list[dict]:
    out = []
    for reference, values in references.items():
        for feature in live.columns:
            stats = compare(
                live[feature].to_numpy(dtype=float), values[feature].to_numpy(dtype=float)
            )
            out.append(
                {
                    "stream": stream,
                    "subject": subject,
                    "subject_text": subject_text,
                    "feature": feature,
                    "reference": reference,
                    **stats,
                }
            )
    return out


def forward_drift(
    features: pd.DataFrame, log: pd.DataFrame, windows: dict[str, tuple[date, date]]
) -> list[dict]:
    """The model's market features on each version's decision days against the training
    window of the model that decided them (`windows`: model sha256 -> first and last
    training decision)."""
    names = list(config.MARKET_FEATURES)
    days = pd.to_datetime(features["decision_date"])
    market = features.assign(decision_date=days).groupby("decision_date")[names].median()
    out = []
    decided = log.loc[log["status"] != journal.MISSED]
    for (version, sha), rows in decided.groupby(["version", "model_sha256"], sort=True):
        if sha not in windows:
            continue
        first, last = windows[sha]
        live = market.loc[market.index.isin(pd.to_datetime(rows["decision_date"]))]
        reference = market.loc[
            (market.index >= pd.Timestamp(first)) & (market.index <= pd.Timestamp(last))
        ]
        label = f"training {first}..{last}"
        out += drift_rows(FORWARD, str(version), str(version), live, {label: reference})
    return out


def candidate_drift(features: pd.DataFrame, status: dict, documents: list[dict]) -> list[dict]:
    """Each rule's features (its conditions and the market features) on the days it logged
    entries against the days it fired in discovery and validation (the history before the
    holdout). The live days' members are the rule's own (recomputed), also for a rule that
    trades an instrument."""
    registry = {r["hash"]: r for r in status.get("rules", [])}
    rules = [r for r in status.get("rules", []) if "definition" in r]
    if not rules:
        return []
    parsed = [Rule.from_definition(r["definition"]) for r in rules]
    sorted_features, masks = candidates.rule_masks(features, parsed)
    days = sorted_features["decision_date"].to_numpy()
    s = engine.Settings()
    label = f"history {s.discovery_start}..{s.end - timedelta(days=1)}"
    in_history = (days >= np.datetime64(s.discovery_start, "ns")) & (
        days < np.datetime64(s.end, "ns")
    )
    out = []
    for rule, parsed_rule, hit in zip(rules, parsed, masks, strict=True):
        entry_days = {
            np.datetime64(doc["decision_date"], "ns")
            for doc in documents
            for r in doc["rules"]
            if r["hash"] == rule["hash"] and r["status"] == candidates.ENTRIES
        }
        names = list(
            dict.fromkeys(
                [c.feature for c in parsed_rule.conditions if not c.is_filter]
                + list(config.MARKET_FEATURES)
            )
        )
        live_rows = hit & np.isin(days, list(entry_days))
        live = daily_values(sorted_features, live_rows, names)
        reference = daily_values(sorted_features, hit & in_history, names)
        text = registry[rule["hash"]]["text"]
        out += drift_rows(CANDIDATE, rule["hash"], text, live, {label: reference})
    return out


# --- alerts ---------------------------------------------------------------------------


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:+.1%}"


def alerts(
    subjects: list[dict],
    drift: list[dict],
    labels_through: date | None,
    missed_candidate_days: list[date],
    today: date,
    backup_on: date | None = None,
) -> list[Alert]:
    """backup_on: the day of the last clean backup (date.min: none recorded); None: not
    checked."""
    out = []
    for s in subjects:
        name = s["subject_text"]
        if (
            s["stream"] == FORWARD
            and s["closed"] >= FWD_MIN_CLOSED
            and s["ci_high"] is not None
            and s["ci_high"] < 0
        ):
            out.append(
                Alert(
                    f"calibration:{FORWARD}:{s['subject']}",
                    f"{name}: {s['closed']} closed, mean net {pct(s['realized'])} "
                    f"(95 % CI {pct(s['ci_low'])}..{pct(s['ci_high'])}): the version loses; "
                    "consider stopping it",
                )
            )
        if (
            s["stream"] == CANDIDATE
            and s["closed_days"] >= CAND_MIN_DAYS
            and s["t_stat"] is not None
            and s["t_stat"] < CAND_MAX_T
        ):
            out.append(
                Alert(
                    f"calibration:{CANDIDATE}:{s['subject']}",
                    f"{name}: {s['closed_days']} closed days, realized {pct(s['realized'])} "
                    f"vs expected {pct(s['predicted'])} per entry (t {s['t_stat']:.1f}): "
                    "the prior overstates the rule",
                )
            )
        if s["overdue"]:
            out.append(
                Alert(
                    f"lag:{s['stream']}:{s['subject']}",
                    f"{name}: {s['overdue']} outcome(s) open > {LAG_DAYS} days after the exit "
                    f"(oldest exit {s['oldest_overdue_exit']}): labels or the log are late",
                )
            )
    flagged: dict[tuple[str, str, str], list[dict]] = {}
    for row in drift:
        if (
            row["live_days"] >= DRIFT_MIN_DAYS
            and row["reference_days"] >= DRIFT_MIN_REFERENCE_DAYS
            and row["out_share"] is not None
            and row["out_share"] >= DRIFT_MAX_OUT_SHARE
        ):
            flagged.setdefault((row["stream"], row["subject"], row["feature"]), []).append(row)
    for (stream, subject, feature), rows in sorted(flagged.items()):
        worst = max(rows, key=lambda r: r["out_share"])
        out.append(
            Alert(
                f"drift:{stream}:{subject}:{feature}",
                f"{worst['subject_text']}: {feature} outside p1-p99 of {worst['reference']} "
                f"on {worst['out_share']:.0%} of {worst['live_days']} days: the days differ "
                "from the history the estimate comes from",
            )
        )
    if labels_through is not None and (today - labels_through).days > LAG_DAYS:
        out.append(
            Alert(
                "lag:labels",
                f"1-day labels end {labels_through}, more than {LAG_DAYS} days ago: the "
                "archive or the build is late, outcomes stall",
            )
        )
    if backup_on is not None and (today - backup_on).days > BACKUP_MAX_DAYS:
        when = "none recorded" if backup_on == date.min else f"last clean one {backup_on}"
        out.append(
            Alert(
                "lag:backup",
                f"backup of data/signals and data/research: {when}, more than "
                f"{BACKUP_MAX_DAYS} days ago (python -m signals.backup, Windows task)",
            )
        )
    for day in missed_candidate_days:
        if (today - day).days <= MISSED_RECENT_DAYS:
            out.append(
                Alert(
                    f"missed:{CANDIDATE}:{day}",
                    f"candidates of {day} missed: no complete run before the entry "
                    f"({journal.entry_time(day):%H:%M} UTC)",
                    event=True,
                )
            )
    return out


def annotate(subjects: list[dict], drift: list[dict], current: list[Alert]) -> None:
    """Mark the rows in alert for the dashboard: a subject's alert kinds, a drift row's
    flag (the thresholds stay here, dbt only shows them)."""
    keys = {a.key for a in current}
    for s in subjects:
        found = [k for k in ("calibration", "lag") if f"{k}:{s['stream']}:{s['subject']}" in keys]
        s["alerts"] = ",".join(found)
    for row in drift:
        row["is_alert"] = f"drift:{row['stream']}:{row['subject']}:{row['feature']}" in keys


def transition(state: dict, current: list[Alert]) -> tuple[list[str], dict]:
    """Messages for alerts that appeared and states that cleared, and the next state."""
    active: dict[str, str] = dict(state.get("active", {}))
    seen = set(state.get("events", []))
    new = [a for a in current if (a.key not in seen if a.event else a.key not in active)]
    keys = {a.key for a in current if not a.event}
    cleared = [text for key, text in sorted(active.items()) if key not in keys]
    messages = []
    if new:
        lines = "\n".join(f"• {a.text}" for a in new)
        messages.append(f"🚨 MONITOR - time to act (paper test and candidates)\n{lines}")
    if cleared:
        lines = "\n".join(f"• {text}" for text in cleared)
        messages.append(f"✅ MONITOR - cleared\n{lines}")
    next_state = {
        "active": {a.key: a.text for a in current if not a.event},
        "events": sorted(seen | {a.key for a in current if a.event}),
    }
    return messages, next_state


# --- the morning line -----------------------------------------------------------------


def short(version: str) -> str:
    return version.removeprefix("fwd_").removeprefix("lgbm_hedged_")


def line(
    subjects: list[dict],
    drift: list[dict],
    current: list[Alert],
    labels_through: date | None,
    storage: str | None = None,
) -> str:
    parts = []
    forward = [s for s in subjects if s["stream"] == FORWARD]
    if forward:
        shown = []
        for s in forward:
            text = f"{short(s['subject'])} {s['closed']} closed"
            if s["closed"]:
                text += f" {pct(s['realized'])} (score {pct(s['predicted'])})"
            shown.append(text)
        parts.append("forward " + ", ".join(shown))
    cand = [s for s in subjects if s["stream"] == CANDIDATE]
    if cand:
        days = sum(s["closed_days"] for s in cand)
        text = f"candidates {days} closed days"
        if days:
            realized = [s["realized"] for s in cand if s["realized"] is not None]
            expected = [s["predicted"] for s in cand if s["predicted"] is not None]
            if realized:
                text += f" {pct(float(np.mean(realized)))}"
            if expected:
                text += f" (expected {pct(float(np.mean(expected)))})"
        parts.append(text)
    checked = [
        r
        for r in drift
        if r["live_days"] >= DRIFT_MIN_DAYS and r["reference_days"] >= DRIFT_MIN_REFERENCE_DAYS
    ]
    drifting = [a for a in current if a.key.startswith("drift:")]
    if drifting:
        parts.append(f"drift {len(drifting)}")
    elif checked:
        parts.append("drift ok")
    else:
        most = max((r["live_days"] for r in drift), default=0)
        parts.append(f"drift n/a ({most}/{DRIFT_MIN_DAYS} days)")
    late = [a for a in current if a.key.startswith("lag:")]
    parts.append(f"late {len(late)}" if late else "outcomes on time")
    if labels_through is not None:
        parts.append(f"labels to {labels_through}")
    fwd_missed = max((s["missed_days"] for s in forward), default=0)  # the same days
    cand_missed = cand[0]["missed_days"] if cand else 0
    parts.append(f"missed {fwd_missed} fwd / {cand_missed} cand")
    if storage:
        parts.append(storage)
    alerts_now = [a for a in current if not a.event]
    parts.append(f"⚠️ {len(alerts_now)} alert(s)" if alerts_now else "no alerts")
    return "📊 MONITOR: " + " · ".join(parts)


def storage_text(warehouse: Path) -> str | None:
    """Free disk of the warehouse and its file's size (the watchdog alerts on the disk)."""
    import shutil

    try:
        free = shutil.disk_usage(warehouse.parent).free / 1e9
        size = warehouse.stat().st_size / 1e9
    except OSError:
        return None
    return f"disk {free:.0f} GB free, dwh {size:.1f} GB"


# --- the daily run --------------------------------------------------------------------


def model_windows(models_dir: Path) -> dict[str, tuple[date, date]]:
    """Training windows of the frozen models, by the sha256 the log records."""
    out = {}
    for path in sorted(models_dir.glob("*.json")):
        doc = json.loads(path.read_bytes())
        if "first_train_decision" in doc:
            out[models.sha256_file(path)] = (
                date.fromisoformat(doc["first_train_decision"]),
                date.fromisoformat(doc["last_train_decision"]),
            )
    return out


def read_json(path: Path, default: Any) -> Any:
    return json.loads(path.read_bytes()) if path.exists() else default


def with_definitions(status: dict, candidates_dir: Path) -> dict:
    """status.json's rules with the definitions of the registry (drift recomputes them)."""
    registry = {r["hash"]: r for r in candidates.read_registry(candidates_dir / "registry.jsonl")}
    rules = [
        {**r, "definition": registry[r["hash"]]["definition"]}
        for r in status.get("rules", [])
        if r["hash"] in registry
    ]
    return {**status, "rules": rules}


def daily(warehouse: Path, now: datetime, signals_dir: Path, candidates_dir: Path) -> Report:
    """Compute everything, write status.json, and return the line and the messages; the
    caller saves the state (save_state) once the messages are sent."""
    today = now.astimezone(UTC).date()
    monitor_dir = signals_dir / "monitor"
    status = with_definitions(read_json(candidates_dir / "status.json", {}), candidates_dir)
    log_dir = candidates_dir / "log"
    documents = candidates.read_log(log_dir) if log_dir.exists() else []
    with engine.connect(warehouse) as con:
        log = con.execute(
            "select decision_date, version, status, score, outcome_status, net_return, "
            "planned_exit_time, model_sha256 from marts.fct_signal_log"
        ).df()
        labels_end = con.execute(
            "select max(exit_time) from marts.fct_um_forward_returns where horizon_days = 1"
        ).fetchone()
        features = engine.read_features(con)
    labels_through: date | None = None
    if labels_end is not None and labels_end[0] is not None:
        labels_through = labels_end[0].astimezone(UTC).date()  # timestamptz: aware
    subjects = forward_subjects(log, now) + candidate_subjects(status, documents, now)
    drift = forward_drift(features, log, model_windows(signals_dir / "models"))
    drift += candidate_drift(features, status, documents)
    backup = read_json(monitor_dir / "backup.json", {})
    backup_on = (
        datetime.fromisoformat(backup["at"]).astimezone(UTC).date() if "at" in backup else date.min
    )
    current = alerts(
        subjects, drift, labels_through, candidate_missed_days(documents), today, backup_on
    )
    annotate(subjects, drift, current)
    state = read_json(monitor_dir / "state.json", {})
    messages, next_state = transition(state, current)
    document = {
        "as_of": today.isoformat(),
        "computed_at": now.astimezone(UTC).isoformat(),
        "labels_through": labels_through.isoformat() if labels_through else None,
        "backup_on": None if backup_on == date.min else backup_on.isoformat(),
        "subjects": subjects,
        "drift": drift,
        "alerts": [{"key": a.key, "text": a.text, "event": a.event} for a in current],
    }
    monitor_dir.mkdir(parents=True, exist_ok=True)
    body = json.dumps(document, indent=1, allow_nan=False) + "\n"
    (monitor_dir / "status.json").write_bytes(body.encode())
    text = line(subjects, drift, current, labels_through, storage_text(warehouse))
    return Report(text, messages, next_state)


def save_state(signals_dir: Path, state: dict) -> None:
    monitor_dir = signals_dir / "monitor"
    monitor_dir.mkdir(parents=True, exist_ok=True)
    write_atomic(monitor_dir / "state.json", (json.dumps(state, indent=1) + "\n").encode())

"""Alerts of the pipeline DAG: Telegram messages when a task fails for good or the run
times out, when a warn-level DQ check finds more rows than in the previous build and
when a build runs longer than 15 minutes; a
heartbeat ping to an outside watchdog after every successful run.

* dbt_artifacts: what a dbt call reports in its own artifacts (pure, no Airflow).
* channels: sending (Telegram Bot API, heartbeat URL) with the standard library only.
* callbacks: the Airflow notifiers the DAG attaches to its tasks and to itself.

This package lives in the DAGs folder, which Airflow puts on sys.path; .airflowignore
keeps the DAG processor from parsing it as DAG files.
"""

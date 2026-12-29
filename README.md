# workclock-airflow

[Airflow](https://airflow.apache.org/) timetables that schedule Dag runs in
business time, which cron cannot express. They use the
[workclock](https://github.com/Karthik-beta/workclock) engine.

**Not released yet.** The package is not on PyPI, and its interface may change.

- `BusinessDayTimetable`: one run at a time of day on business days, skipping
  weekends and your holidays.
- `WorkingTimeTimetable`: one run each time a fixed amount of working time has
  passed, such as every 2 working hours.

## Install

Install it in every Airflow component (scheduler, Dag processor, API server and
workers). It registers its timetables with Airflow as a plugin.

```sh
pip install git+https://github.com/Karthik-beta/workclock-airflow
```

Use a [constraints file](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html)
to keep your Airflow dependencies as they are.

It needs Airflow 3. Airflow 2 reached its end of life in April 2026 and is not
tested.

## Business days

```python
from datetime import date, time

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from workclock_airflow import BusinessDayTimetable

with DAG(
    "daily_report",
    schedule=BusinessDayTimetable(
        time(9),
        holidays=[date(2026, 12, 25), date(2026, 12, 28)],
        timezone="Europe/London",
    ),
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/London"),
    catchup=False,
):
    EmptyOperator(task_id="report")
```

The run at 09:00 on 29 December has a data interval that starts at 09:00 on
24 December, so it covers the holidays and the weekend.

## Every N of working time

```python
from datetime import time, timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from workclock_airflow import WorkingTimeTimetable

opening = pendulum.datetime(2026, 1, 5, 9, tz="Europe/London")

with DAG(
    "ticket_check",
    schedule=WorkingTimeTimetable(
        timedelta(hours=2),
        anchor=opening,
        start=time(9),
        end=time(17),
        timezone="Europe/London",
    ),
    start_date=opening,
    catchup=False,
):
    EmptyOperator(task_id="check")
```

Working time is counted from `anchor` and carries over to the next working day.
With 09:00 to 17:00 and `every` of 3 hours, the runs are at 12:00 and 15:00,
then at 10:00, 13:00 and 16:00 the next working day. Changing `anchor` moves the
runs.

## How runs are scheduled

- A run starts at the end of its data interval. The interval starts where the
  previous one ended. The logical date is the start of the interval.
- `start_date` and `end_date` limit the logical date, as with cron data
  intervals. Both are inclusive.
- With `catchup=False`, only the latest interval that has ended is run, then the
  schedule continues from there.
- A manual run gets the last interval that had ended when it was triggered.
- `weekdays` sets the worked days, 0 is Monday. The default is Monday to Friday.
- The time zone is `timezone`, UTC by default. It does not come from
  `start_date`.
- `BusinessDayTimetable` keeps the wall-clock time across DST. A time that a DST
  change skips runs one offset later (01:30 becomes 02:30). A time that happens
  twice runs the first time only.
- `holidays` is stored with the Dag. To add dates, change the list. It accepts
  any iterable of dates, such as a `holidays` country calendar created with
  `years=...`.
- A schedule with no working weekday is an error when the Dag is loaded.

Not supported yet: breaks, special days, and hours that differ by weekday.

## Development

Airflow does not support Windows. CI runs on Linux.

```sh
uv venv
uv pip install "apache-airflow-core==3.4.1" -e . pytest mypy ruff \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt
uv run --no-sync pytest
```

Report problems in this repository, and security problems as
[workclock's policy](https://github.com/Karthik-beta/workclock/blob/main/SECURITY.md)
describes.

## Author

Made by [Karthik Parameshwara](https://github.com/Karthik-beta) ([karthik.nz](https://karthik.nz)). [Follow on GitHub](https://github.com/Karthik-beta) for more tools like this.

## Licence

[MIT](LICENSE).

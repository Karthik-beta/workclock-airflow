# SPDX-FileCopyrightText: 2026 Karthik P
# SPDX-License-Identifier: MIT

import json
from datetime import UTC, date, datetime, time, timedelta

import pendulum
import pytest
from airflow.sdk import DAG
from airflow.timetables.base import DataInterval, TimeRestriction
from workclock import NoWorkingTimeError

import workclock_airflow
from workclock_airflow import BusinessDayTimetable, WorkingTimeTimetable

# 5 January 2026 is a Monday. London is on UTC in January.
HOLIDAY = date(2026, 1, 6)


def at(day, hour=0, minute=0, month=1):
    return pendulum.datetime(2026, month, day, hour, minute, tz="UTC")


def daily(**kwargs):
    kwargs.setdefault("holidays", [HOLIDAY])
    return BusinessDayTimetable(time(9), timezone="Europe/London", **kwargs)


def hourly(hours=3, **kwargs):
    kwargs.setdefault("holidays", [HOLIDAY])
    kwargs.setdefault("anchor", at(5))
    return WorkingTimeTimetable(timedelta(hours=hours), **kwargs)


def following(table, last=None, earliest=None, latest=None, catchup=True):
    info = table.next_dagrun_info(
        last_automated_data_interval=last,
        restriction=TimeRestriction(earliest, latest, catchup),
    )
    if info is None:
        return None
    assert info.run_after == info.data_interval.end
    return tuple(info.data_interval)


def chain(table, count, earliest):
    intervals = []
    last = None
    for _ in range(count):
        last = DataInterval(*following(table, last, earliest=earliest))
        intervals.append(tuple(last))
    return intervals


def test_business_days_skip_weekend_and_holiday():
    assert chain(daily(), 3, at(2)) == [
        (at(2, 9), at(5, 9)),
        (at(5, 9), at(7, 9)),
        (at(7, 9), at(8, 9)),
    ]


def test_working_time_carries_over_the_day_and_the_holiday():
    assert chain(hourly(), 6, at(5)) == [
        (at(5), at(5, 12)),
        (at(5, 12), at(5, 15)),
        (at(5, 15), at(7, 10)),
        (at(7, 10), at(7, 13)),
        (at(7, 13), at(7, 16)),
        (at(7, 16), at(8, 11)),
    ]


def test_tick_at_the_end_of_a_day_stays_on_that_day():
    assert chain(hourly(8), 2, at(5)) == [(at(5), at(5, 17)), (at(5, 17), at(7, 17))]


def test_earliest_is_inclusive():
    assert following(daily(), earliest=at(2, 9)) == (at(2, 9), at(5, 9))
    assert following(daily(), earliest=at(2, 9, 1)) == (at(5, 9), at(7, 9))
    assert following(hourly(), earliest=at(1)) == (at(5), at(5, 12))
    assert following(hourly(), earliest=at(5, 13)) == (at(5, 15), at(7, 10))


def test_latest_is_inclusive():
    assert following(daily(), earliest=at(2), latest=at(2, 9)) == (at(2, 9), at(5, 9))
    assert following(daily(), earliest=at(2), latest=at(2, 8)) is None
    assert following(hourly(), earliest=at(5), latest=at(4)) is None


def test_no_earliest_and_catchup_gives_no_first_run():
    assert following(daily()) is None
    assert following(hourly()) is None


def test_without_catchup_runs_the_latest_finished_interval(monkeypatch):
    monkeypatch.setattr(workclock_airflow, "_now", lambda: at(7, 11))
    old = DataInterval(at(1, 9), at(2, 9))
    for last in (None, old):
        assert following(daily(), last, earliest=at(1), catchup=False) == (
            at(5, 9),
            at(7, 9),
        )
        assert following(hourly(), last, earliest=at(1), catchup=False) == (
            at(5, 15),
            at(7, 10),
        )
    done = DataInterval(at(5, 9), at(7, 9))
    assert following(daily(), done, catchup=False) == (at(7, 9), at(8, 9))


def test_without_catchup_before_the_first_tick(monkeypatch):
    monkeypatch.setattr(workclock_airflow, "_now", lambda: at(5, 10))
    assert following(hourly(), earliest=at(1), catchup=False) == (at(5), at(5, 12))


def test_a_changed_schedule_continues_from_the_last_run():
    last = DataInterval(at(5, 10), at(7, 10))
    assert following(daily(), last) == (at(7, 9), at(8, 9))


@pytest.mark.parametrize(
    ("table", "run_after", "interval"),
    [
        (daily(), at(7, 12), (at(5, 9), at(7, 9))),
        (daily(), at(7, 9), (at(5, 9), at(7, 9))),
        (hourly(), at(7, 11), (at(5, 15), at(7, 10))),
        (hourly(), at(5, 13), (at(5), at(5, 12))),
        (hourly(), at(5, 10), (at(5, 10), at(5, 10))),
        (hourly(), at(1), (at(1), at(1))),
    ],
)
def test_manual_run(table, run_after, interval):
    assert tuple(table.infer_manual_data_interval(run_after=run_after)) == interval


def test_wall_clock_time_is_kept_across_dst():
    assert following(daily(), earliest=at(27, month=3)) == (
        at(27, 9, month=3),
        at(30, 8, month=3),
    )


@pytest.mark.parametrize(
    ("month", "first", "runs"),
    [
        # 01:30 does not exist on 29 March.
        (3, 28, [at(28, 1, 30, 3), at(29, 1, 30, 3), at(30, 0, 30, 3)]),
        # 01:30 happens twice on 25 October.
        (10, 24, [at(24, 0, 30, 10), at(25, 0, 30, 10), at(26, 1, 30, 10)]),
    ],
)
def test_time_skipped_or_repeated_by_dst(month, first, runs):
    table = BusinessDayTimetable(
        time(1, 30), weekdays=range(7), timezone="Europe/London"
    )
    assert chain(table, 2, at(first, month=month)) == [
        (runs[0], runs[1]),
        (runs[1], runs[2]),
    ]


def test_working_time_across_a_short_night():
    table = WorkingTimeTimetable(
        timedelta(hours=4),
        anchor=at(28, month=3),
        start=time(0),
        end=time(4),
        weekdays=range(7),
        timezone="Europe/London",
    )
    # The shift on 29 March is 3 hours long.
    assert chain(table, 2, at(28, month=3)) == [
        (at(28, month=3), at(28, 4, month=3)),
        (at(28, 4, month=3), at(30, month=3)),
    ]


def test_pendulum_anchor_and_duration():
    # 01:30 happens twice on 25 October; this anchor is the second one, 01:30 UTC.
    anchor = pendulum.datetime(2026, 10, 25, 1, 30, tz="UTC").in_timezone(
        "Europe/London"
    )
    table = WorkingTimeTimetable(
        pendulum.duration(hours=1),
        anchor=anchor,
        start=time(0),
        end=time(0),
        weekdays=range(7),
    )
    assert following(table, earliest=anchor) == (
        at(25, 1, 30, month=10),
        at(25, 2, 30, month=10),
    )
    assert table.serialize()["every"] == 3_600_000_000
    assert table.serialize()["anchor"] == "2026-10-25T01:30:00+00:00"


def test_end_of_the_supported_range_ends_the_schedule():
    end = datetime(9999, 12, 30, 23, tzinfo=UTC)
    assert following(daily(), earliest=end) is None
    assert following(hourly(), earliest=end) is None


@pytest.mark.parametrize("build", [daily, hourly])
def test_no_working_weekday_is_refused(build):
    with pytest.raises(NoWorkingTimeError):
        build(weekdays=[])


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        ((timedelta(0),), {"anchor": at(5)}),
        ((timedelta(hours=1),), {"anchor": datetime(2026, 1, 5)}),
    ],
)
def test_bad_working_time_arguments(args, kwargs):
    with pytest.raises(ValueError, match="must be"):
        WorkingTimeTimetable(*args, **kwargs)


def test_summary_and_description():
    assert daily().summary == "business days at 09:00:00 Europe/London"
    assert daily().description == (
        "At 09:00:00 on Mon, Tue, Wed, Thu, Fri, except 1 holidays, Europe/London"
    )
    assert hourly().summary == "every 3:00:00 of working time, UTC"
    assert hourly().description == (
        "Every 3:00:00 of working time, 09:00:00 to 17:00:00 "
        "on Mon, Tue, Wed, Thu, Fri, except 1 holidays, UTC"
    )


@pytest.mark.parametrize(
    "table",
    [
        daily(weekdays=[0, 2, 4]),
        hourly(start=time(8, 30), end=time(12), timezone="Asia/Kolkata"),
    ],
)
def test_serialize_round_trip(table):
    data = json.loads(json.dumps(table.serialize()))
    copy = type(table).deserialize(data)
    assert copy.serialize() == table.serialize()
    assert copy.description == table.description
    assert chain(copy, 5, at(2)) == chain(table, 5, at(2))


@pytest.mark.parametrize("table", [daily(), hourly()])
def test_airflow_finds_the_registered_plugin(table):
    try:
        from airflow.serialization.decoders import decode_timetable
        from airflow.serialization.encoders import encode_timetable
    except ImportError:  # Airflow 3.0 and 3.1
        from airflow.serialization.serialized_objects import (
            decode_timetable,
            encode_timetable,
        )

    copy = decode_timetable(encode_timetable(table))
    assert type(copy) is type(table)
    assert copy.serialize() == table.serialize()


@pytest.mark.parametrize("table", [daily(), hourly()])
def test_dag_accepts_the_timetable(table):
    assert DAG("example", schedule=table, start_date=at(1)).timetable is table

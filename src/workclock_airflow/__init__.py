# SPDX-FileCopyrightText: 2026 Karthik P
# SPDX-License-Identifier: MIT
"""Airflow timetables that schedule Dag runs in business time.

A run fires at the end of its data interval. The interval starts where the
previous one ended, so no time between two runs is left out.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, time, timedelta
from datetime import timezone as dt_timezone
from typing import Any
from zoneinfo import ZoneInfo

import pendulum
from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from workclock import (
    Holidays,
    NoWorkingTimeError,
    OutOfRangeError,
    Schedule,
    WorkDay,
)

__all__ = ["BusinessDayTimetable", "WorkclockPlugin", "WorkingTimeTimetable"]

_WEEK = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_TICK = timedelta(microseconds=1)


def _now() -> datetime:
    return datetime.now(dt_timezone.utc)


def _plain(dt: datetime) -> datetime:
    # workclock 0.5.0 fails on pendulum.DateTime, which Airflow passes in.
    return datetime.fromisoformat(dt.isoformat())


def _pendulum(dt: datetime) -> pendulum.DateTime:
    return pendulum.instance(dt.astimezone(dt_timezone.utc))


class _TickTimetable(Timetable):
    """Runs at a series of instants (ticks) that a subclass defines."""

    def __init__(
        self,
        start: time,
        end: time,
        weekdays: Iterable[int],
        holidays: Iterable[date],
        timezone: str,
    ) -> None:
        # workclock validates the dates, weekdays and zone.
        closed = Holidays(holidays)
        days = WorkDay(start, end, weekdays)
        self._schedule = Schedule([days, closed], time_zone=timezone)
        self._timezone = timezone
        self._weekdays = sorted({int(day) for day in days.days})
        self._holidays = sorted(closed.dates)

    def _next(self, after: datetime) -> datetime:
        """Return the first tick later than ``after``."""
        raise NotImplementedError

    def _prev(self, until: datetime) -> datetime | None:
        """Return the last tick not later than ``until``, if there is one."""
        raise NotImplementedError

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        """Return the next run, or None when no more runs can happen."""
        try:
            last = last_automated_data_interval
            earliest: datetime | None = restriction.earliest
            if not restriction.catchup:
                # Skip to the latest interval that has already ended.
                end = self._prev(_now())
                floor = None if end is None else self._prev(end - _TICK)
                if floor is not None and (earliest is None or floor > earliest):
                    earliest = floor
            first = None if earliest is None else self._next(earliest - _TICK)
            if last is None:
                if first is None:
                    return None
                start = first
            else:
                # The last end is not a tick if the schedule has changed.
                prev = self._prev(last.end)
                start = self._next(last.end) if prev is None else prev
                if start <= last.start:
                    start = self._next(start)
                if first is not None:
                    start = max(start, first)
            if restriction.latest is not None and start > restriction.latest:
                return None
            return DagRunInfo.interval(_pendulum(start), _pendulum(self._next(start)))
        except (NoWorkingTimeError, OutOfRangeError):
            return None

    def infer_manual_data_interval(self, *, run_after: datetime) -> DataInterval:
        """Return the last interval that had ended at ``run_after``."""
        end = self._prev(run_after)
        start = None if end is None else self._prev(end - _TICK)
        if end is None or start is None:
            return DataInterval.exact(_pendulum(run_after))
        return DataInterval(_pendulum(start), _pendulum(end))

    def serialize(self) -> dict[str, Any]:
        """Return the arguments as JSON-compatible values."""
        return {
            "weekdays": self._weekdays,
            "holidays": [day.isoformat() for day in self._holidays],
            "timezone": self._timezone,
        }

    def _calendar(self) -> str:
        days = ", ".join(_WEEK[day] for day in self._weekdays)
        return f"on {days}, except {len(self._holidays)} holidays, {self._timezone}"


class BusinessDayTimetable(_TickTimetable):
    """Run at one time of day on business days.

    A time that a DST change skips runs one offset later, and a time that
    happens twice runs the first time only.

    Args:
        at: Local wall-clock time of each run.
        holidays: Dates with no run.
        weekdays: Days of the week that are worked, 0 is Monday.
        timezone: IANA time zone name of ``at`` and ``holidays``.

    """

    def __init__(
        self,
        at: time,
        *,
        holidays: Iterable[date] = (),
        weekdays: Iterable[int] = range(5),
        timezone: str = "UTC",
    ) -> None:
        """Validate the arguments."""
        if at.tzinfo is not None:
            raise ValueError("at must be a naive time; use timezone for the zone")
        # The hours only decide which dates are business days.
        super().__init__(time(0), time(0), weekdays, holidays, timezone)
        self._at = at
        self.description = f"At {at} {self._calendar()}"

    def _at_on(self, day: date) -> datetime:
        local = datetime.combine(day, self._at, ZoneInfo(self._timezone))
        return local.astimezone(dt_timezone.utc)

    def _next(self, after: datetime) -> datetime:
        day = after.astimezone(ZoneInfo(self._timezone)).date()
        if not self._schedule.is_business_day(day) or self._at_on(day) <= after:
            day = self._schedule.add_business_days(day, 1)
        return self._at_on(day)

    def _prev(self, until: datetime) -> datetime:
        day = until.astimezone(ZoneInfo(self._timezone)).date()
        if not self._schedule.is_business_day(day) or self._at_on(day) > until:
            day = self._schedule.add_business_days(day, -1)
        return self._at_on(day)

    @property
    def summary(self) -> str:
        """Return the text of the Schedule column."""
        return f"business days at {self._at} {self._timezone}"

    def serialize(self) -> dict[str, Any]:
        """Return the arguments as JSON-compatible values."""
        return {"at": self._at.isoformat(), **super().serialize()}

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> BusinessDayTimetable:
        """Rebuild the timetable from `serialize` output."""
        return cls(
            time.fromisoformat(data["at"]),
            holidays=map(date.fromisoformat, data["holidays"]),
            weekdays=data["weekdays"],
            timezone=data["timezone"],
        )


class WorkingTimeTimetable(_TickTimetable):
    """Run each time a fixed amount of working time has passed.

    Working time is counted from ``anchor`` and carries over nights, weekends
    and holidays. The first run is ``every`` after ``anchor``.

    Args:
        every: Working time between two runs.
        anchor: Aware datetime where counting starts. There are no runs or
            data intervals before it.
        start: Local time the working day starts.
        end: Local time the working day ends. If not after ``start``, the
            shift ends on the next date.
        holidays: Dates on which no shift starts or runs.
        weekdays: Days of the week that are worked, 0 is Monday.
        timezone: IANA time zone name of the hours and ``holidays``.

    """

    def __init__(
        self,
        every: timedelta,
        *,
        anchor: datetime,
        start: time = time(9),
        end: time = time(17),
        holidays: Iterable[date] = (),
        weekdays: Iterable[int] = range(5),
        timezone: str = "UTC",
    ) -> None:
        """Validate the arguments."""
        if every <= timedelta(0):
            raise ValueError("every must be positive")
        if anchor.utcoffset() is None:
            raise ValueError("anchor must be an aware datetime")
        super().__init__(start, end, weekdays, holidays, timezone)
        self._every = every
        self._anchor = _plain(anchor).astimezone(dt_timezone.utc)
        self._start = start
        self._end = end
        self.description = (
            f"Every {every} of working time, {start} to {end} {self._calendar()}"
        )

    def _tick(self, number: int) -> datetime:
        return self._schedule.add(self._anchor, number * self._every)

    def _count(self, until: datetime) -> int:
        return self._schedule.between(self._anchor, _plain(until)) // self._every

    def _next(self, after: datetime) -> datetime:
        if after < self._anchor:
            return self._anchor
        return self._tick(self._count(after) + 1)

    def _prev(self, until: datetime) -> datetime | None:
        if until < self._anchor:
            return None
        return self._tick(self._count(until))

    @property
    def summary(self) -> str:
        """Return the text of the Schedule column."""
        return f"every {self._every} of working time, {self._timezone}"

    def serialize(self) -> dict[str, Any]:
        """Return the arguments as JSON-compatible values."""
        return {
            "every": self._every // _TICK,
            "anchor": self._anchor.isoformat(),
            "start": self._start.isoformat(),
            "end": self._end.isoformat(),
            **super().serialize(),
        }

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> WorkingTimeTimetable:
        """Rebuild the timetable from `serialize` output."""
        return cls(
            timedelta(microseconds=data["every"]),
            anchor=datetime.fromisoformat(data["anchor"]),
            start=time.fromisoformat(data["start"]),
            end=time.fromisoformat(data["end"]),
            holidays=map(date.fromisoformat, data["holidays"]),
            weekdays=data["weekdays"],
            timezone=data["timezone"],
        )


class WorkclockPlugin(AirflowPlugin):
    """Register the timetables with Airflow."""

    name = "workclock"
    timetables = [BusinessDayTimetable, WorkingTimeTimetable]  # noqa: RUF012

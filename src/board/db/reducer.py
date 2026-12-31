"""
Implements a M4 point reducer in pure Python to save bandwith: instead of
sending millions of points to the frontend, reduce it to some number (13,000)
and only then send them
"""

from array import array
from dataclasses import dataclass
from typing import Literal, cast

from board.api.history import Anomaly, ReducedSeries
from board.db.history_types import HistoryRow, SeriesId
from board.db.models import NonfiniteCode

type Kind = Literal[1, 2, 3]


@dataclass(slots=True)
class Span:
    first: int
    last: int
    count: int = 1


@dataclass(slots=True)
class FiniteObservation:
    first_id: int = 0
    last_id: int = 0
    first_x: int = 0
    first_y: float = 0.0
    last_x: int = 0
    last_y: float = 0.0


@dataclass(slots=True)
class BucketStats:
    low_id: int = 0
    high_id: int = 0
    low_x: int = 0
    low_y: float = float("inf")
    high_x: int = 0
    high_y: float = float("-inf")


class Reducer:
    """
    Single-pass state-machine over rows ordered by (series_id, step, id).
    Handles duplicate steps, M4/MinMax downsampling
    """

    def __init__(
        self, start: int, end: int, width: int, method: Literal["minmax", "m4"]
    ) -> None:
        self.series: dict[SeriesId, ReducedSeries] = {}
        self.anomalies: dict[SeriesId, list[Anomaly]] = {}
        self.start: int = start
        self.end: int = end
        self.width: int = width
        self.is_m4: bool = method == "m4"

        self._curr_series: int = -1
        self._prev_step: int = 0
        self._prev_value: float | None = None
        self._prev_kind: NonfiniteCode = 0
        self._held_id: int = 0
        self._curr_bucket: int = 0
        self._ids: list[int] = []
        self._anom: dict[Kind, Span] | None = None
        self._breaks: list[bool] = []
        self._gap = False

        # local variables bounded to downsampler algorithm
        self._has_finite: bool = False
        self._finite_obs: FiniteObservation = FiniteObservation()
        self._bkt_stats: BucketStats = BucketStats()
        self._xs: array[float] = array("d", [])
        self._ys: array[float] = array("d", [])

    def _dump_bucket(self) -> None:
        if self._has_finite:
            xs, ys, ids, breaks = self._xs, self._ys, self._ids, self._breaks
            obs, stats = self._finite_obs, self._bkt_stats
            lo = (stats.low_x, stats.low_y, stats.low_id)
            hi = (stats.high_x, stats.high_y, stats.high_id)
            if hi[0] < lo[0]:
                lo, hi = hi, lo

            picks = (
                (  # m4
                    # emit up to 4 points in strictly ascending X order without
                    # sorting
                    (obs.first_x, obs.first_y, obs.first_id),
                    lo,
                    hi,
                    (obs.last_x, obs.last_y, obs.last_id),
                )
                if self.is_m4
                # minmax
                # emit up to 2 points in strictly ascending X order without
                # sorting
                else (lo, hi)
            )

            anom_spans = tuple(self._anom.values()) if self._anom else ()
            gap = self._gap

            for x, y, id in picks:
                previous = xs[-1] if xs else None
                if previous == x:
                    continue

                if previous is not None:
                    has_gap = gap or (
                        bool(anom_spans)
                        and any(
                            span.first < x and span.last > previous
                            for span in anom_spans
                        )
                    )
                    breaks.append(has_gap)
                else:
                    breaks.append(False)

                xs.append(float(x))
                ys.append(y)
                ids.append(id)
                gap = False

            self._gap = False
            self._has_finite = False
            self._bkt_stats.low_y = float("inf")
            self._bkt_stats.high_y = float("-inf")

        if self._anom:
            series_id = self._curr_series
            bucket = self._curr_bucket
            for kind in sorted(self._anom):
                span = self._anom[kind]
                self.anomalies.setdefault(series_id, []).append(
                    Anomaly(
                        bucket=bucket,
                        kind=kind,
                        count=span.count,
                        first_step=span.first,
                        last_step=span.last,
                    )
                )

            self._gap = not self._xs or any(
                span.last > self._xs[-1] for span in self._anom.values()
            )
            self._anom.clear()

    def _consume(
        self, step: int, value: float | None, id: int, kind: Literal[0, 1, 2, 3]
    ) -> None:
        bucket = (step - self.start) // self.width
        if bucket != self._curr_bucket:
            self._dump_bucket()
            self._curr_bucket = bucket

        if kind == 0:
            value = cast(float, value)  # DB check constraint guarantees it's not None
            if not self._has_finite:
                self._has_finite = True
                self._finite_obs.first_x = step
                self._finite_obs.first_y = value
                self._finite_obs.first_id = id
            self._finite_obs.last_x = step
            self._finite_obs.last_y = value
            self._finite_obs.last_id = id

            if value < self._bkt_stats.low_y:
                self._bkt_stats.low_y = value
                self._bkt_stats.low_x = step
                self._bkt_stats.low_id = id
            if value > self._bkt_stats.high_y:
                self._bkt_stats.high_y = value
                self._bkt_stats.high_x = step
                self._bkt_stats.high_id = id
            return

        if self._anom is None:  # initialize only upon first anomaly in a bucket
            self._anom = {}
        rec = self._anom.get(kind)
        if rec is None:
            self._anom[kind] = Span(step, step, 1)
        else:
            rec.last = step
            rec.count += 1

    def _finish_series(self) -> None:
        self._consume(self._prev_step, self._prev_value, self._held_id, self._prev_kind)
        self._dump_bucket()

        series_id = self._curr_series
        self.series[series_id] = ReducedSeries(
            series_id=series_id,
            steps=self._xs,
            values=self._ys,
            ids=self._ids,
            break_before=self._breaks,
            anomalies=self.anomalies.get(series_id, []),
        )

    def feed_chunk(self, rows: list[HistoryRow]) -> None:
        """Process one batch streamed by fetchmany()"""
        curr_series = self._curr_series
        prev_step = self._prev_step
        held_id = self._held_id
        prev_value = self._prev_value
        prev_kind = self._prev_kind

        for series_id, step, point_id, value, nonfinite in rows:
            if series_id != curr_series:
                if curr_series != -1:
                    self._prev_step, self._held_id = prev_step, held_id
                    self._prev_value, self._prev_kind = prev_value, prev_kind
                    self._finish_series()
                    self._xs = array("d")
                    self._ys = array("d")
                    self._ids = []
                    self._breaks = []
                    self._gap = False
                curr_series = self._curr_series = series_id
                self._curr_bucket = (step - self.start) // self.width
            elif step != prev_step:
                self._consume(prev_step, prev_value, held_id, prev_kind)
            prev_step, held_id = step, point_id
            prev_value, prev_kind = value, nonfinite

        self._prev_step, self._held_id = prev_step, held_id
        self._prev_value, self._prev_kind = prev_value, prev_kind

    def finish(self) -> dict[SeriesId, ReducedSeries]:
        if self._curr_series != -1:
            self._finish_series()
            self._curr_series = -1
        return self.series

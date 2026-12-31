"""Tuple projection shared by the SQLite cursor and reducers."""

from board.db.models import NonfiniteCode

type SeriesId = int
type Step = int
type Id = int
type Value = float | None
type HistoryRow = tuple[SeriesId, Step, Id, Value, NonfiniteCode]

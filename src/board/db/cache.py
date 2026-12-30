from collections import OrderedDict
from uuid import UUID

type SeriesKey = tuple[UUID, str]


class SeriesIdCache:
    """
    Series names are immutable, so we can cache keys. This is a pretty viable
    optimization. Local to the worker
    """

    def __init__(self, capacity: int = 8192) -> None:
        if capacity < 1:
            raise ValueError("Cache capacity must be positive")
        self._capacity: int = capacity
        self._ids: OrderedDict[SeriesKey, int] = OrderedDict()

    def get(self, key: SeriesKey) -> int | None:
        series_id = self._ids.get(key)
        if series_id is not None:
            self._ids.move_to_end(key)
        return series_id

    def remember_committed(self, resolved: dict[SeriesKey, int]) -> None:
        for key, series_id in resolved.items():
            self._ids[key] = series_id
            self._ids.move_to_end(key)
            if len(self._ids) > self._capacity:
                self._ids.popitem(last=False)

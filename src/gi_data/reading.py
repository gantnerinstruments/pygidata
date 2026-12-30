"""Reads time series from GI.cloud, GI.bench and Q.core in the same way: `GIDataClient.read()` and `estimate()`.

The platforms reduce data differently. GI.cloud calculates averages, minima and maxima for fixed resolutions. GI.bench and
Q.core leave out samples when fewer points are requested, so peaks disappear and slow oscillations appear that do not exist.
Here they are asked for the statistics of every step instead, or all samples are read and reduced in Python.
"""
from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple, Union

import httpx
import numpy as np
import pandas as pd

from gi_data.mapping.enums import Resolution
from gi_data.mapping.models import BufferRequest, VarSelector
from gi_data.utils.logging import setup_module_logger

logger = setup_module_logger(__name__, level=logging.INFO)

MAX_VALUES = 20_000_000
MAX_MS = 4_102_444_800_000  # the year 2100: a measurement that was cut off while recording has no valid end
AGGREGATES = ("mean", "min", "max")
SHAPE = "lttb"

CLOUD_WIDTHS = (
    (Resolution.DAY, 86_400_000), (Resolution.HOUR, 3_600_000), (Resolution.QUARTER_HOUR, 900_000), (Resolution.MINUTE, 60_000),
    (Resolution.SECOND, 1000), (Resolution.HZ10, 100), (Resolution.HZ100, 10), (Resolution.KHZ, 1),
)
CLOUD_ROWS = 20_000  # averages per request, GI.cloud refuses more than 43,200
RAW_VALUES = 200_000  # samples per request
PARALLEL, BATCH = 8, 64  # statistics requests
ATTEMPTS = 4  # with parallel requests more than one can be refused
MISSING_ROWS = 4  # the newest rows of a measurement are not returned
NO_DATA = ("starttime invalid", "Invalid variable selection", "No data", "no data")
STATISTICS_FROM = 2000  # samples per step from which a request for statistics is faster than reading the samples
STEPS_MS = (
    *(base * 10 ** power for power in range(3) for base in (1, 2, 5)), 1000, 2000, 5000, 10_000, 15_000, 30_000,
    *(minutes * 60_000 for minutes in (1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720)), *(days * 86_400_000 for days in (1, 2, 5, 10, 30)),
)


@dataclass(frozen=True)
class ReadEstimate:
    """What a `read()` with the same arguments would load."""
    start: pd.Timestamp
    end: pd.Timestamp
    sample_rate_hz: float  # the highest one of the chosen variables, 0 when GI does not know it
    samples: int  # recorded samples of all variables in this time range
    rows: int
    values: int  # rows x columns of the result
    step: Optional[pd.Timedelta]  # None: every recorded sample
    loaded: int  # what is transferred or has to be read by the server sample by sample


class ReadTooLarge(ValueError):
    """The request exceeds `max_values`. `suggested_step` would fit."""

    def __init__(self, estimate: ReadEstimate, max_values: int, suggested_step: Optional[pd.Timedelta]):
        self.estimate, self.max_values, self.suggested_step = estimate, max_values, suggested_step
        hint = f" Use step='{_text(suggested_step)}' or longer, or a shorter time range." if suggested_step is not None else \
            " Choose a shorter time range or fewer variables."
        super().__init__(f"This request needs {max(estimate.values, estimate.loaded):,} values, more than the limit of "
                         f"{max_values:,}.{hint} A script can raise the limit with max_values.")


@dataclass(frozen=True)
class GISource:
    """A stream, a recording, or both with the same ID."""
    id: str
    name: str
    stream: bool  # GI.bench and Q.core keep only the newest data of a stream
    recorded: bool  # GI.bench and Q.core: in the data archive. False on GI.cloud, where every stream is permanent


@dataclass(frozen=True)
class SourceRange:
    """The recorded time of a source in epoch milliseconds. `end` is the last sample, on GI.cloud exact to a second."""
    start: float
    end: float
    sample_rate_hz: float


@dataclass
class ReadResult:
    frame: pd.DataFrame  # one column per variable, or (variable, aggregate). The index is the time in UTC
    units: Dict[str, str]
    step: Optional[pd.Timedelta]  # None: every recorded sample
    how: Union[str, Tuple[str, ...]]
    complete: bool = True  # False: GI returned less than it had announced, also after asking again


@dataclass(frozen=True)
class _Column:
    name: str
    sid: str
    vid: str
    unit: str = ""


@dataclass(frozen=True)
class _Part:
    """A stretch of a source without a gap that is known in advance."""
    sid: str
    domain: str  # cloud, buffer or history
    mid: Optional[str]
    start: float
    end: float
    rate: float

    def rows(self) -> int:
        return math.ceil((self.end - self.start) / 1000 * self.rate)


@dataclass
class _Plan:
    columns: List[_Column]
    parts: List[_Part]
    start: float
    end: float
    step: Optional[float]
    how: Tuple[str, ...]
    max_rows: Optional[int]


def columns_of(variables) -> List[_Column]:
    """`variables` as a list, or as {name: variable}. A name that exists twice gets a number."""
    named = variables.items() if isinstance(variables, Mapping) else [(None, variable) for variable in variables]
    columns, used = [], set()
    for wanted, variable in named:
        if isinstance(variable, VarSelector):
            sid, vid, name, unit = variable.SID, variable.VID, str(variable.VID), ""
        else:
            sid, vid, name, unit = variable.sid, variable.id, variable.name, getattr(variable, "unit", "") or ""
        if sid is None:
            raise ValueError(f"The variable {name} needs the ID of its source")
        base = name = str(wanted or name)
        number = 2
        while name in used:
            name, number = f"{base} ({number})", number + 1
        used.add(name)
        columns.append(_Column(name, str(sid), str(vid), unit))
    if not columns:
        raise ValueError("Choose at least one variable")
    return columns


def _ms(value) -> Optional[float]:
    """Epoch milliseconds of a number, a text or a datetime. Without a time zone it is UTC."""
    if value is None:
        return None
    if isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, bool):
        return float(value)
    stamp = pd.Timestamp(value)
    stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp
    return stamp.timestamp() * 1000


def _step_ms(step) -> Optional[float]:
    if step is None:
        return None
    milliseconds = pd.Timedelta(step).total_seconds() * 1000
    if milliseconds <= 0:
        raise ValueError("step must be longer than 0")
    return milliseconds


def _text(step: pd.Timedelta) -> str:
    milliseconds = round(step.total_seconds() * 1000, 3)
    for size, unit in ((86_400_000, "d"), (3_600_000, "h"), (60_000, "min"), (1000, "s")):
        if milliseconds % size == 0:
            return f"{milliseconds / size:g}{unit}"
    return f"{milliseconds:g}ms"


def _delta(step: Optional[float]) -> Optional[pd.Timedelta]:
    return None if step is None else pd.Timedelta(milliseconds=step)


class Reader:
    """Belongs to one client. `run` executes one or several requests, so other threads can use the client in between."""

    def __init__(self, drivers: Mapping[str, Any], run: Callable):
        self.buffer, self.history = drivers["buffer"], drivers["history"]
        self.run = run
        self.cloud = self.buffer.name == "cloud_gql"
        self.complete = True

    # ---- sources

    def sources(self) -> List[GISource]:
        streams = {str(one.id): one.name for one in self.run(self.buffer.list_buffer_sources())}
        recorded = {} if self.cloud else {str(one.id): one.name for one in self.run(self.history.list_buffer_sources())}
        return [GISource(sid, name, sid in streams, sid in recorded) for sid, name in {**recorded, **streams}.items()]

    def variables(self, sid: str) -> list:
        """Of the stream, otherwise of the newest recording."""
        try:
            found = self.run(self.buffer.list_buffer_variables(sid))
        except httpx.HTTPStatusError as error:
            if self.cloud or error.response.status_code not in (404, 409):
                raise
            found = []
        return found or ([] if self.cloud else self.run(self.history.list_buffer_variables(sid)))

    def time_range(self, sid: str) -> Optional[SourceRange]:
        parts = self._find(sid, None, None, None, None if self.cloud else True)
        if not self.cloud:
            parts += self._find(sid, None, None, None, False)
        if not parts:
            return None
        end = max(part.end - (1000 if self.cloud else 1000 / (part.rate or 1000)) for part in parts)
        return SourceRange(min(part.start for part in parts), end, max(part.rate for part in parts))

    # ---- planning

    def plan(self, variables, start, end, last, measurement, step, how, max_rows, archive, max_values) -> Tuple[_Plan, ReadEstimate]:
        columns = columns_of(variables)
        how = (how,) if isinstance(how, str) else tuple(how)
        if not how or (SHAPE in how and how != (SHAPE,)) or any(one not in (*AGGREGATES, SHAPE) for one in how):
            raise ValueError(f"how must be '{SHAPE}' or of {', '.join(AGGREGATES)}")
        if how == (SHAPE,):
            if self.cloud:
                raise NotImplementedError("GI.cloud has no LTTB. Use how=('min', 'max') to keep the peaks")
            if not max_rows or step is not None:
                raise ValueError("how='lttb' needs max_rows and no step")
        if measurement is not None and (start is not None or end is not None or last is not None):
            raise ValueError("Choose a measurement or a time range")
        if last is not None and (start is not None or end is not None):
            raise ValueError("Choose last, or start and end")

        sids = list(dict.fromkeys(column.sid for column in columns))
        begin, until = _ms(start), _ms(end)
        if measurement is not None:
            chosen = list(measurement) if isinstance(measurement, (list, tuple)) else [measurement]
            parts = [self._part_of(one, sids) for one in chosen]
        else:
            parts = [part for sid in sids for part in self._find(sid, begin, until, last, archive)]
        if last is not None and parts:
            until = max(part.end for part in parts)
            begin = until - _step_ms(last)
        begin = min((part.start for part in parts), default=0) if begin is None else begin
        until = max((part.end for part in parts), default=begin) if until is None else until
        parts = [_Part(part.sid, part.domain, part.mid, max(part.start, begin), min(part.end, until), part.rate) for part in parts]
        parts = [part for part in parts if part.end > part.start]

        plan = _Plan(columns, parts, begin, until, _step_ms(step), how, max_rows)
        if step is None and max_rows and how != (SHAPE,) and self._rows(plan) > max_rows:
            plan.step = self._fitting(plan, lambda candidate: self._rows(candidate) <= max_rows) or (until - begin) / max_rows
        return plan, self._estimate(plan, max_values)

    def _part_of(self, measurement, sids: Sequence[str]) -> _Part:
        sid = str(measurement.source_id)
        if sid not in sids:
            raise ValueError(f"The measurement {measurement.id} belongs to another source than the variables")
        rate = max(measurement.sample_rate_hz, 0)
        end = measurement.last_ts
        if not 0 < end < MAX_MS:
            end = pd.Timestamp.now("UTC").timestamp() * 1000 if self.cloud else self._last_row(sid, str(measurement.id), measurement.absolute_start)
        end += 1000 if self.cloud else 1000 / (rate or 1000)  # GI.cloud only knows the second of the last sample
        return _Part(sid, "cloud" if self.cloud else "history", str(measurement.id), measurement.absolute_start, end, rate)

    def _last_row(self, sid: str, mid: str, start: float) -> float:
        """The end of a measurement that was cut off. First about, then exactly."""
        part, column = _Part(sid, "history", mid, start, start, 0), _Column("value", sid, str(self.variables(sid)[0].id))
        end = pd.Timestamp.now("UTC").timestamp() * 1000
        for _ in range(2):
            rows = self.run(self._local_rows(part, [column], start, end, RAW_VALUES, MISSING_ROWS + 1))
            if len(rows) < 2:
                break
            start, end = float(rows.index[-1]), float(rows.index[-1]) + 2 * float(rows.index[-1] - rows.index[-2])
        self.complete = True
        return start

    def _find(self, sid: str, start: Optional[float], end: Optional[float], last, archive: Optional[bool]) -> List[_Part]:
        if self.cloud:
            found = self.run(self.history.list_measurements(sid, start=start and int(start), end=end and math.ceil(end), limit=10_000))
            # Without the ID: samples of a time range, whatever measurement they belong to
            return [_Part(part.sid, "cloud", None, part.start, part.end, part.rate) for part in (self._part_of(one, [sid]) for one in found)]
        stream = next((one for one in self.run(self.buffer.list_buffer_sources()) if str(one.id) == sid), None)
        if stream is not None and not stream.last_ts:
            stream = None
        whole = None
        if stream is not None:
            rate = max(stream.sample_rate_hz, 0)
            whole = _Part(sid, "buffer", None, stream.first_ts, stream.last_ts + 1000 / (rate or 1000), rate)
        if archive is False or (archive is None and whole and (last is not None and whole.end - _step_ms(last) >= whole.start or
                                                               start is not None and start >= whole.start)):
            return [whole] if whole else []
        try:
            found = self.run(self.history.list_measurements(sid, start=start and int(start), end=end and math.ceil(end), order="ASC"))
        except httpx.HTTPStatusError:  # never recorded
            found = []
        parts = [self._part_of(one, [sid]) for one in found]
        recorded = max((part.end for part in parts), default=0)
        if whole and archive is None and whole.end > recorded:  # the recording ended earlier, or there is none
            parts.append(_Part(sid, "buffer", None, max(whole.start, recorded), whole.end, whole.rate))
        return parts

    def _rows(self, plan: _Plan) -> int:
        """Of the sources together: their times are usually different."""
        if plan.step is None:
            return sum(part.rows() for part in plan.parts)
        return min(math.ceil((plan.end - plan.start) / plan.step) + 1, sum(part.rows() for part in plan.parts) or 10 ** 12) if plan.parts else 0

    def _fitting(self, plan: _Plan, fits: Callable[[_Plan], bool]) -> Optional[float]:
        for step in STEPS_MS:
            candidate = _Plan(plan.columns, plan.parts, plan.start, plan.end, float(step), plan.how, plan.max_rows)
            if fits(candidate):
                return float(step)
        return None

    def _estimate(self, plan: _Plan, max_values: Optional[int]) -> ReadEstimate:
        count = {sid: sum(column.sid == sid for column in plan.columns) for sid in {column.sid for column in plan.columns}}
        samples = sum(part.rows() * count[part.sid] for part in plan.parts)
        rows = min(plan.max_rows, self._rows(plan)) if plan.how == (SHAPE,) else self._rows(plan)
        reduced = plan.step is not None or plan.how == (SHAPE,)
        values = rows * len(plan.columns) * (len(plan.how) if plan.step is not None else 1)
        loaded = 0
        if not reduced:
            loaded = samples
        elif plan.step is not None:
            for part in plan.parts:
                if self.cloud and self._cloud_width(plan.step)[1] < 1000 or not self.cloud and self._reads_samples(part, plan.step):
                    loaded += part.rows() * count[part.sid]
        return ReadEstimate(pd.Timestamp(plan.start, unit="ms", tz="UTC"), pd.Timestamp(plan.end, unit="ms", tz="UTC"),
                            max((part.rate for part in plan.parts), default=0), samples, rows, values, _delta(plan.step), loaded)

    def check(self, plan: _Plan, estimate: ReadEstimate, max_values: Optional[int]) -> None:
        if max_values is None or max(estimate.values, estimate.loaded) <= max_values:
            return

        def fits(candidate):
            size = self._estimate(candidate, max_values)
            return max(size.values, size.loaded) <= max_values
        raise ReadTooLarge(estimate, max_values, None if plan.how == (SHAPE,) else _delta(self._fitting(plan, fits)))

    # ---- reading

    def read(self, plan: _Plan, on_progress: Optional[Callable[[float], None]]) -> ReadResult:
        # An interval is a column of numpy arrays per aggregate, `None` stands for the samples themselves
        jobs = [(part, [column for column in plan.columns if column.sid == part.sid]) for part in plan.parts]
        total = sum(part.end - part.start for part, _ in jobs) or 1
        done = 0.0

        def progress(milliseconds: float) -> None:
            nonlocal done
            done += milliseconds
            if on_progress:
                on_progress(min(done / total, 1.0))

        by_source: Dict[str, List[pd.DataFrame]] = {}
        for part, columns in jobs:
            if plan.how == (SHAPE,):
                pieces = self._shape(part, columns, plan, progress)
            elif self.cloud:
                pieces = self._cloud(part, columns, plan, progress)
            elif plan.step is None or self._reads_samples(part, plan.step):
                pieces = self._local_samples(part, columns, plan, progress)
            else:
                pieces = self._local_statistics(part, columns, plan, progress)
            by_source.setdefault(part.sid, []).extend(piece for piece in pieces if len(piece))
        if on_progress and done < total:
            on_progress(1.0)

        frames = [self._joined(pieces, plan) for pieces in by_source.values() if pieces]
        names = [(column.name, one) for column in plan.columns for one in plan.how] if plan.step is not None and len(plan.how) > 1 else \
            [column.name for column in plan.columns]
        frame = pd.concat(frames, axis=1).sort_index() if frames else pd.DataFrame(index=pd.DatetimeIndex([], tz="UTC"), dtype=float)
        if plan.step is not None and len(plan.how) == 1 and frames:
            frame.columns = frame.columns.get_level_values(0)
        frame = frame.reindex(columns=pd.MultiIndex.from_tuples(names) if names and isinstance(names[0], tuple) else names)
        frame.index.name = "time"
        how = plan.how if len(plan.how) > 1 else plan.how[0]
        return ReadResult(frame, {column.name: column.unit for column in plan.columns}, _delta(plan.step), how, self.complete)

    def _joined(self, pieces: List[pd.DataFrame], plan: _Plan) -> pd.DataFrame:
        table = pd.concat(pieces)
        if plan.step is None:
            return table[~table.index.duplicated()].sort_index()
        return _final(table, plan)

    # ---- GI.bench and Q.core

    @staticmethod
    def _reads_samples(part: _Part, step: float) -> bool:
        return part.rate * step / 1000 < STATISTICS_FROM

    def _driver(self, part: _Part):
        return self.buffer if part.domain == "buffer" else self.history

    @staticmethod
    def _selectors(part: _Part, columns: Sequence[_Column]) -> List[VarSelector]:
        selector = "latest" if part.domain == "buffer" else f"mid:{part.mid}"
        return [VarSelector(SID=part.sid, VID=column.vid, Selector=selector) for column in columns]

    async def _ask(self, url: str, body: dict) -> Optional[httpx.Response]:
        """None when there is no data in the time range.

        After a request up to the end of a measurement GI refuses the next one, whatever it asks for. The one after that is
        accepted, so only a repeated refusal means that there is no data.
        """
        refused = None
        for attempt in range(ATTEMPTS):
            try:
                return await self.buffer.http.post(url, json=body)
            except httpx.HTTPStatusError as error:
                if error.response.status_code != 409:
                    raise
                refused = error
        if any(text in refused.response.text for text in NO_DATA):
            return None
        raise refused

    async def _local_rows(self, part: _Part, columns, start: float, end: float, points: int, expected: int, kind: str = "equidistant"):
        """The rows of a time range. Now and then GI answers without data although there is some, so they are counted."""
        best = pd.DataFrame()
        for attempt in range(ATTEMPTS):
            rows = await self._local_request(part, columns, start, end, points, kind)
            if len(rows) > len(best) or not attempt:
                best = rows
            if len(best) >= expected - MISSING_ROWS:
                return best
        self.complete = False
        logger.warning("Only %d of %d rows of the source %s arrived", len(best), expected, part.sid)
        return best

    async def _local_request(self, part: _Part, columns, start: float, end: float, points: int, kind: str):
        """The rows of one request, for LTTB with the time of their bucket."""
        body = BufferRequest(Start=start, End=end, Variables=self._selectors(part, columns), Points=points, Type=kind)
        answer = await self._ask(f"/{part.domain}/data", body.model_dump(by_alias=True, mode="json"))
        if answer is None or answer.text.rstrip().endswith('"Data":'):
            return pd.DataFrame()
        found = answer.json().get("Data") or []
        frames = []
        for item in found if isinstance(found, list) else [found]:
            series = item.get("TimeSeries") or {}
            values = series.get("Values") or []
            if not values or not values[0]:
                continue
            times = series["Start"] + np.arange(len(values[0])) * series["Delta"]
            frames.append(pd.DataFrame({column.name: np.array(one, dtype=float) for column, one in zip(columns, values)}, index=times))
        return pd.concat(frames) if frames else pd.DataFrame()

    def _local_samples(self, part: _Part, columns, plan: _Plan, progress):
        if not part.rate:
            raise ValueError(f"GI does not know the sample rate of the source {part.sid}")
        period = 1000 / part.rate
        length = max(1, RAW_VALUES // len(columns)) * period
        if plan.step:
            length = max(1, round(length / plan.step)) * plan.step  # a step is never divided
        begin = part.start if not plan.step else math.floor(part.start / plan.step) * plan.step
        while begin < part.end:
            until = begin + length
            start, end = max(begin, part.start), min(until, part.end)
            # The last rows of a request can be missing: ask for some more
            expected = math.floor((end - start) / period)
            rows = self.run(self._local_rows(part, columns, start, end + 4 * period, expected + 100, expected))
            if len(rows):
                rows = rows[(rows.index >= start - period / 100) & (rows.index < end - period / 100)]
                rows.index = _index(rows.index)
                yield _aggregated(rows, plan) if plan.step else rows
            progress(end - start)
            begin = until

    async def _statistics(self, part: _Part, columns, start: float, end: float) -> Optional[list]:
        url = "/buffer/statistics" if part.domain == "buffer" else "/history/data/statistics"
        body = {"Start": start, "End": end, "Precision": "9",
                "Variables": [one.model_dump(mode="json") for one in self._selectors(part, columns)]}
        answer = await self._ask(url, body)
        if answer is None:
            return None
        found = answer.json()["Data"]
        return (found[0] if isinstance(found, list) else found)["Variables"]

    def _local_statistics(self, part: _Part, columns, plan: _Plan, progress):
        first = math.floor(part.start / plan.step)
        steps = np.arange(first, math.ceil(part.end / plan.step))
        period = 1000 / part.rate

        async def one(gate, step):
            start, end = max(step * plan.step, part.start), min((step + 1) * plan.step, part.end)
            if end - start < period:
                return None
            async with gate:
                values = await self._statistics(part, columns, start, end)
            if values is None:
                self.complete = False
            return values and (step, (end - start) / period, values)

        async def batch(chosen):
            gate = asyncio.Semaphore(PARALLEL)
            return await asyncio.gather(*(one(gate, step) for step in chosen))

        for offset in range(0, len(steps), BATCH):
            chosen = steps[offset:offset + BATCH]
            found = [row for row in self.run(batch(chosen)) if row]
            if found:
                index = _index([step * plan.step for step, _, _ in found])
                table = {}
                for position, column in enumerate(columns):
                    table[(column.name, "count")] = [count for _, count, _ in found]
                    for ours, theirs in (("mean", "avg"), ("min", "min"), ("max", "max")):
                        table[(column.name, ours)] = [float(values[position][theirs]) for _, _, values in found]
                yield pd.DataFrame(table, index=index, dtype=float)
            progress(len(chosen) * plan.step)

    def _shape(self, part: _Part, columns, plan: _Plan, progress):
        whole = sum(one.end - one.start for one in plan.parts if one.sid == part.sid)
        points = max(3, round(plan.max_rows * (part.end - part.start) / whole))
        rows = self.run(self._local_rows(part, columns, part.start, part.end, points, min(points, part.rows()), SHAPE))
        if len(rows):
            rows = rows[rows.index < part.end]
            rows.index = _index(rows.index)
            yield rows
        progress(part.end - part.start)

    # ---- GI.cloud

    @staticmethod
    def _cloud_width(step: float) -> Tuple[Resolution, int]:
        """The coarsest resolution that `step` is a multiple of."""
        for resolution, width in CLOUD_WIDTHS:
            if step >= width and abs(step / width - round(step / width)) < 1e-9:
                return resolution, width
        raise ValueError("GI.cloud supports steps of whole milliseconds")

    def _cloud(self, part: _Part, columns, plan: _Plan, progress):
        fields = self.run(self.buffer._vid_to_fieldnames(part.sid, [column.vid for column in columns]))
        raw = plan.step is None
        if raw:
            length = max(1000.0, RAW_VALUES / len(columns) / (part.rate or 1) * 1000)
        else:
            resolution, width = self._cloud_width(plan.step)
            length = max(1, CLOUD_ROWS * width // plan.step) * plan.step
        begin = part.start if raw else math.floor(part.start / plan.step) * plan.step
        while begin < part.end:
            end = min(begin + length, math.ceil(part.end) if raw else math.ceil(part.end / plan.step) * plan.step)
            rows = self.run(self._cloud_samples(part, columns, fields, begin, end) if raw else
                            self._cloud_averages(part, columns, fields, begin, end, resolution))
            if len(rows):
                yield rows if raw else _combined(rows, plan.step)
            progress(min(end, part.end) - max(begin, part.start))
            begin = end

    async def _cloud_samples(self, part: _Part, columns, fields, start: float, end: float) -> pd.DataFrame:
        names = '", "'.join(fields)
        found = await self.buffer._gql(f'{{ Raw(columns: ["ts", "nanos", "{names}"], sid: "{part.sid}", '
                                       f'from: {math.floor(start)}, to: {math.ceil(end)}) {{ data }} }}')
        rows = (found.get("Raw") or {}).get("data") or []
        if not rows:
            return pd.DataFrame()
        table = np.array(rows, dtype=float)
        times = table[:, 0].astype("int64") * 1_000_000 + table[:, 1].astype("int64")
        return pd.DataFrame(table[:, 2:], columns=[column.name for column in columns], index=pd.to_datetime(times, utc=True))

    async def _cloud_averages(self, part: _Part, columns, fields, start: float, end: float, resolution: Resolution) -> pd.DataFrame:
        only = f', mid: "{part.mid}"' if part.mid else ""
        chosen = " ".join(f"{field} {{ avg min max n }}" for field in fields)
        found = (await self.buffer._gql(f'{{ analytics(from: {int(start)}, to: {int(end)}, resolution: {resolution.value}, '
                                        f'sid: "{part.sid}"{only}) {{ ts {chosen} }} }}'))["analytics"]
        if not found["ts"]:
            return pd.DataFrame()
        table = {}
        for column, field in zip(columns, fields):
            means = np.array(found[field]["avg"], dtype=float)
            counts = np.array(found[field].get("n") or [1] * len(means), dtype=float)
            table[(column.name, "count")] = np.where(np.isnan(means), 0, np.nan_to_num(counts, nan=1))
            for ours, theirs in (("mean", "avg"), ("min", "min"), ("max", "max")):
                table[(column.name, ours)] = np.array(found[field][theirs], dtype=float)
        return pd.DataFrame(table, index=_index(found["ts"]))


def _index(milliseconds) -> pd.DatetimeIndex:
    """GI returns times as floating point numbers: they are exact to about a microsecond."""
    return pd.to_datetime(np.round(np.asarray(milliseconds, dtype=float) * 1000).astype("int64") * 1000, utc=True)


def _steps(index: pd.DatetimeIndex, step: float) -> pd.DatetimeIndex:
    nanos = round(step * 1_000_000)
    return pd.to_datetime(index.as_unit("ns").asi8 // nanos * nanos, utc=True)


def _aggregated(rows: pd.DataFrame, plan: _Plan) -> pd.DataFrame:
    """The samples of every step as (variable, count | mean | min | max)."""
    grouped = rows.groupby(_steps(rows.index, plan.step))
    table = grouped.agg(["count", "mean", "min", "max"])
    return table.astype(float)


def _combined(table: pd.DataFrame, step: float) -> pd.DataFrame:
    """Rows of the same step become one. The mean is weighted with the counts."""
    keys = _steps(table.index, step)
    if keys.is_unique:
        return table.set_axis(keys)
    result = {}
    for name in dict.fromkeys(table.columns.get_level_values(0)):
        counts, means = table[(name, "count")].to_numpy(), table[(name, "mean")].to_numpy()
        weights = np.where(np.isnan(means), 0, counts)
        sums = pd.DataFrame({"weight": weights, "sum": np.nan_to_num(means) * weights}).groupby(keys).sum()
        result[(name, "count")] = sums["weight"]
        result[(name, "mean")] = (sums["sum"] / sums["weight"].where(sums["weight"] > 0))
        result[(name, "min")] = table[(name, "min")].groupby(keys).min()
        result[(name, "max")] = table[(name, "max")].groupby(keys).max()
    return pd.DataFrame(result)


def _final(table: pd.DataFrame, plan: _Plan) -> pd.DataFrame:
    """A step can be divided between two measurements. Steps without a value are left out."""
    table = _combined(table, plan.step).sort_index()
    names = list(dict.fromkeys(table.columns.get_level_values(0)))
    return table[[(name, one) for name in names for one in plan.how]].dropna(how="all")

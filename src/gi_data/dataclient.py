# src/src/dataclient.py
from __future__ import annotations

import asyncio
import inspect
import logging
import threading
from typing import Callable, Any, Dict, List, Optional, Tuple, Union, Type, Iterable
from uuid import UUID

import nest_asyncio
import pandas as pd
import atexit

from gi_data.drivers.base import BaseDriver
from gi_data.drivers.cloud_gql import CloudGQLDriver
from gi_data.drivers.kafka_stream import KafkaStreamDriver
from gi_data.drivers.local_http import HTTPTimeSeriesDriver
from gi_data.drivers.ws_stream import WebSocketDriver
from gi_data.infra.auth import AuthManager
from gi_data.infra.http import AsyncHTTP
from gi_data.mapping.enums import Resolution, DataType, DataFormat
from gi_data.mapping.models import (GIStream, GIStreamVariable,
                                    GIOnlineVariable, VarSelector,
                                    CSVSettings, LogSettings,
                                    CSVImportSettings, GIHistoryMeasurement)
from gi_data.utils.logging import setup_module_logger
from gi_data.reading import MAX_VALUES, GISource, Reader, ReadEstimate, ReadResult, SourceRange

logger = setup_module_logger(__name__, level=logging.DEBUG)
PACKAGE_PREFIX = "gi_data"
# ------------------------------------------------------------------ #
# helpers                                                            #
# ------------------------------------------------------------------ #


_SYNC_LOOP: asyncio.AbstractEventLoop | None = None
_SYNC_LOCK = threading.RLock()  # the loop belongs to the whole process, but only one thread can run it


def _get_or_create_sync_loop() -> asyncio.AbstractEventLoop:
    global _SYNC_LOOP

    if _SYNC_LOOP is None or _SYNC_LOOP.is_closed():
        if hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

        _SYNC_LOOP = asyncio.new_event_loop()
        asyncio.set_event_loop(_SYNC_LOOP)

    return _SYNC_LOOP


def _to_task(fut, as_task, loop):
    if not as_task or isinstance(fut, asyncio.Task):
        return fut
    return loop.create_task(fut)


def _run(fut, as_task: bool = True):
    """
    Run an awaitable from synchronous code.

    - If we're already inside a running loop (e.g. Jupyter), use nest_asyncio and run on it.
    - Otherwise, reuse a single dedicated sync loop for the whole process.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        with _SYNC_LOCK:
            loop = _get_or_create_sync_loop()
            return loop.run_until_complete(_to_task(fut, as_task, loop))
    else:
        nest_asyncio.apply(loop)
        return loop.run_until_complete(_to_task(fut, as_task, loop))


def _close_sync_loop() -> None:
    global _SYNC_LOOP
    if _SYNC_LOOP is not None and not _SYNC_LOOP.is_closed():
        try:
            _SYNC_LOOP.stop()
        finally:
            _SYNC_LOOP.close()
    _SYNC_LOOP = None


atexit.register(_close_sync_loop)


class GIDataClient:
    """
    High-level synchronous interface for GI Data-API.
    """

    def __init__(
            self,
            base_url: str,
            *,
            username: Optional[str] = None,
            password: Optional[str] = None,
            access_token: Optional[str] = None,
            driver_cls: Type = HTTPTimeSeriesDriver,
            driver_kwargs: Optional[dict] = None,
    ) -> None:
        self._kafka = None
        self._auth = AuthManager(base_url, username, password, access_token=access_token)
        self._http = AsyncHTTP(base_url, self._auth)

        driver_kwargs = driver_kwargs or {}

        # ------------------------------------------------------------------
        # driver factory that only passes supported ctor-arguments
        # ------------------------------------------------------------------
        def _build_driver(domain: str):
            sig = inspect.signature(driver_cls)  # ctor signature
            kw: Dict[str, Any] = {"client_id": None, **driver_kwargs}

            # only add "domain" if the driver accepts it
            if "domain" in sig.parameters:
                kw["domain"] = domain

            kw = {k: v for k, v in kw.items() if k in sig.parameters}
            return driver_cls(self._auth, self._http, **kw)

        # domain drivers
        cloud_env = self._auth.is_cloud_environment()

        buffer_driver = CloudGQLDriver(self._auth, self._http) if cloud_env \
            else HTTPTimeSeriesDriver(self._auth, self._http, None, "buffer")

        history_driver = CloudGQLDriver(self._auth, self._http) if cloud_env \
            else HTTPTimeSeriesDriver(self._auth, self._http, None, "history")

        self._drivers: Dict[str, BaseDriver] = {
            "buffer": buffer_driver,  # ← cloud => GQL Raw
            "history": history_driver,
        }

        self._ws_driver: Optional[WebSocketDriver] = None

    # --------------------------- online ------------------------------ #
    def list_variables(self) -> List[GIOnlineVariable]:
        return _run(self._drivers["buffer"].list_variables())

    def read_online(self, var_ids: List[UUID]) -> Dict[UUID, float]:
        return _run(self._drivers["buffer"].read(var_ids))

    def write_online(self, mapping: Dict[UUID, float]) -> None:
        _run(self._drivers["buffer"].write(mapping))

    # --------------------------- buffer ------------------------------ #
    def list_buffer_sources(self) -> List[GIStream]:
        return _run(self._drivers["buffer"].list_buffer_sources())

    def list_buffer_variables(self, source_id: Union[UUID, int]) -> List[GIStreamVariable]:
        return _run(self._drivers["buffer"].list_buffer_variables(source_id))

    def real_last_ts(self, source_id: Union[str, UUID, int]) -> Optional[int]:
        """Exact end timestamp (epoch ms) of a cloud stream, unlike the estimated `GIStream.last_ts`.

        Reads the latest packet from Kafka itself, so it is slower. Returns None for an
        empty stream. Temporary workaround until the backend provides the end timestamp.
        """
        driver = self._drivers["buffer"]
        if not isinstance(driver, CloudGQLDriver):
            raise NotImplementedError("real_last_ts is only available on cloud")
        return _run(driver.real_last_ts(source_id))

    def fetch_buffer(
            self,
            selectors: List[VarSelector],
            *,
            start_ms: float = -20_000,
            end_ms: float = 0,
            points: Optional[int] = None,
            resolution: Optional[Resolution] = None,
    ) -> pd.DataFrame:
        """Fetch buffer data with an approximate point budget (default 2048).

        Since we do NOT have LTTB on cloud:
        On cloud, use resolution like Resolution.RAW
        points will only convert the the next near resolution
        """
        return _run(
            self._drivers["buffer"].fetch_buffer(
                selectors, start_ms=start_ms, end_ms=end_ms, points=points,
                resolution=resolution,
            )
        )

    # --------------------------- history ----------------------------- #

    def list_history_sources(self) -> List[GIStream]:
        return _run(self._drivers["history"].list_buffer_sources())

    def list_history_variables(self, source_id: Union[UUID, int]):
        return _run(self._drivers["history"].list_buffer_variables(source_id))

    def list_history_measurements(
            self,
            source_id: Union[str, int, UUID],
            *,
            start: Optional[int] = None,
            end: Optional[int] = None,
            order: str = "DESC",
            limit: Optional[int] = None,
            measurements: Optional[Iterable[Union[str, UUID]]] = None,
            add_var_mapping: bool = True,
            add_meas_metadata: bool = False,
            meas_metadata_filter: Optional[List[dict]] = None,
    ) -> List[GIHistoryMeasurement]:

        result = _run(
            self._drivers["history"].list_measurements(
                source_id,
                start=start,
                end=end,
                order=order,
                limit=limit,
                measurements=measurements,
                add_var_mapping=add_var_mapping,
                add_meas_metadata=add_meas_metadata,
                meas_metadata_filter=meas_metadata_filter,
            )
        )

        # Attach client to enable selected_meas.vars lazy variable resolution
        return [m.attach_client(self) for m in result]

    def get_measurements(self) -> List[GIHistoryMeasurement]:
        result = _run(self._drivers["history"].get_measurements())
        return [m.attach_client(self) for m in result]

    def get_measurement(self, measurement_id: Union[str, UUID]) -> Optional[GIHistoryMeasurement]:
        m = _run(self._drivers["history"].get_measurement(measurement_id))
        return m.attach_client(self) if m else None

    def get_measurements_advanced(
            self,
            *,
            start: Optional[int] = None,
            end: Optional[int] = None,
            order: str = "DESC",
            limit: Optional[int] = None,
            measurements: Optional[Iterable[Union[str, UUID]]] = None,
            add_var_mapping: bool = True,
            add_meas_metadata: bool = False,
            meas_metadata_filter: Optional[List[dict]] = None,
    ) -> List[GIHistoryMeasurement]:
        result = _run(
            self._drivers["history"].get_measurements_advanced(
                start=start, end=end, order=order, limit=limit,
                measurements=measurements,
                add_var_mapping=add_var_mapping,
                add_meas_metadata=add_meas_metadata,
                meas_metadata_filter=meas_metadata_filter,
            )
        )
        return [m.attach_client(self) for m in result]

    def delete_measurement(self, measurement_id: Union[str, UUID]) -> None:
        _run(self._drivers["history"].delete_measurement(measurement_id))

    def add_measurement_metadata(
            self,
            measurement_id: Union[str, UUID],
            *,
            meas_name: Optional[str] = None,
            metadata: Optional[List[dict]] = None,
    ) -> None:
        _run(
            self._drivers["history"].add_measurement_metadata(
                measurement_id, meas_name=meas_name, metadata=metadata
            )
        )

    def delete_measurement_metadata(self, measurement_id: Union[str, UUID]) -> None:
        _run(self._drivers["history"].delete_measurement_metadata(measurement_id))

    def fetch_history(
            self,
            selectors: List[VarSelector],
            measurement_id: UUID,
            *,
            start_ms: float = 0,
            end_ms: float = 0,
            points: Optional[int] = None,
            resolution: Optional[Resolution] = None,
    ) -> pd.DataFrame:
        """Fetch history with the same points/resolution controls as fetch_buffer.

        Cloud resolution selects server averages (RAW/NANOS selects original
        samples), without local thinning. Cloud ignores measurement_id.
        Omitting both controls retains the default 2048-point budget.
        """
        return _run(
            self._drivers["history"].fetch_history(
                selectors,
                measurement_id=measurement_id,
                start_ms=start_ms,
                end_ms=end_ms,
                points=points,
                resolution=resolution,
            )
        )

    # --------------------------- reading ------------------------------ #
    def list_sources(self) -> List[GISource]:
        """Streams and recordings together, on every platform."""
        return Reader(self._drivers, _run).sources()

    def list_source_variables(self, source_id: Union[UUID, int, str]) -> list:
        """The variables of a stream or a recording."""
        return Reader(self._drivers, _run).variables(str(source_id))

    def time_range(self, source_id: Union[UUID, int, str]) -> Optional[SourceRange]:
        """First and last sample of a source, in memory or recorded. None without data."""
        return Reader(self._drivers, _run).time_range(str(source_id))

    def estimate(self, variables, start=None, end=None, *, last=None, measurement=None, step=None, how="mean",
                 max_rows: Optional[int] = None, archive: Optional[bool] = None) -> ReadEstimate:
        """How much `read()` would load with the same arguments, without loading it."""
        reader = Reader(self._drivers, _run)
        return reader.plan(variables, start, end, last, measurement, step, how, max_rows, archive, None)[1]

    def read(self, variables, start=None, end=None, *, last=None, measurement=None, step=None, how="mean",
             max_rows: Optional[int] = None, max_values: Optional[int] = MAX_VALUES, archive: Optional[bool] = None,
             on_progress: Optional[Callable[[float], None]] = None) -> ReadResult:
        """Read variables from any GI platform, also from different sources, into one DataFrame.

        variables: variables of `list_source_variables()`, or `{name: variable}`.
        start, end: text, datetime or epoch milliseconds, UTC without a time zone. `last="7d"` ends with the newest data.
        measurement: one or several measurements of `list_history_measurements()` instead of a time range.
        step: another sample rate, for example `"100ms"` or `"1h"`. By default every recorded sample is read.
        how: what a row is calculated from the samples of its step: "mean", "min", "max" or several of them. "lttb" (GI.bench
            and Q.core, with max_rows) keeps the shape of a curve for a chart. Do not calculate with its values: it prefers
            extreme ones, and their times are only exact to one step.
        max_rows: choose the step so that there are at most about this many rows.
        max_values: raises `ReadTooLarge` before anything is loaded. None removes the limit.
        archive: GI.bench and Q.core keep streams in memory and recordings in the archive. By default the stream is used when it
            goes back far enough.
        on_progress: called with 0 to 1 after every part. An exception raised there cancels the reading.
        """
        reader = Reader(self._drivers, _run)
        plan, estimate = reader.plan(variables, start, end, last, measurement, step, how, max_rows, archive, max_values)
        reader.check(plan, estimate, max_values)
        return reader.read(plan, on_progress)

    # -------------------------- websocket ---------------------------- #
    async def stream_online(
            self,
            var_ids: List[UUID],
            *,
            interval_ms: int = 1,
            extended: bool = True,
            on_change: bool = True,
            precision: int = -1,
    ):
        driver = await self._ensure_ws_driver()
        async for tick in driver.stream_online(
                var_ids,
                interval_ms=interval_ms,
                extended=extended,
                on_change=on_change,
                precision=precision,
        ):
            yield tick

    async def publish_online(
            self,
            data: Dict[UUID, float] | List[Tuple[UUID, float]],
            *,
            function: str = "write",
    ) -> None:
        driver = await self._ensure_ws_driver()
        await driver.publish(data, function=function)

    async def _ensure_ws_driver(self) -> WebSocketDriver:
        if self._ws_driver is None:
            from gi_data.infra.ws import AsyncWS
            ws = AsyncWS(self._http.base_url, self._auth)
            self._ws_driver = WebSocketDriver(self._auth, ws, self._http)
        return self._ws_driver

    # ---------------------------- kafka ------------------------------ #
    async def stream_kafka(
            self,
            var_ids: List[UUID],
            *,
            ssl: bool = False,
            group_id: str = "gi_data_client",
    ):
        driver = await self._ensure_kafka_driver()
        logger.debug(f"Kafka driver: {driver}")
        async for update in driver.stream(var_ids, ssl=ssl, group_id=group_id):
            logger.debug("Kafka update: %s", update)
            yield update

    async def _ensure_kafka_driver(self) -> KafkaStreamDriver:
        if self._kafka is None:
            from gi_data.drivers.kafka_stream import KafkaStreamDriver
            self._kafka = KafkaStreamDriver(self._auth, self._http)
        return self._kafka

    # --------------------------- export ------------------------------- #
    def export_data(
            self,
            selectors: List[VarSelector],
            *,
            start_ms: float,
            end_ms: float,
            format: DataFormat,
            points: Optional[int] = None,
            timezone: str = "UTC",
            resolution: Optional[Resolution] = None,
            data_type: Optional[DataType] = None,
            aggregation: Optional[str] = None,
            date_format: Optional[str] = None,
            filename: Optional[str] = None,
            precision: int = -1,
            csv_settings: Optional[CSVSettings] = None,
            log_settings: Optional[LogSettings] = None,
            target: Optional[str] = None,
    ) -> bytes:
        drv = self._drivers["buffer"]

        if format.value not in drv.supported_exports():
            raise NotImplementedError(f"{drv.name} does not support {format.value}")

        return _run(
            drv.export(
                selectors,
                start_ms=start_ms,
                end_ms=end_ms,
                format=format.value,
                points=points,
                timezone=timezone,
                resolution=resolution if resolution else None,
                data_type=data_type.value if data_type else None,
                aggregation=aggregation,
                date_format=date_format,
                filename=filename,
                precision=precision,
                csv_settings=csv_settings,
                log_settings=log_settings,
                target=target,
            )
        )

    # convenience
    def export_csv(self, selectors, *, start_ms, end_ms, **kw) -> bytes:
        return self.export_data(selectors, start_ms=start_ms, end_ms=end_ms, format=DataFormat.CSV, **kw)

    def export_udbf(self, selectors, *, start_ms, end_ms, **kw) -> bytes:
        return self.export_data(selectors, start_ms=start_ms, end_ms=end_ms, format=DataFormat.UDBF, **kw)

    # --------------------------- import ------------------------------- #
    def import_data(
            self,
            source_id: str,
            source_name: str,
            file_bytes: bytes,
            *,
            format: DataFormat,
            target: str = "stream",
            # "stream" | "record" - only stream on cloud:
            # on cloud data is always persisted as "streams", there is no concept of "records"
            csv_settings: Optional[CSVImportSettings] = None,
            add_time_series: bool = False,
            retention_time_sec: int = 0,
            time_offset_sec: int = 0,
            sample_rate: float = -1,
            auto_create_metadata: bool = True,
            session_timeout_sec: int = 300,
            **kw
    ) -> str:
        drv = self._drivers["history"]

        if format == DataFormat.CSV:
            return _run(
                drv.import_csv(
                    source_id,
                    source_name,
                    file_bytes,
                    target=target,
                    csv_settings=csv_settings,
                    add_time_series=add_time_series,
                    retention_time_sec=retention_time_sec,
                    time_offset_sec=time_offset_sec,
                    sample_rate=sample_rate,
                    auto_create_metadata=auto_create_metadata,
                    session_timeout_sec=session_timeout_sec,
                    **kw
                )
            )

        if format == DataFormat.UDBF:
            return _run(
                drv.import_udbf(
                    source_id,
                    source_name,
                    file_bytes,
                    target=target,
                    add_time_series=add_time_series,
                    sample_rate=sample_rate,
                    auto_create_metadata=auto_create_metadata,
                    session_timeout_sec=session_timeout_sec,
                    **kw
                )
            )

        raise NotImplementedError(f"Import for format={format} not supported.")

    def import_csv(self, source_id, source_name, file_bytes, **kw) -> str:
        """Import CSV data into a stream and return the ID of the import session.

        Pass `sample_rate` in Hz whenever it is known. Otherwise it is taken from the first two rows: a single row is
        refused, and a gap right at the start leads to a wrong rate, with which GI.bench and Q.core drop rows.

        GI.bench and Q.core keep an imported stream in memory, and every new session replaces it. To append to such a
        stream, keep the session open: `close_session=False` for each part, the returned ID as `session_id` for the
        next one, and `close_import_session()` at the end. Such a stream has no gaps: its rows are returned at equal
        distances. A gap within one part is filled with the last value, a gap between two parts moves all later rows to
        a wrong time. Fill gaps with rows without values yourself. The memory of the stream is reserved at once: 50 MB,
        or what `retention_time_sec` needs at the given `sample_rate`.
        GI.cloud stores every row as it is, and a stream can be continued with a new session at any time.
        """
        return self.import_data(source_id, source_name, file_bytes, format=DataFormat.CSV, **kw)

    def import_udbf(self, source_id, source_name, file_bytes, **kw) -> str:
        return self.import_data(source_id, source_name, file_bytes, format=DataFormat.UDBF, **kw)

    def close_import_session(self, session_id: str) -> None:
        """Close a session that was kept open. While it is open, no other import into its stream is possible."""
        _run(self._drivers["history"].close_import_session(session_id))

    def delete_buffer_source(self, source_id: Union[UUID, int, str]) -> None:
        """Remove an imported stream from GI.bench or Q.core. Not available on GI.cloud."""
        driver = self._drivers["buffer"]
        if isinstance(driver, CloudGQLDriver):
            raise NotImplementedError("delete_buffer_source is not supported on cloud environments")
        _run(driver.delete_buffer_source(source_id))

    # ------------------------ housekeeping --------------------------- #
    def close(self) -> None:
        _run(self._http.aclose())

    def __enter__(self) -> "GIDataClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.close()
        return False

    @staticmethod
    def set_log_level(level: int):
        root = logging.getLogger(PACKAGE_PREFIX)
        root.setLevel(level)  # affects children that don't explicitly override

        # ensure already-created module loggers are updated, too
        for name, lg in logging.root.manager.loggerDict.items():
            if isinstance(lg, logging.Logger) and name.startswith(PACKAGE_PREFIX):
                lg.setLevel(level)

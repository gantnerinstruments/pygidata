from __future__ import annotations
import math
import logging
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, List, Sequence, Union, Optional, Literal, Iterable
from uuid import UUID

import httpx
import pandas as pd

from gi_data.mapping.enums import Resolution, DataType
from gi_data.mapping.models import (
    GIStream, GIStreamVariable, TimeSeries, VarSelector, BufferRequest, LogSettings, CSVSettings,
    CSVImportSettings, GIHistoryMeasurement, GIOnlineVariable, CSVImportSettingsDefaultCloud
)
from .base import BaseDriver
from ..utils.logging import setup_module_logger

logger = setup_module_logger(__name__, level=logging.INFO)

_ANALYTICS_INTERVALS_MS = (
    (Resolution.MONTH, 30 * 24 * 60 * 60 * 1000),  # Nominal month for density estimation.
    (Resolution.WEEK, 7 * 24 * 60 * 60 * 1000),
    (Resolution.DAY, 24 * 60 * 60 * 1000),
    (Resolution.HOUR, 60 * 60 * 1000),
    (Resolution.QUARTER_HOUR, 15 * 60 * 1000),
    (Resolution.MINUTE, 60 * 1000),
    (Resolution.SECOND, 1000),
    (Resolution.HZ10, 100),
    (Resolution.HZ100, 10),
    (Resolution.KHZ, 1),
    (Resolution.KHZ10, 0.1),
)


MAX_AVERAGES = 43_200


def _resolution_for_points(duration_ms: int, points: float) -> Optional[Resolution]:
    if not math.isfinite(points) or points < 0:
        raise ValueError("points must be finite and non-negative")
    if points == 0:
        return None
    interval_ms = duration_ms / points
    return next(
        (resolution for resolution, width in _ANALYTICS_INTERVALS_MS if width <= interval_ms),
        None,
    )


def _resolution_that_fits(resolution: Optional[Resolution], duration_ms: float) -> Optional[Resolution]:
    """GI.cloud refuses more than MAX_AVERAGES per request: a coarser one then."""
    widths = dict(_ANALYTICS_INTERVALS_MS)
    if resolution not in widths or duration_ms / widths[resolution] <= MAX_AVERAGES:
        return resolution
    return next(other for other, width in reversed(_ANALYTICS_INTERVALS_MS) if duration_ms / width <= MAX_AVERAGES)


def _now_ms() -> int:
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


def _window(start_ms: float, end_ms: float) -> tuple[int, int]:
    to_ms = _now_ms() if end_ms == 0 else (_now_ms() + int(end_ms) if end_ms < 0 else int(end_ms))
    frm = to_ms + int(start_ms) if start_ms <= 0 else int(start_ms)
    if frm >= to_ms: frm = to_ms - 1
    return frm, to_ms


def _to_frame_from_raw(rows: List[List[Any]], order_vids: Sequence[UUID]) -> pd.DataFrame:
    ts_ms = pd.Series([int(r[0]) for r in rows], dtype="int64")
    nanos = pd.Series([int(r[1]) for r in rows], dtype="int64")
    idx = pd.to_datetime(ts_ms, unit="ms", utc=True) + pd.to_timedelta(nanos, unit="ns")
    idx.name = "time"
    vals = {str(vid): [r[i + 2] for r in rows] for i, vid in enumerate(order_vids)}
    return pd.DataFrame(vals, index=idx)


def _to_frame_from_ts(ts: TimeSeries, order: Sequence[UUID]) -> pd.DataFrame:
    start_s = ts.AbsoluteStart / 1_000.0
    delta_s = ts.Delta / 1_000.0
    idx = pd.to_datetime([start_s + i * delta_s for i in range(len(ts.Values[0]))], unit="s", utc=True)
    idx.name = "time"
    return pd.DataFrame({str(uid): ts.Values[i] for i, uid in enumerate(order)}, index=idx)


class CloudGQLDriver(BaseDriver):
    """Data-API implementation for GI.cloud."""

    name = "cloud_gql"
    priority = 10

    def __init__(self, auth, http, client_id=None, **kwargs) -> None:
        super().__init__(auth, http, client_id)
        self._vm_cache: Dict[str, Dict[str, str]] = {}  # sid -> {vid -> field_name}

    # --- infra ---------------------------------------------------------

    async def _bearer(self) -> str:
        return await self.auth.bearer()

    async def _gql(self, query: str) -> Dict[str, Any]:
        # Auth handled by AsyncHTTP; bearer ensures freshness
        await self._bearer()
        res = await self.http.post("/__api__/gql", json={"query": query})
        j = res.json()
        if "errors" in j:
            raise RuntimeError(j["errors"])
        return j.get("data", j)

    async def _vid_to_fieldnames(self, sid: Union[str, UUID, int], vids: List[UUID]) -> List[str]:
        s = str(sid)
        if s not in self._vm_cache:
            q = f'''
            {{
              variableMapping(sid: "{s}") {{
                columns {{ name variables {{ id }} }}
              }}
            }}'''
            data = await self._gql(q)
            idx: Dict[str, str] = {}
            for col in data["variableMapping"]["columns"]:
                for v in col.get("variables", []):
                    idx[str(v["id"])] = col["name"]
            self._vm_cache[s] = idx
        out = []
        for vid in vids:
            k = str(vid)
            if k not in self._vm_cache[s]:
                # fallback to REST variable structure with AddVarMapping
                body = {"AddVarMapping": True, "Sources": [s]}
                r = await self.http.post("/kafka/structure/sources", json=body)
                for src in r.json().get("Data", []):
                    for v in src.get("Variables", []):
                        if v.get("Id") and v.get("GQLId"):
                            self._vm_cache[s][str(v["Id"])] = v["GQLId"]
            if k not in self._vm_cache[s]:
                raise KeyError(f"{vid} not found in mapping for {s}")
            out.append(self._vm_cache[s][k])
        return out

    # --- exact end timestamp (temporary workaround) --------------------

    async def real_last_ts(self, source_id: Union[str, UUID, int]) -> Optional[int]:
        """Exact epoch-ms of the last packet of a stream, or None if it has no data.

        Temporary workaround: picks the source's Kafka topic with the highest
        partition suffix and reads its last packet via the raw-packets RPC.
        """
        sid = str(source_id)
        url = "/rpc/DataAPI.GetRawDataPackets"
        await self._bearer()
        body = (await self.http.post(f"{url}?params")).json()  # parameter template incl. topic list
        candidates = {}
        for topic in body["DataTopic"]["List"]:
            head, _, suffix = topic.rpartition("_")
            if head.endswith(f"_{sid}") and suffix.isdigit():
                candidates[topic] = int(suffix)
        if not candidates:
            raise KeyError(f"no kafka topic found for source {sid}")
        body["DataTopic"]["Value"] = max(candidates, key=candidates.get)
        body.update(StartEpochTimeMs=-1, EndEpochTimeMs=0, PacketCount=1)
        try:
            packets = (await self.http.post(url, json=body)).json().get("Packets") or []
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 406 and "has no data" in e.response.text:
                return None
            raise
        return int(packets[-1]["TsEpochMs"]) if packets else None
    # --- structure -----------------------------------------------------

    async def list_buffer_sources(self) -> List[GIStream]:
        await self._bearer()
        r = await self.http.get("/kafka/structure/sources")
        data = r.json().get("Data", [])
        return [GIStream.model_validate(s) for s in data]

    async def list_buffer_variables(self, source_id: Union[str, int, UUID]) -> List[GIStreamVariable]:
        await self._bearer()
        body = {"AddVarMapping": True, "Sources": [str(source_id)]}
        r = await self.http.post("/kafka/structure/sources", json=body)
        out: List[GIStreamVariable] = []
        for src in r.json().get("Data", []):
            sid = src["Id"]
            for v in src.get("Variables", []):
                out.append(GIStreamVariable.model_validate({
                    "Id": v["Id"], "Name": v["Name"], "Index": v["Index"], "GQLId": v.get("GQLId"),
                    "Unit": v.get("Unit", ""), "DataFormat": v.get("DataFormat", ""), "sid": sid
                }))
        return out

    async def list_measurements(
            self,
            source_id: Union[str, int, UUID],
            *,
            start: Optional[int] = None,
            end: Optional[int] = None,
            order: str = "DESC",
            limit: Optional[int] = None,
            measurements: Optional[Iterable[Union[str, UUID]]] = None,
            add_var_mapping: bool = True,  # ignored on cloud
            add_meas_metadata: bool = False,  # ignored on cloud
            meas_metadata_filter: Optional[List[dict]] = None,  # ignored on cloud
    ) -> List[GIHistoryMeasurement]:

        sid = str(source_id)

        frm = 0 if start is None else int(start)
        to = 9999999999999 if end is None else int(end)
        lim = limit if limit is not None else 50
        sort = order if order in ("ASC", "DESC") else "DESC"

        mid_filter = ""
        if measurements:
            mids = [f'"{str(m)}"' for m in measurements]
            mid_filter = f"mid: [{', '.join(mids)}],"

        q = f"""
        {{
          measurementPeriods(
            sid: "{sid}",
            {mid_filter}
            from: {frm},
            to: {to},
            sort: {sort},
            limit: {lim}
          ) {{
            mid
            minTs
            maxTs
            sampleRate
          }}
        }}
        """

        data = await self._gql(q)
        rows = data.get("measurementPeriods", [])

        return [
            GIHistoryMeasurement(
                Id=r["mid"],
                AbsoluteStart=r["minTs"],
                LastTimeStamp=r["maxTs"],
                SampleRateHz=r.get("sampleRate", 0),
                SourceId=sid,
            )
            for r in rows
        ]

    async def get_measurements(self) -> List[GIHistoryMeasurement]:
        raise NotImplementedError("get_measurements is not supported on cloud environments")

    async def get_measurement(self, mid) -> GIHistoryMeasurement:
        raise NotImplementedError("get_measurement is not supported on cloud environments")

    async def get_measurements_advanced(self, **kwargs) -> List[GIHistoryMeasurement]:
        raise NotImplementedError("get_measurements_advanced is not supported on cloud environments")

    async def delete_measurement(self, mid) -> None:
        raise NotImplementedError("delete_measurement is not supported on cloud environments")

    async def add_measurement_metadata(self, mid, **kwargs) -> None:
        raise NotImplementedError("add_measurement_metadata is not supported on cloud environments")

    async def delete_measurement_metadata(self, mid) -> None:
        raise NotImplementedError("delete_measurement_metadata is not supported on cloud environments")

    async def list_variables(self) -> list[GIOnlineVariable]:
        await self._bearer()
        res = await self.http.get("/online/structure/variables")
        return [GIOnlineVariable.model_validate(d) for d in res.json()["Data"]]

    # --- online --------------------------------------------------------

    async def read(self, var_ids: List[UUID]) -> Dict[UUID, float]:
        await self._bearer()
        r = await self.http.post("/online/data", json={"Variables": [str(v) for v in var_ids], "Function": "read"})
        j = r.json()
        if "Data" not in j: return {}
        return {vid: val for vid, val in zip(var_ids, j["Data"]["Values"])}

    async def write(self, mapping: Dict[UUID, float]) -> None:
        await self._bearer()
        await self.http.post("/online/data", json={
            "Variables": [str(v) for v in mapping.keys()],
            "Values": list(mapping.values()),
            "Function": "write",
        })

    # --- buffer (cloud => GraphQL analytics or Raw) --------------------

    async def fetch_buffer(
            self,
            selectors: List[VarSelector],
            *,
            start_ms: float = -20_000,
            end_ms: float = 0,
            points: Optional[int] = None,
            resolution: Optional[Resolution] = None,
            measurement_id: Optional[Union[str, UUID]] = None,
    ) -> pd.DataFrame:
        """Fetch a fixed resolution without thinning, or an approximate point budget."""
        if resolution is not None:
            if points is not None:
                raise ValueError("Specify either points or resolution, not both")
            if not isinstance(resolution, Resolution):
                raise TypeError("resolution must be a Resolution enum member")
        frm, to = _window(start_ms, end_ms)
        if resolution is None:
            points = 2048 if points is None else points
            resolution = _resolution_that_fits(_resolution_for_points(to - frm, points), to - frm)
        by_sid: Dict[str, List[UUID]] = defaultdict(list)
        for selector in selectors:
            by_sid[str(selector.SID)].append(selector.VID)

        only = f', mid: "{measurement_id}"' if measurement_id else ""
        frames: List[pd.DataFrame] = []
        for sid, vids in by_sid.items():
            fields = await self._vid_to_fieldnames(sid, vids)
            if resolution in (None, Resolution.RAW, Resolution.NANOS):
                cols = '", "'.join(fields)
                q = f'''
                {{
                  Raw(columns: ["ts", "nanos", "{cols}"], sid: "{sid}", from: {frm}, to: {to}) {{
                    data
                  }}
                }}'''
                data = await self._gql(q)
                rows = data.get("Raw", {}).get("data", [])
                if not rows:
                    continue
                df = _to_frame_from_raw(rows, vids)
            else:
                columns = " ".join(f"{field} {{ avg }}" for field in fields)
                q = f'''
                {{
                  analytics(from: {frm}, to: {to}, resolution: {resolution.value}, sid: "{sid}"{only}) {{
                    ts
                    {columns}
                  }}
                }}'''
                data = (await self._gql(q))["analytics"]
                if not data["ts"]:
                    continue
                index = pd.to_datetime(data["ts"], unit="ms", utc=True).rename("time")
                df = pd.DataFrame(
                    {str(vid): data[field]["avg"] for vid, field in zip(vids, fields)},
                    index=index,
                )
            if points and len(df) > points:
                step = max(1, math.ceil(len(df) / points))
                df = df.iloc[::step]
            frames.append(df)

        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, axis=1).sort_index()

    # --- history (same cloud resolution selection as buffer) ----------

    async def fetch_history(
            self,
            selectors: List[VarSelector],
            *,
            measurement_id: UUID,
            start_ms: float = 0,
            end_ms: float = 0,
            points: Optional[int] = None,
            resolution: Optional[Resolution] = None,
    ) -> pd.DataFrame:
        if not start_ms and not end_ms and measurement_id and selectors:  # the whole measurement
            found = await self.list_measurements(selectors[0].SID, measurements=[measurement_id])
            if not found:
                return pd.DataFrame()
            start_ms, end_ms = found[0].absolute_start, found[0].last_ts + 1000  # the second of the last sample
        return await self.fetch_buffer(
            selectors,
            start_ms=start_ms,
            end_ms=end_ms,
            points=points,
            resolution=resolution,
            measurement_id=measurement_id,
        )

    async def _stream_name(self, sid: Union[str, UUID, int]) -> str:
        s = str(sid)
        r = await self.http.get("/kafka/structure/sources")
        for src in r.json().get("Data", []):
            if str(src.get("Id")) == s:
                return src.get("Name", s)
        return s

    async def _var_meta(self, sid: Union[str, UUID, int]) -> Dict[str, Dict[str, Any]]:
        body = {"AddVarMapping": True, "Sources": [str(sid)]}
        r = await self.http.post("/kafka/structure/sources", json=body)
        meta: Dict[str, Dict[str, Any]] = {}
        for src in r.json().get("Data", []):
            for v in src.get("Variables", []):
                vid = str(v["Id"])
                meta[vid] = {
                    "name": v.get("Name", vid),
                    "unit": v.get("Unit", ""),
                    "gql": v.get("GQLId"),
                }
        return meta

    async def export(  # csv via GQL exportCSV, udbf via /history/data
            self, selectors: List[VarSelector], *,
            start_ms: float,
            end_ms: float,
            format: Literal["csv", "udbf"],
            points: Optional[int] = 2048,
            timezone: str = "UTC",
            resolution: Optional[Resolution] = None,
            data_type: Optional[DataType] = None,  # ignored on cloud
            aggregation: Optional[str] = "avg",
            date_format: Optional[str] = "%Y-%m-%dT%H:%M:%S",
            filename: Optional[str] = None,
            precision: int = -1,
            csv_settings: Optional[CSVSettings] = None,  # ignored on cloud
            log_settings: Optional[LogSettings] = None,
            target: Optional[str] = None,  # ignored on cloud
    ) -> bytes:
        frm, to = _window(start_ms, end_ms)

        ENABLE_RAW_QGL_CSV_EXPORT = False  # TODO: renable when raw GraphQL CSV export is fixed

        if format == "csv":
            is_raw = resolution == Resolution.RAW

            # group by stream
            by_sid: Dict[str, List[UUID]] = {}
            for s in selectors:
                by_sid.setdefault(str(s.SID), []).append(UUID(str(s.VID)))

            chunks: List[str] = []

            for sid, vids in by_sid.items():
                fields = await self._vid_to_fieldnames(sid, vids)
                meta = await self._var_meta(sid)
                sname = await self._stream_name(sid)

                for vid, f in zip(vids, fields):
                    m = meta.get(str(vid), {"name": str(vid), "unit": ""})

                    if is_raw:

                        # We use the Gantner REST call for RAW here
                        if not ENABLE_RAW_QGL_CSV_EXPORT:
                            req = BufferRequest(
                                Start=frm,
                                End=to,
                                Variables=selectors,
                                Points=points or 2048,
                                Type="equidistant",
                                Format="csv",
                                Precision=precision,
                                TimeZone=timezone,
                                TimeOffset=0,
                            ).model_dump(by_alias=True, mode="json")

                            if csv_settings is None:
                                csv_settings = CSVSettings.CSVSettingsDefaultCloud()
                            req["CSVSettings"] = csv_settings.model_dump(exclude_none=True, by_alias=True)

                            if log_settings:
                                req["LogSettings"] = log_settings.model_dump(exclude_none=True)
                            await self._bearer()
                            headers = {"Accept-Encoding": "identity"}
                            r = await self.http.post("/buffer/data", json=req, headers=headers)
                            return r.content

                        # field: "<SID>:<field>"
                        hdr = '", "'.join([m["name"], sname, m["unit"]])
                        chunks.append(
                            '{ field: "%s:%s", headers: ["%s"] }'
                            % (sid, f, hdr)
                        )
                    else:
                        # field: "<SID>:<field>.<agg>"
                        agg = aggregation or "avg"
                        hdr = '", "'.join([m["name"], sname, agg, m["unit"]])
                        chunks.append(
                            '{ field: "%s:%s.%s", headers: ["%s"] }'
                            % (sid, f, agg, hdr)
                        )

            # time columns; keep same headers for both paths
            ts_cols = [
                '{ field: "ts", headers: ["datetime"], dateFormat: "%s" }'
                % (date_format or "%Y-%m-%dT%H:%M:%S"),
                '{ field: "ts", headers: ["time", "", "", "[s since 01.01.1970]"] }',
            ]

            cols = ",\n          ".join([*ts_cols, *chunks])

            if is_raw:
                # default filename for raw
                if filename:
                    fname = filename
                else:
                    fname = f"export_{frm}_{to}_raw.csv"

                q = (
                    "{ rawExport("
                    f"from:{frm}, to:{to}, "
                    f'timezone:"{timezone}", '
                    f'filename:"{fname}", '
                    f"columns:[ {cols} ]"
                    ") { file } }"
                )
            else:
                # aggregated CSV export
                if filename:
                    fname = filename
                else:
                    fname = f"export_{frm}_{to}.csv"

                res_token = resolution.value if resolution is not None else None
                res_part = f"resolution: {res_token}, " if res_token else ""

                q = (
                    "{ exportCSV("
                    f"from:{frm}, to:{to}, "
                    f"{res_part}"
                    f'timezone:"{timezone}", '
                    f'filename:"{fname}", '
                    f"columns:[ {cols} ]"
                    ") { file } }"
                )

            await self._bearer()
            res = await self.http.post("/__api__/gql", json={"query": q})
            return res.content

        if format == "udbf":
            req = BufferRequest(
                Start=frm,
                End=to,
                Variables=selectors,
                Points=points or 2048,
                Type="equidistant",
                Format="udbf",
                Precision=precision,
                TimeZone=timezone,
                TimeOffset=0,
            ).model_dump(by_alias=True, mode="json")

            if log_settings:
                req["LogSettings"] = log_settings.model_dump(exclude_none=True)
            await self._bearer()
            headers = {"Accept-Encoding": "identity"}
            r = await self.http.post("/buffer/data", json=req, headers=headers)
            return r.content

    async def export_udbf(
            self,
            selectors: List[VarSelector],
            *,
            start_ms: float,
            end_ms: float,
            points: int = 0,
            log_settings: Optional[LogSettings] = None,
            target: Optional[str] = None,
            timezone: str = "UTC",
            precision: int = -1,
    ) -> bytes:
        frm, to = _window(start_ms, end_ms)
        req = BufferRequest(
            Start=frm, End=to, Variables=selectors, Points=points or 2048,
            Type="equidistant", Format="udbf", Precision=precision,
            TimeZone=timezone, TimeOffset=0
        ).model_dump(by_alias=True, mode="json")

        if log_settings:
            req["LogSettings"] = log_settings.model_dump(exclude_none=True)
        if target:
            req["Target"] = target

        await self._bearer()
        r = await self.http.post("/buffer/data", json=req)
        return r.content

    async def import_csv(
            self,
            source_id: str,
            source_name: str,
            file_bytes: bytes,
            *,
            target: str = "stream",
            csv_settings: Optional[CSVImportSettings] = None,
            add_time_series: bool = False,
            retention_time_sec: int = 0,
            time_offset_sec: int = 0,
            sample_rate: float = -1,
            auto_create_metadata: bool = True,
            session_timeout_sec: int = 300,
            session_id: Optional[str] = None,
            close_session: bool = True,
    ) -> str:
        if csv_settings is None:
            csv_settings = CSVImportSettingsDefaultCloud()

        param = {
            "Type": "csv",
            "SourceID": source_id,
            "SourceName": source_name,
            "SessionTimeoutSec": str(session_timeout_sec),
            "SampleRate": str(sample_rate),
            "AutoCreateMetaData": str(auto_create_metadata).lower(),
            "CSVSettings": (csv_settings.model_dump(exclude_none=True) if csv_settings else {}),
            "RetentionTimeSec": retention_time_sec,
            "Target": target,
            "TimeOffsetSec": time_offset_sec,
            "AddTimeSeries": add_time_series,
        }
        await self._bearer()
        if session_id is None:
            res = await self.http.post("/history/data/import", json=param)
            session_id = str(res.json()["Data"]["SessionID"])

        try:
            await self.http.post(
                f"/history/data/import/{session_id}",
                content=file_bytes,
                headers={"Content-Type": "text/csv"},
            )
        except Exception:
            close_session = True  # the caller does not get the ID of a new session
            raise
        finally:
            if close_session:
                try:
                    await self.close_import_session(session_id)
                except Exception:
                    logger.exception("Failed to close import session %s", session_id)
        return session_id

    async def close_import_session(self, session_id: str) -> None:
        await self._bearer()
        await self.http.delete(f"/history/data/import/{session_id}")

    async def import_udbf(
            self,
            source_id: str,
            source_name: str,
            file_bytes: bytes,
            *,
            target: str = "stream",
            add_time_series: bool = False,
            sample_rate: int = -1,
            auto_create_metadata: bool = True,
            session_timeout_sec: int = 300,
            **kwargs
    ) -> str:
        param = {
            "Type": "udbf",
            "SourceID": source_id,
            "SourceName": source_name,
            "MeasID": "",
            "SessionTimeoutSec": str(session_timeout_sec),
            "AddTimeSeries": str(add_time_series).lower(),
            "SampleRate": str(sample_rate),
            "AutoCreateMetaData": str(auto_create_metadata).lower(),
            "Target": target,
        }
        await self._bearer()
        res = await self.http.post("/history/data/import", json=param)
        sid = res.json()["Data"]["SessionID"]

        hdrs = {"Content-Type": "application/octet-stream"}
        try:
            await self.http.post(f"/history/data/import/{sid}", content=file_bytes, headers=hdrs)
        finally:
            try:
                await self.http.delete(f"/history/data/import/{sid}")
            except Exception:
                logger.exception("Failed to close import session %s", sid)
        return str(sid)

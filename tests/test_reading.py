"""The simulated servers behave like the real ones: see the comments for what was observed there."""
import asyncio
import json
import re
from types import SimpleNamespace

import httpx
import numpy as np
import pandas as pd
import pytest

from gi_data.dataclient import GIDataClient
from gi_data.drivers.cloud_gql import CloudGQLDriver, _resolution_for_points, _resolution_that_fits
from gi_data.mapping.enums import Resolution
from gi_data.mapping.models import VarSelector
from gi_data.reading import CLOUD_WIDTHS, Reader, ReadTooLarge

T0 = 1_764_547_200_000
WIDTHS = {resolution.value: width for resolution, width in CLOUD_WIDTHS}


def signal(start, rows, period, seed):
    values = np.random.default_rng(seed).normal(5, 1, rows)
    return pd.Series(values, index=T0 + start + np.arange(rows) * period)


def measurement(name, sid, data, period):
    return SimpleNamespace(id=name, source_id=sid, absolute_start=float(data.index[0]), last_ts=float(data.index[-1]),
                           sample_rate_hz=1000 / period)


class Local:
    """GI.bench and Q.core: two measurements of 100 Hz with a gap between them, and a slow source."""
    name = "local_http"

    def __init__(self):
        self.http = self
        self.parts = {"m1": signal(0, 30_000, 10, 1), "m2": signal(400_000, 20_000, 10, 2), "s1": signal(3000, 90, 7000, 3)}
        self.parts["m1"].iloc[12_345] = 99
        self.sources = {"fast": ["m1", "m2"], "slow": ["s1"]}
        self.stream = None
        self.unreliable = False
        self.requests = []

    async def list_buffer_sources(self):
        if self.stream is None:
            return []
        return [SimpleNamespace(id="fast", name="Fast", first_ts=float(self.stream.index[0]), last_ts=float(self.stream.index[-1]), sample_rate_hz=100)]

    async def list_measurements(self, sid, start=None, end=None, limit=None, order="DESC"):
        found = [measurement(name, sid, self.parts[name], 7000 if sid == "slow" else 10) for name in self.sources.get(sid, [])]
        return [one for one in found if (start is None or one.last_ts >= start) and (end is None or one.absolute_start <= end)]

    def answer(self, body, status=200):
        text = body if isinstance(body, str) else json.dumps(body)
        request = httpx.Request("POST", "http://gi")
        response = httpx.Response(status, text=text, request=request)
        response.raise_for_status()
        return response

    async def post(self, url, json=None):
        self.requests.append((url, json))
        if self.unreliable and len(self.requests) % 2:  # GI answers without data now and then, the next request is fine
            if url.endswith("statistics"):
                self.answer({"Message": "starttime invalid!"}, 409)
            return self.answer({"Data": [{"TimeSeries": {"Type": "info", "Start": T0}}]})
        selector = json["Variables"][0]["Selector"]
        data = self.stream if selector == "latest" else self.parts[selector[4:]]
        rows = data[(data.index >= json["Start"] - 0.01) & (data.index < json["End"] - 0.01)]
        if url.endswith("statistics"):
            if rows.empty:
                self.answer({"Message": "starttime invalid!"}, 409)
            return self.answer({"Data": {"Variables": [{"avg": rows.mean(), "min": rows.min(), "max": rows.max()} for _ in json["Variables"]]}})
        rows = rows[rows.index < data.index[-1]].iloc[:-1]  # the last rows of a request are missing
        if rows.empty:
            return self.answer('{"Success":true,"Data":')
        every = max(1, -(-len(rows) // json["Points"]))  # fewer points: only every n-th sample
        rows = rows.iloc[::every]
        delta = float(rows.index[1] - rows.index[0]) if len(rows) > 1 else 0.0
        series = {"Type": json["Type"], "Start": float(rows.index[0]), "Delta": delta, "Values": [rows.tolist() for _ in json["Variables"]]}
        return self.answer({"Data": [{"TimeSeries": series}]})


class Cloud(Local):
    name = "cloud_gql"

    async def list_measurements(self, sid, start=None, end=None, limit=None, order="DESC"):
        if sid != "fast":
            return []
        data = pd.concat([self.parts["m1"], self.parts["m2"]])
        one = measurement("m1", sid, data, 10)
        one.last_ts = one.last_ts // 1000 * 1000  # only the second
        return [one]

    async def _vid_to_fieldnames(self, sid, vids):
        return [f"a{number}" for number, _ in enumerate(vids)]

    async def _gql(self, query):
        self.requests.append(query)
        start, end = (int(re.search(rf"{word}: (\d+)", query)[1]) for word in ("from", "to"))
        data = pd.concat([self.parts["m1"], self.parts["m2"]])
        data = data[(data.index >= start) & (data.index < end)]
        fields = sorted(set(re.findall(r"a\d+", query)))
        if "Raw(" in query:
            return {"Raw": {"data": [[float(time), 0.0, *[value] * len(fields)] for time, value in data.items()]}}
        width = WIDTHS[re.search(r"resolution: (\w+)", query)[1]]
        assert (end - start) / width <= 43_200, "Too large time period for resolution"
        grouped = data.groupby(data.index // width * width)
        table = {"avg": grouped.mean().tolist(), "min": grouped.min().tolist(), "max": grouped.max().tolist(), "n": grouped.count().tolist()}
        return {"analytics": {"ts": list(grouped.groups), **{field: table for field in fields}}}


def variable(sid, name="A", vid="11111111-1111-1111-1111-111111111111"):
    return SimpleNamespace(sid=sid, id=vid, name=name, unit="V")


@pytest.fixture(params=[Local, Cloud])
def server(request):
    return request.param()


@pytest.fixture
def client(server):
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    return client


def recorded(server, names=("m1", "m2")):
    data = pd.concat([server.parts[name] if server.name == "cloud_gql" else server.parts[name].iloc[:-1] for name in names])
    return data.set_axis(pd.to_datetime(data.index, unit="ms", utc=True))


def test_every_sample_is_read_also_behind_a_gap(client, server):
    result = client.read([variable("fast")])
    want = recorded(server)

    assert result.step is None and result.units == {"A": "V"} and result.complete
    assert len(want) - len(result.frame) <= 2 and result.frame.index.is_unique  # the newest row of a measurement
    assert np.allclose(result.frame["A"], want[result.frame.index])


@pytest.mark.parametrize("step", ["100ms", "1s", "7s", "1min", "10min"])
def test_another_sample_rate_has_real_averages_and_keeps_the_peaks(client, server, step):
    result = client.read([variable("fast")], T0, T0 + 700_000, step=step, how=("mean", "min", "max"))
    want = recorded(server).groupby(lambda time: time.floor(step)).agg(["mean", "min", "max"])

    assert list(result.frame.columns) == [("A", "mean"), ("A", "min"), ("A", "max")]
    assert result.frame.index.equals(want.index.astype(result.frame.index.dtype))
    # A few rows at the end of a measurement are missing on Q.core, or only part of the statistics
    assert np.allclose(result.frame.to_numpy(), want.to_numpy(), atol=0.2 if step == "100ms" else 0.03)
    assert result.frame[("A", "max")].max() == 99


def test_the_statistics_of_the_server_are_used_for_long_steps():
    server = Local()
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    client.read([variable("fast")], step="1min")
    assert {url for url, _ in server.requests} == {"/history/data/statistics"}

    server.requests.clear()
    client.read([variable("fast")], step="1s")
    assert {url for url, _ in server.requests} == {"/history/data"}


@pytest.mark.parametrize("step", [None, "1s", "1min"])
def test_a_request_without_an_answer_is_repeated(step):
    server = Local()
    server.unreliable = True
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    result = client.read([variable("fast")], step=step)
    assert result.complete and result.frame["A"].index[-1] >= pd.Timestamp(T0 + 540_000, unit="ms", tz="UTC")


def test_missing_data_is_reported():
    server = Local()
    server.parts["m2"] = server.parts["m2"].iloc[[*range(5000), -1]]  # GI announces more than it has
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    assert not client.read([variable("fast")]).complete


def test_variables_of_several_sources():
    server = Local()
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    result = client.read({"fast": variable("fast"), "slow": variable("slow")}, step="1min")
    assert list(result.frame) == ["fast", "slow"] and result.frame["slow"].notna().sum() == 11 and result.frame["fast"].notna().sum() == 9

    result = client.read([variable("fast"), variable("slow")], T0, T0 + 30_000)  # their own times
    assert list(result.frame) == ["A", "A (2)"] and result.frame["A (2)"].count() < result.frame["A"].count()


def test_streams_and_recordings_are_one_list():
    server = Local()
    server.stream = server.parts["m2"]

    async def sources():
        return [SimpleNamespace(id="fast", name="Fast"), SimpleNamespace(id="slow", name="Slow")]

    async def variables(sid):
        return [variable(sid)]

    async def nothing(sid):
        server.answer({}, 404)

    server.list_buffer_variables = nothing
    recordings = SimpleNamespace(name="local_http", http=server, list_measurements=server.list_measurements,
                                 list_buffer_sources=sources, list_buffer_variables=variables)
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": recordings}

    assert [(one.id, one.stream, one.recorded) for one in client.list_sources()] == [("fast", True, True), ("slow", False, True)]
    assert client.list_source_variables("slow")[0].sid == "slow"
    found = client.time_range("fast")
    assert (found.start, found.end, found.sample_rate_hz) == (T0, server.parts["m2"].index[-1], 100)
    assert client.time_range("other") is None


def test_the_time_range_of_gi_cloud_ends_with_the_second_of_the_last_sample():
    server = Cloud()
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    assert client.time_range("fast").end == server.parts["m2"].index[-1] // 1000 * 1000


def test_measurements_can_be_chosen(client, server):
    found = asyncio.run(server.list_measurements("fast"))
    result = client.read([variable("fast")], measurement=found[-1])
    first = "m2" if server.name == "local_http" else "m1"
    assert result.frame.index[0] == pd.Timestamp(server.parts[first].index[0], unit="ms", tz="UTC")
    assert len(client.read([variable("fast")], measurement=found, step="1min").frame) == 9

    with pytest.raises(ValueError, match="another source"):
        client.read([variable("slow")], measurement=found[0])
    with pytest.raises(ValueError, match="or a time range"):
        client.read([variable("fast")], T0, measurement=found[0])


def test_the_end_of_a_measurement_that_was_cut_off_is_unknown():
    server = Local()
    one = measurement("m1", "fast", server.parts["m1"], 10)
    one.last_ts = 1.9e13

    async def variables(sid):
        return [variable(sid)]

    server.list_buffer_variables = variables
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    end = client.estimate([variable("fast")], measurement=one).end.timestamp() * 1000
    assert abs(end - server.parts["m1"].index[-1]) <= 30  # taken from the rows, not the time of the server
    assert client.read([variable("fast")], measurement=one).complete


def test_the_stream_in_memory_is_used_when_it_goes_back_far_enough():
    server = Local()
    server.stream = server.parts["m2"]
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}

    def used(**arguments):
        server.requests.clear()
        client.read([variable("fast")], **arguments)
        return {url for url, _ in server.requests}

    assert used(start=T0 + 450_000) == used(last="10s") == {"/buffer/data"}
    assert used(start=T0) == used(last="10min") == used(start=T0 + 450_000, archive=True) == {"/history/data"}


def test_the_archive_is_completed_with_the_newest_data_in_memory():
    server = Local()
    server.stream = signal(500_000, 30_000, 10, 4)  # the recording ends at 600 s, the stream at 800 s
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    result = client.read([variable("fast")], T0 + 400_000, T0 + 900_000)
    assert {url for url, _ in server.requests} == {"/history/data", "/buffer/data"}
    assert 39_990 <= len(result.frame) <= 40_000 and result.frame.index.is_unique and result.complete


def test_max_rows_chooses_the_step(client):
    result = client.read([variable("fast")], T0, T0 + 700_000, max_rows=500, how=("min", "max"))
    assert result.step == pd.Timedelta("2s") and len(result.frame) <= 500
    assert client.read([variable("fast")], T0, T0 + 1000, max_rows=500).step is None  # few enough samples


def test_large_requests_are_refused_before_anything_is_loaded(client, server):
    size = client.estimate([variable("fast")])
    assert size.samples == size.values == size.loaded and 49_990 < size.samples < 70_200 and size.sample_rate_hz == 100

    server.requests.clear()
    with pytest.raises(ReadTooLarge, match="Use step=") as error:
        client.read([variable("fast")], max_values=1000)
    assert not server.requests
    assert client.read([variable("fast")], step=error.value.suggested_step, max_values=1000).frame.size <= 1000
    assert len(client.read([variable("fast")], max_values=None).frame) > 49_990


def test_progress_and_cancel(client):
    parts = []
    client.read([variable("fast")], step="1s", on_progress=parts.append)
    assert parts == sorted(parts) and parts[-1] == 1

    def cancel(done):
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        client.read([variable("fast")], on_progress=cancel)


def test_long_periods_are_split_for_gi_cloud():
    server = Cloud()
    server.parts["m2"] = signal(400_000_000, 20_000, 10, 2)
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    result = client.read([variable("fast")], step="1s")
    assert len(server.requests) > 10 and len(result.frame) == 500


@pytest.mark.parametrize("kind", [int, float, np.int64, np.float64, lambda ms: pd.Timestamp(ms, unit="ms", tz="UTC"),
                                  lambda ms: pd.Timestamp(ms, unit="ms").isoformat(), lambda ms: np.datetime64(ms, "ms")])
def test_a_time_can_be_given_in_many_ways(client, kind):
    result = client.read([variable("fast")], kind(T0 + 10_000), kind(T0 + 20_000))
    assert len(result.frame) == 1000 and result.frame.index[0] == pd.Timestamp(T0 + 10_000, unit="ms", tz="UTC")


def test_nothing_there(client):
    result = client.read([variable("fast")], "2020-01-01", "2020-01-02")
    assert result.frame.empty and list(result.frame) == ["A"]


@pytest.mark.parametrize("wrong", [{"how": "median"}, {"how": ()}, {"step": "-1s"}, {"start": T0, "last": "1h"}, {"how": ("mean", "lttb")}])
def test_wrong_arguments(client, wrong):
    with pytest.raises(ValueError):
        client.read([variable("fast")], **wrong)


def test_the_shape_of_a_curve():
    server = Local()
    client = object.__new__(GIDataClient)
    client._drivers = {"buffer": server, "history": server}
    client.read([variable("fast")], how="lttb", max_rows=1000)
    assert [(body["Type"], body["Points"]) for _, body in server.requests] == [("lttb", 600), ("lttb", 400)]
    client._drivers = {"buffer": Cloud(), "history": Cloud()}
    with pytest.raises(NotImplementedError, match="min"):
        client.read([variable("fast")], how="lttb", max_rows=1000)


# ---- fetch_buffer and fetch_history on GI.cloud

@pytest.mark.parametrize("hours", [1, 24, 24 * 7, 24 * 30, 24 * 365])
@pytest.mark.parametrize("points", [500, 2048, 5000])
def test_fetch_never_asks_gi_cloud_for_too_many_averages(hours, points):
    duration = hours * 3_600_000
    resolution = _resolution_that_fits(_resolution_for_points(duration, points), duration)
    assert resolution is None or resolution.value not in WIDTHS or duration / WIDTHS[resolution.value] <= 43_200
    assert _resolution_that_fits(Resolution.RAW, duration) is Resolution.RAW


def test_fetch_history_reads_the_whole_measurement_and_only_this_one():
    async def bearer():
        return "token"

    driver = CloudGQLDriver(SimpleNamespace(bearer=bearer), None)
    driver._vm_cache["fast"] = {"v": "a0"}
    queries = []

    async def gql(query):
        queries.append(query)
        if "measurementPeriods" in query:
            return {"measurementPeriods": [{"mid": "m1", "minTs": T0, "maxTs": T0 + 3_600_000, "sampleRate": 1}]}
        return {"analytics": {"ts": [T0], "a0": {"avg": [1.0]}}}

    driver._gql = gql
    asyncio.run(driver.fetch_history([VarSelector(SID="fast", VID="v")], measurement_id="m1", points=100))
    assert f"from: {T0}, to: {T0 + 3_601_000}" in queries[-1] and 'mid: "m1"' in queries[-1]

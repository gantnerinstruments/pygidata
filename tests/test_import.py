import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from gi_data.drivers.cloud_gql import CloudGQLDriver
from gi_data.drivers.local_http import HTTPTimeSeriesDriver
from gi_data.mapping.models import VarSelector


class FakeHTTP:
    def __init__(self, refuse=False):
        self.calls, self.refuse = [], refuse

    async def post(self, url, json=None, content=None, headers=None):
        self.calls.append(("POST", url, json if content is None else content))
        if content is not None and self.refuse:
            raise RuntimeError("409")
        return SimpleNamespace(json=lambda: {"Data": {"SessionID": "s1"}})

    async def delete(self, url):
        self.calls.append(("DELETE", url, None))


async def _bearer():
    return "token"


def driver(name, http):
    auth = SimpleNamespace(bearer=_bearer)
    return CloudGQLDriver(auth, http) if name == "cloud" else HTTPTimeSeriesDriver(auth, http, None, "history")


both = pytest.mark.parametrize("name", ["cloud", "local"])


@both
def test_one_import_opens_and_closes_its_session(name):
    http = FakeHTTP()

    assert asyncio.run(driver(name, http).import_csv("id", "name", b"csv", sample_rate=1 / 3600)) == "s1"
    assert [call[:2] for call in http.calls] == [("POST", "/history/data/import"), ("POST", "/history/data/import/s1"),
                                                 ("DELETE", "/history/data/import/s1")]
    assert float(http.calls[0][2]["SampleRate"]) == 1 / 3600


@both
def test_a_session_can_be_continued(name):
    http = FakeHTTP()

    async def run():
        used = driver(name, http)
        session = await used.import_csv("id", "name", b"1", close_session=False)
        assert await used.import_csv("id", "name", b"2", session_id=session, close_session=False) == session
        await used.close_import_session(session)

    asyncio.run(run())
    assert [call[1] for call in http.calls] == ["/history/data/import"] + ["/history/data/import/s1"] * 3
    assert [call[0] for call in http.calls] == ["POST", "POST", "POST", "DELETE"]


@both
def test_a_refused_import_never_leaves_its_session_open(name):
    http = FakeHTTP(refuse=True)

    with pytest.raises(RuntimeError):
        asyncio.run(driver(name, http).import_csv("id", "name", b"1", close_session=False))
    assert http.calls[-1][:2] == ("DELETE", "/history/data/import/s1")


def test_a_local_stream_can_be_deleted():
    http = FakeHTTP()

    asyncio.run(driver("local", http).delete_buffer_source("id"))
    assert http.calls == [("DELETE", "/buffer/structure/sources/id", None)]


@pytest.mark.parametrize("body", ['{"Success":true,"Message":"Loaded data","Total":1,"Data":', '{"Success":true,"Data":{}}'])
@pytest.mark.parametrize("fetch", ["fetch_buffer", "fetch_history"])
def test_a_time_range_without_data_is_empty(body, fetch):
    class HTTP:
        async def post(self, url, **_):
            return SimpleNamespace(text=body, json=lambda: json.loads(body))

    more = {"measurement_id": uuid4()} if fetch == "fetch_history" else {}
    selector = VarSelector(SID=str(uuid4()), VID=uuid4())
    assert asyncio.run(getattr(driver("local", HTTP()), fetch)([selector], start_ms=1, end_ms=2, **more)).empty

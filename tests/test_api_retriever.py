import asyncio
import threading
import zipfile
from unittest.mock import MagicMock

import pytest

from hdx.scraper.acmad.api_retriever import APIRetriever

DOWNLOAD_URL = "https://example.org/download/file/1/"


def make_retriever(configuration, json_responses, download_file=None):
    """json_responses: callable(url) -> dict or raises"""
    retriever = MagicMock()
    retriever.download_json.side_effect = lambda url: (
        {} if "get_available_datasets" in url else json_responses(url)
    )
    retriever.download_file.return_value = download_file
    api = APIRetriever(configuration, retriever)
    api._retry_wait = 0
    return api, retriever


@pytest.fixture
def zip_path(tmp_path):
    path = tmp_path / "good.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("a.tif", "data")
    return path


def poll(url):
    return {"status": "done", "download_url": DOWNLOAD_URL}


class TestAPIRetriever:
    def test_success(self, configuration, zip_path):
        def responses(url):
            if "bulk_download_data" in url:
                return {"status_url": "https://example.org/status/1/"}
            return poll(url)

        api, retriever = make_retriever(configuration, responses, zip_path)
        result = asyncio.run(api._download_year("spi", 2020))
        assert result == ("spi", 2020, zip_path)
        retriever.download_file.assert_called_once_with(DOWNLOAD_URL)

    def test_retry_then_success(self, configuration, zip_path):
        calls = {"n": 0}

        def responses(url):
            if "bulk_download_data" in url:
                calls["n"] += 1
                if calls["n"] < 3:
                    raise OSError("Setup of Streaming Download failed!")
                return {"status_url": "https://example.org/status/1/"}
            return poll(url)

        api, _ = make_retriever(configuration, responses, zip_path)
        result = asyncio.run(api._download_year("spi", 2020))
        assert result == ("spi", 2020, zip_path)
        assert calls["n"] == 3

    def test_retry_failed_job_then_give_up(self, configuration):
        calls = {"n": 0}

        def responses(url):
            if "bulk_download_data" in url:
                calls["n"] += 1
                return {"status_url": "https://example.org/status/1/"}
            return {"status": "failed", "error": "boom"}

        api, _ = make_retriever(configuration, responses)
        result = asyncio.run(api._download_year("spi", 2020))
        assert result == ("spi", 2020, None)
        assert calls["n"] == api._attempts

    def test_unsupported_skipped_without_retry(self, configuration):
        calls = {"n": 0}

        def responses(url):
            if "bulk_download_data" in url:
                calls["n"] += 1
                return {"status_url": "https://example.org/status/1/"}
            return {
                "status": "failed",
                "error": "Bulk download is not supported for 'gpcc'",
            }

        api, _ = make_retriever(configuration, responses)
        gpcc = "gpcc_monthly_precipitation"
        assert asyncio.run(api._download_year(gpcc, 2008)) == (gpcc, 2008, None)
        assert calls["n"] == 1
        assert gpcc in api._unsupported
        # later years are skipped without submitting a job
        assert asyncio.run(api._download_year(gpcc, 2009)) == (gpcc, 2009, None)
        assert calls["n"] == 1

    def test_failed_years_tracked_excluding_unsupported(self, configuration):
        api, _ = make_retriever(configuration, lambda url: {})

        async def fake_download_year(data_type, year):
            if data_type == "gpcc_monthly_precipitation":
                api._unsupported.add(data_type)
                return data_type, year, None
            return data_type, year, None if year == 2021 else f"{year}.zip"

        api._download_year = fake_download_year
        # the shared test configuration has these data types removed
        api._configuration = {
            "spi": {"name": "spi"},
            "gpcc_monthly_precipitation": {"name": "gpcc"},
        }
        api._available_data_types = {
            "spi": {"start_year": 2020, "latest_year": 2022},
            "gpcc_monthly_precipitation": {"start_year": 2007, "latest_year": 2008},
        }
        zipped = asyncio.run(api.download())
        assert zipped == {"spi": {2020: "2020.zip", 2022: "2022.zip"}}
        assert api.get_failed() == {"spi": [2021]}

    def test_no_data_not_retried_or_failed(self, configuration, monkeypatch):
        calls = {"n": 0}

        def responses(url):
            if "bulk_download_data" in url:
                calls["n"] += 1
                return {"status_url": "https://example.org/status/1/"}
            return {
                "status": "failed",
                "error": "No data available for sma between 2012 and 2012",
            }

        monkeypatch.setitem(configuration, "sma", {"name": "sma"})
        api, _ = make_retriever(configuration, responses)
        api._available_data_types = {"sma": {"start_year": 2012, "latest_year": 2012}}
        assert asyncio.run(api.download()) == {}
        assert calls["n"] == 1
        assert api.get_failed() == {}

    def test_no_data_message_must_match_year(self, configuration):
        calls = {"n": 0}

        def responses(url):
            if "bulk_download_data" in url:
                calls["n"] += 1
                return {"status_url": "https://example.org/status/1/"}
            return {"status": "failed", "error": "No data available yet, processing"}

        api, _ = make_retriever(configuration, responses)
        result = asyncio.run(api._download_year("sma", 2012))
        assert result == ("sma", 2012, None)
        assert calls["n"] == api._attempts
        assert api._no_data == set()

    def test_mixed_no_data_and_failed_years(self, configuration, monkeypatch, zip_path):
        no_data = "No data available for sma between 2012 and 2012"

        def responses(url):
            if "bulk_download_data" in url:
                return {"status_url": "https://example.org/status/?" + url[-30:]}
            if "start_year=2012" in url:
                return {"status": "failed", "error": no_data}
            if "start_year=2013" in url:
                return {"status": "failed", "error": "boom"}
            return poll(url)

        monkeypatch.setitem(configuration, "sma", {"name": "sma"})
        api, _ = make_retriever(configuration, responses, zip_path)
        api._available_data_types = {"sma": {"start_year": 2012, "latest_year": 2014}}
        assert asyncio.run(api.download()) == {"sma": {2014: zip_path}}
        assert api.get_failed() == {"sma": [2013]}

    def test_invalid_download_retried(self, configuration, tmp_path):
        bad = tmp_path / "bad"
        bad.write_text('{"job_id": "1", "status": "running"}')
        empty = tmp_path / "empty.zip"
        with zipfile.ZipFile(empty, "w"):
            pass
        api, retriever = make_retriever(configuration, self._ok, bad)
        retriever.download_file.side_effect = [bad, empty, bad]
        result = asyncio.run(api._download_year("spi", 2020))
        assert result == ("spi", 2020, None)
        assert retriever.download_file.call_count == 3

    def test_invalid_then_valid_download(self, configuration, tmp_path, zip_path):
        bad = tmp_path / "bad"
        bad.write_text("{}")
        api, retriever = make_retriever(configuration, self._ok, bad)
        retriever.download_file.side_effect = [bad, zip_path]
        result = asyncio.run(api._download_year("spi", 2020))
        assert result == ("spi", 2020, zip_path)

    def test_retriever_calls_serialised(self, configuration, zip_path):
        active = {"n": 0, "max": 0}
        guard = threading.Lock()

        def tracked(result):
            def fn(*args):
                with guard:
                    active["n"] += 1
                    active["max"] = max(active["max"], active["n"])
                threading.Event().wait(0.01)
                with guard:
                    active["n"] -= 1
                return result(*args) if callable(result) else result

            return fn

        api, retriever = make_retriever(configuration, self._ok, zip_path)
        retriever.download_json.side_effect = tracked(
            lambda url: {} if "get_available_datasets" in url else self._ok(url)
        )
        retriever.download_file.side_effect = tracked(zip_path)

        async def run():
            return await asyncio.gather(
                *(api._download_year("spi", y) for y in range(2001, 2009))
            )

        results = asyncio.run(run())
        assert all(r[2] == zip_path for r in results)
        assert active["max"] == 1

    @staticmethod
    def _ok(url):
        if "bulk_download_data" in url:
            return {"status_url": "https://example.org/status/1/"}
        return poll(url)

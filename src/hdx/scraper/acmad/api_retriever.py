import asyncio
import logging
import re
import threading
import time
import zipfile
from asyncio import to_thread
from pathlib import Path
from timeit import default_timer as timer

from hdx.api.configuration import Configuration
from hdx.utilities.retriever import Retrieve

logger = logging.getLogger(__name__)


class APIRetriever:
    """APIRetriever class"""

    def __init__(self, configuration: Configuration, retriever: Retrieve):
        self._configuration = configuration
        self._retriever = retriever
        self._base_url = configuration["base_url"]
        self._available_data_types = self.available_data_types()
        self._unsupported = set()
        self._no_data = set()
        self._failed = {}
        # The downloader keeps one response object, so it is not thread safe
        self._lock = threading.Lock()
        self._attempts = 3
        self._retry_wait = 30

    def available_data_types(self) -> dict:
        get_datasets_endpoint = self._configuration["get_datasets_endpoint"]
        url = f"{self._base_url}{get_datasets_endpoint}"
        return self._retriever.download_json(url)

    def _download_json(self, url: str) -> dict:
        with self._lock:
            return self._retriever.download_json(url)

    def _download_file(self, url: str) -> Path:
        """Download a zip, raising if the result is not a zip with content."""
        with self._lock:
            path = self._retriever.download_file(url)
        if not zipfile.is_zipfile(path) or not zipfile.ZipFile(path).namelist():
            raise ValueError(f"Downloaded file from {url} is not a non-empty zip")
        return path

    def get_failed(self) -> dict:
        """Years that could not be downloaded per data type, excluding data types
        the API reports as unsupported and years it reports as having no data."""
        return self._failed

    def get_available_data_types(self) -> dict:
        return self._available_data_types

    async def poll_status(
        self, data_type: str, url: str, timeout: int = 600, check_interval: int = 5
    ) -> tuple[bool, str]:
        start_time = time.time()

        while True:
            # Check timeout
            if time.time() - start_time > timeout:
                return False, "timed out"

            # Await the network call
            json = await to_thread(self._download_json, url)

            current_status = json.get("status")

            if current_status == "done":
                return True, json["download_url"]

            if current_status == "failed":
                return False, f"failed: {json.get('error')}"

            await asyncio.sleep(check_interval)

    async def _try_download(
        self, data_type: str, year: int
    ) -> tuple[Path | None, bool]:
        """Single download attempt. Returns the file (or None) and whether to retry."""
        try:
            download_endpoint = self._configuration["download_endpoint"].format(
                data_type, year, year
            )
            url = f"{self._base_url}{download_endpoint}"

            json = await to_thread(self._download_json, url)

            success, download_url = await self.poll_status(
                data_type, json["status_url"]
            )

            if success:
                # Only poll asynchronously. Download one file at a time.
                return self._download_file(download_url), False
            if "not supported" in download_url:
                if data_type not in self._unsupported:
                    logger.warning(
                        f"{data_type}: Skipping as API reports: {download_url}"
                    )
                    self._unsupported.add(data_type)
                return None, False
            if re.search(
                rf"No data available for \S+ between {year} and {year}\b",
                download_url,
            ):
                logger.warning(f"{data_type}: No data for {year}: {download_url}")
                self._no_data.add((data_type, year))
                return None, False
            logger.warning(
                f"{data_type}: Download of data for {year} failed: {download_url}"
            )
        except Exception as e:
            logger.warning(f"{data_type}: Exception downloading {year}: {e}")
        return None, True

    async def _download_year(
        self, data_type: str, year: int
    ) -> tuple[str, int, Path | None]:
        """
        Helper method to handle the logic for a single year, with retries.
        This allows us to schedule all years concurrently.
        """
        for attempt in range(1, self._attempts + 1):
            if data_type in self._unsupported:
                return data_type, year, None
            file_data, retry = await self._try_download(data_type, year)
            if file_data is not None or not retry:
                return data_type, year, file_data
            if attempt < self._attempts:
                await asyncio.sleep(self._retry_wait * attempt)
        logger.error(
            f"{data_type}: Giving up on {year} after {self._attempts} attempts"
        )
        return data_type, year, None

    async def download(self) -> dict:
        self._unsupported = set()
        self._no_data = set()
        semaphore = asyncio.Semaphore(5)

        # 2. Define a wrapper that respects the semaphore
        async def bounded_download(dt, y):
            async with semaphore:
                return await self._download_year(dt, y)

        tasks = []
        for data_type, data_type_info in self._available_data_types.items():
            dataset_info = self._configuration.get(data_type)
            if not dataset_info:
                continue
            start_year = data_type_info["start_year"]
            end_year = data_type_info["latest_year"]
            for year in range(start_year, end_year + 1):
                tasks.append(bounded_download(data_type, year))

        results = await asyncio.gather(*tasks)

        zipped_tifs = {}

        self._failed = {}
        for data_type, year, path in results:
            if path is None:
                if (
                    data_type not in self._unsupported
                    and (data_type, year) not in self._no_data
                ):
                    self._failed.setdefault(data_type, []).append(year)
                continue

            if data_type not in zipped_tifs:
                zipped_tifs[data_type] = {}

            zipped_tifs[data_type][year] = path

        for data_type in {dt for dt, _ in self._no_data}:
            no_data_years = sorted(y for dt, y in self._no_data if dt == data_type)
            logger.warning(f"{data_type}: No data for years {no_data_years}")
            if data_type not in zipped_tifs:
                logger.error(f"{data_type}: No data for any year, skipping")
        return zipped_tifs

    def process(self) -> dict:
        """Runs rsync asynchronously to get output and error streams

        Returns:
            dict: zipped tif paths
        """

        start_time = timer()
        zipped_tifs = asyncio.run(self.download())
        logger.info(f"Execution time: {timer() - start_time} seconds")
        return zipped_tifs

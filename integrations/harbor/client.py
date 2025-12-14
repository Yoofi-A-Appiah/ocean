import base64
from http import HTTPStatus
from typing import Any, AsyncGenerator, Optional
from urllib.parse import quote

import httpx
from loguru import logger
from port_ocean.context.ocean import ocean
from port_ocean.helpers.async_client import OceanAsyncClient
from port_ocean.helpers.retry import RetryConfig
from port_ocean.utils.cache import cache_iterator_result

from rate_limiter import HarborRateLimiter, MAX_CONCURRENT_REQUESTS

DEFAULT_PAGE_SIZE = 100
API_VERSION = "v2.0"


class HarborClient:
    def __init__(
        self,
        harbor_url: str,
        robot_name: str,
        robot_token: str,
        app_host: Optional[str] = None,
        page_size: int = DEFAULT_PAGE_SIZE,
        project_visibility_filter: Optional[list[str]] = None,
        project_name_filter: Optional[str] = None,
        artifact_severity_threshold: Optional[str] = None,
    ):
        self.harbor_url = harbor_url.rstrip("/")
        self.robot_name = robot_name
        self.robot_token = robot_token
        self.app_host = app_host
        self.page_size = page_size
        self.project_visibility_filter = project_visibility_filter or []
        self.project_name_filter = project_name_filter
        self.artifact_severity_threshold = artifact_severity_threshold

        self.http_client = OceanAsyncClient(
            retry_config=RetryConfig(
                additional_retry_status_codes=[
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    HTTPStatus.BAD_GATEWAY,
                    HTTPStatus.SERVICE_UNAVAILABLE,
                ],
                retry_after_headers=["x-ratelimit-reset"],
            ),
            timeout=ocean.config.client_timeout,
        )
        self.http_client.headers.update(self.headers)
        self._rate_limiter = HarborRateLimiter(max_concurrent=MAX_CONCURRENT_REQUESTS)

    @classmethod
    def from_ocean_configuration(cls) -> "HarborClient":
        return cls(
            harbor_url=ocean.integration_config["harbor_url"],
            robot_name=ocean.integration_config["harbor_robot_name"],
            robot_token=ocean.integration_config["harbor_robot_token"],
            app_host=ocean.integration_config.get("app_host"),
            page_size=ocean.integration_config.get("page_size", DEFAULT_PAGE_SIZE),
            project_visibility_filter=ocean.integration_config.get(
                "project_visibility_filter"
            ),
            project_name_filter=ocean.integration_config.get("project_name_filter"),
            artifact_severity_threshold=ocean.integration_config.get(
                "artifact_severity_threshold"
            ),
        )

    @property
    def headers(self) -> dict[str, Any]:
        credentials = f"{self.robot_name}:{self.robot_token}"
        encoded_credentials = base64.b64encode(credentials.encode()).decode()
        return {
            "Content-Type": "application/json",
            "Authorization": f"Basic {encoded_credentials}",
        }

    @property
    def api_base_url(self) -> str:
        return f"{self.harbor_url}/api/{API_VERSION}"

    async def send_api_request(
        self,
        endpoint: str,
        method: str = "GET",
        query_params: Optional[dict[str, Any]] = None,
        json_data: Optional[dict[str, Any]] = None,
    ) -> Any:
        logger.debug(
            f"Sending API request to {method} {endpoint} with query params: {query_params}"
        )

        async with self._rate_limiter:
            try:
                response = await self.http_client.request(
                    method=method,
                    url=f"{self.api_base_url}/{endpoint}",
                    params=query_params,
                    json=json_data,
                )
                response.raise_for_status()

                if response.status_code == HTTPStatus.NO_CONTENT:
                    return {}

                return response.json()

            except httpx.HTTPStatusError as e:
                status_code = e.response.status_code
                if status_code == HTTPStatus.NOT_FOUND:
                    logger.debug(
                        f"Resource not found at endpoint '{endpoint}' with params: {query_params}"
                    )
                    return [] if method == "GET" else {}

                logger.error(
                    f"HTTP error for endpoint '{endpoint}': Status {status_code}, "
                    f"Method: {method}, Response: {e.response.text}"
                )
                raise

            except httpx.HTTPError as e:
                logger.error(f"HTTP error for endpoint '{endpoint}': {str(e)}")
                raise

            finally:
                if "response" in locals():
                    self._rate_limiter.update_rate_limits(response.headers, endpoint)

    async def paginate_request(
        self, endpoint: str, params: Optional[dict[str, Any]] = None
    ) -> AsyncGenerator[list[dict[str, Any]], None]:
        page = 1
        has_more_data = True

        while has_more_data:
            logger.debug(
                f"Fetching page {page} for {endpoint} with page_size: {self.page_size}"
            )

            try:
                query_params = {
                    "page": page,
                    "page_size": self.page_size,
                    **(params or {}),
                }

                data = await self.send_api_request(
                    endpoint=endpoint, query_params=query_params
                )

                if not data or not isinstance(data, list):
                    break

                yield data

                has_more_data = len(data) >= self.page_size
                if has_more_data:
                    page += 1

            except httpx.HTTPStatusError as e:
                logger.error(
                    f"Got {e.response.status_code} status code while fetching paginated data for {endpoint}"
                )
                raise
            except httpx.HTTPError as e:
                logger.error(f"HTTP error while paginating {endpoint}: {str(e)}")
                raise

    def _should_include_project(self, project: dict[str, Any]) -> bool:
        if self.project_visibility_filter:
            project_public = project.get("metadata", {}).get("public", "false")
            visibility = "public" if project_public == "true" else "private"
            if visibility not in self.project_visibility_filter:
                logger.debug(
                    f"Filtering out project {project.get('name')} due to visibility: {visibility}"
                )
                return False

        if self.project_name_filter:
            project_name = project.get("name", "")
            filter_pattern = self.project_name_filter.replace("*", "")
            if self.project_name_filter.startswith("*"):
                if not project_name.endswith(filter_pattern):
                    return False
            elif self.project_name_filter.endswith("*"):
                if not project_name.startswith(filter_pattern):
                    return False
            elif filter_pattern not in project_name:
                return False

        return True

    @cache_iterator_result()
    async def get_projects(self) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info("Fetching Harbor projects")
        async for projects in self.paginate_request("projects"):
            filtered_projects = [
                project for project in projects if self._should_include_project(project)
            ]
            if filtered_projects:
                yield filtered_projects

    @cache_iterator_result()
    async def get_users(self) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info("Fetching Harbor users")
        async for users in self.paginate_request("users"):
            yield users

    async def get_repositories(
        self, project_name: str
    ) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info(f"Fetching repositories for project: {project_name}")
        endpoint = f"projects/{quote(project_name, safe='')}/repositories"
        async for repositories in self.paginate_request(endpoint):
            yield repositories

    @cache_iterator_result()
    async def get_all_repositories(self) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info("Fetching all repositories across all projects")
        async for projects in self.get_projects():
            for project in projects:
                project_name = project.get("name")
                if not project_name:
                    continue

                try:
                    async for repositories in self.get_repositories(project_name):
                        yield repositories
                except Exception as e:
                    logger.warning(
                        f"Failed to fetch repositories for project {project_name}: {e}"
                    )
                    continue

    async def get_artifacts(
        self, project_name: str, repository_name: str
    ) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info(
            f"Fetching artifacts for repository: {project_name}/{repository_name}"
        )
        repo_name_encoded = quote(repository_name.split("/")[-1], safe="")
        endpoint = f"projects/{quote(project_name, safe='')}/repositories/{repo_name_encoded}/artifacts"

        async for artifacts in self.paginate_request(
            endpoint, params={"with_scan_overview": "true"}
        ):
            yield artifacts

    def _get_severity_priority(self, severity: str) -> int:
        severity_map = {
            "critical": 5,
            "high": 4,
            "medium": 3,
            "low": 2,
            "none": 1,
            "unknown": 0,
        }
        return severity_map.get(severity.lower(), 0)

    def _should_include_artifact(self, artifact: dict[str, Any]) -> bool:
        if not self.artifact_severity_threshold:
            return True

        scan_overview = artifact.get("scan_overview", {})
        if not scan_overview:
            return True

        threshold_priority = self._get_severity_priority(
            self.artifact_severity_threshold
        )

        for _, scan_result in scan_overview.items():
            severity = scan_result.get("severity", "none")
            if self._get_severity_priority(severity) >= threshold_priority:
                return True

        logger.debug(
            f"Filtering out artifact {artifact.get('digest')} - severity below threshold"
        )
        return False

    @cache_iterator_result()
    async def get_all_artifacts(self) -> AsyncGenerator[list[dict[str, Any]], None]:
        logger.info("Fetching all artifacts across all repositories")
        async for repositories in self.get_all_repositories():
            for repository in repositories:
                repo_full_name = repository.get("name")

                if not repo_full_name or "/" not in repo_full_name:
                    continue

                project_name, _ = repo_full_name.split("/", 1)

                try:
                    async for artifacts in self.get_artifacts(
                        project_name, repo_full_name
                    ):
                        filtered_artifacts = [
                            artifact
                            for artifact in artifacts
                            if self._should_include_artifact(artifact)
                        ]

                        if filtered_artifacts:
                            yield filtered_artifacts

                except Exception as e:
                    logger.warning(
                        f"Failed to fetch artifacts for {repo_full_name}: {e}"
                    )
                    continue

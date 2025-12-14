import base64
import pytest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
from port_ocean.context.ocean import initialize_port_ocean_context
from port_ocean.exceptions.context import PortOceanContextAlreadyInitializedError

from client import HarborClient


TEST_CONFIG: dict[str, Any] = {
    "harborUrl": "https://harbor.example.com",
    "harborRobotName": "robot$test",
    "harborRobotToken": "test-token-12345",
    "pageSize": 10,
}


@pytest.fixture(autouse=True)
def mock_ocean_context() -> None:
    try:
        mock_ocean_app = MagicMock()
        mock_ocean_app.config.integration.config = TEST_CONFIG
        mock_ocean_app.config.client_timeout = 30.0
        mock_ocean_app.cache_provider = AsyncMock()
        mock_ocean_app.cache_provider.get.return_value = None
        initialize_port_ocean_context(mock_ocean_app)
    except PortOceanContextAlreadyInitializedError:
        pass


@pytest.fixture
def client() -> HarborClient:
    return HarborClient(
        harbor_url=TEST_CONFIG["harborUrl"],
        robot_name=TEST_CONFIG["harborRobotName"],
        robot_token=TEST_CONFIG["harborRobotToken"],
        page_size=TEST_CONFIG["pageSize"],
    )


class TestAuthentication:
    def test_basic_auth_headers(self, client: HarborClient) -> None:
        headers = client.headers
        assert "Authorization" in headers
        assert headers["Authorization"].startswith("Basic ")

        auth_value = headers["Authorization"].split(" ")[1]
        decoded = base64.b64decode(auth_value).decode()
        expected = f"{TEST_CONFIG['harborRobotName']}:{TEST_CONFIG['harborRobotToken']}"
        assert decoded == expected


class TestPagination:
    @pytest.mark.asyncio
    async def test_multiple_pages(self, client: HarborClient) -> None:
        responses = [
            MagicMock(
                status_code=200, json=lambda: [{"id": i} for i in range(10)], headers={}
            ),
            MagicMock(status_code=200, json=lambda: [], headers={}),
        ]

        with patch.object(client.http_client, "request", side_effect=responses):
            collected = []
            async for page in client.paginate_request("projects"):
                collected.extend(page)

            assert len(collected) == 10


class TestFilters:
    @pytest.mark.asyncio
    async def test_project_visibility_filter(self) -> None:
        client = HarborClient(
            harbor_url=TEST_CONFIG["harborUrl"],
            robot_name=TEST_CONFIG["harborRobotName"],
            robot_token=TEST_CONFIG["harborRobotToken"],
            project_visibility_filter=["public"],
        )

        projects = [
            {"name": "lib", "metadata": {"public": "true"}},
            {"name": "private", "metadata": {"public": "false"}},
        ]

        mock_response = MagicMock(status_code=200, json=lambda: projects, headers={})

        with patch.object(client.http_client, "request", return_value=mock_response):
            collected = []
            async for batch in client.get_projects():
                collected.extend(batch)

            assert len(collected) == 1
            assert collected[0]["name"] == "lib"

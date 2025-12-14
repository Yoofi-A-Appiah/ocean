import hashlib
import hmac
import json
import pytest
from unittest.mock import AsyncMock, MagicMock
from port_ocean.context.ocean import initialize_port_ocean_context
from port_ocean.exceptions.context import PortOceanContextAlreadyInitializedError
from port_ocean.core.handlers.webhook.webhook_event import WebhookEvent
from port_ocean.core.handlers.port_app_config.models import (
    ResourceConfig,
    Selector,
    PortResourceConfig,
    EntityMapping,
    MappingsConfig,
)

from webhook_processors.artifacts import ArtifactWebhookProcessor
from webhook_processors.projects import ProjectWebhookProcessor


TEST_WEBHOOK_SECRET = "test-secret-12345"


@pytest.fixture(autouse=True)
def mock_ocean_context() -> None:
    try:
        mock_ocean_app = MagicMock()
        mock_ocean_app.config.integration.config = {
            "harborUrl": "https://harbor.example.com",
            "harborRobotName": "robot$test",
            "harborRobotToken": "token",
            "webhookSecret": TEST_WEBHOOK_SECRET,
        }
        mock_ocean_app.config.client_timeout = 30.0
        mock_ocean_app.cache_provider = AsyncMock()
        mock_ocean_app.cache_provider.get.return_value = None
        initialize_port_ocean_context(mock_ocean_app)
    except PortOceanContextAlreadyInitializedError:
        pass


@pytest.fixture
def mock_webhook_event() -> WebhookEvent:
    return WebhookEvent(
        trace_id="test-trace-id",
        payload={"type": "PUSH_ARTIFACT", "event_data": {}},
        headers={},
    )


@pytest.fixture
def artifact_processor(mock_webhook_event: WebhookEvent) -> ArtifactWebhookProcessor:
    return ArtifactWebhookProcessor(event=mock_webhook_event)


@pytest.fixture
def project_processor(mock_webhook_event: WebhookEvent) -> ProjectWebhookProcessor:
    return ProjectWebhookProcessor(event=mock_webhook_event)


@pytest.fixture
def resource_config() -> ResourceConfig:
    return ResourceConfig(
        kind="artifact",
        selector=Selector(query="true"),
        port=PortResourceConfig(
            entity=MappingsConfig(
                mappings=EntityMapping(
                    identifier=".id",
                    title=".name",
                    blueprint='"harborArtifact"',
                    properties={},
                )
            )
        ),
    )


class TestWebhookSignatureValidation:
    @pytest.mark.asyncio
    async def test_valid_signature(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = {"type": "PUSH_ARTIFACT", "event_data": {}}

        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        signature = hmac.new(
            TEST_WEBHOOK_SECRET.encode("utf-8"), payload_bytes, hashlib.sha256
        ).hexdigest()

        headers = {"authorization": f"sha256={signature}"}

        is_valid = await artifact_processor.authenticate(payload, headers)
        assert is_valid is True

    @pytest.mark.asyncio
    async def test_invalid_signature(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = {"type": "PUSH_ARTIFACT", "event_data": {}}
        headers = {"authorization": "sha256=invalid_signature"}

        is_valid = await artifact_processor.authenticate(payload, headers)
        assert is_valid is False

    @pytest.mark.asyncio
    async def test_missing_signature(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = {"type": "PUSH_ARTIFACT", "event_data": {}}
        headers = {}

        is_valid = await artifact_processor.authenticate(payload, headers)
        assert is_valid is False


class TestArtifactWebhookProcessor:
    @pytest.mark.asyncio
    async def test_should_process_push_event(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "PUSH_ARTIFACT"}, headers={}
        )
        processor = ArtifactWebhookProcessor(event=event)

        should_process = await processor.should_process_event(event)
        assert should_process is True

    @pytest.mark.asyncio
    async def test_should_process_delete_event(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "DELETE_ARTIFACT"}, headers={}
        )
        processor = ArtifactWebhookProcessor(event=event)

        should_process = await processor.should_process_event(event)
        assert should_process is True

    @pytest.mark.asyncio
    async def test_should_not_process_other_events(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "PROJECT_QUOTA"}, headers={}
        )
        processor = ArtifactWebhookProcessor(event=event)

        should_process = await processor.should_process_event(event)
        assert should_process is False

    @pytest.mark.asyncio
    async def test_get_matching_kinds(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "PUSH_ARTIFACT"}, headers={}
        )
        processor = ArtifactWebhookProcessor(event=event)

        kinds = await processor.get_matching_kinds(event)
        assert kinds == ["artifact"]

    @pytest.mark.asyncio
    async def test_handle_delete_event(
        self, resource_config: ResourceConfig, mock_webhook_event: WebhookEvent
    ) -> None:
        processor = ArtifactWebhookProcessor(event=mock_webhook_event)
        payload = {
            "type": "DELETE_ARTIFACT",
            "event_data": {
                "repository": {"namespace": "library", "name": "nginx"},
                "resources": [{"digest": "sha256:abc123", "tag": "latest"}],
            },
        }

        result = await processor.handle_event(payload, resource_config)

        assert len(result.deleted_raw_results) == 1
        assert result.deleted_raw_results[0]["digest"] == "sha256:abc123"
        assert len(result.updated_raw_results) == 0


class TestProjectWebhookProcessor:
    @pytest.mark.asyncio
    async def test_should_process_quota_event(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "PROJECT_QUOTA"}, headers={}
        )
        processor = ProjectWebhookProcessor(event=event)

        should_process = await processor.should_process_event(event)
        assert should_process is True

    @pytest.mark.asyncio
    async def test_get_matching_kinds(self) -> None:
        event = WebhookEvent(
            trace_id="test", payload={"type": "PROJECT_QUOTA"}, headers={}
        )
        processor = ProjectWebhookProcessor(event=event)

        kinds = await processor.get_matching_kinds(event)
        assert kinds == ["project"]


class TestWebhookPayloadValidation:
    @pytest.mark.asyncio
    async def test_valid_payload(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = {"type": "PUSH_ARTIFACT", "event_data": {}}

        is_valid = await artifact_processor.validate_payload(payload)
        assert is_valid is True

    @pytest.mark.asyncio
    async def test_invalid_payload_missing_type(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = {"event_data": {}}

        is_valid = await artifact_processor.validate_payload(payload)
        assert is_valid is False

    @pytest.mark.asyncio
    async def test_invalid_payload_not_dict(
        self, artifact_processor: ArtifactWebhookProcessor
    ) -> None:
        payload = "not a dictionary"

        is_valid = await artifact_processor.validate_payload(payload)
        assert is_valid is False

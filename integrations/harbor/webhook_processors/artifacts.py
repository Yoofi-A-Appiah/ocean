from loguru import logger
from port_ocean.core.handlers.port_app_config.models import ResourceConfig
from port_ocean.core.handlers.webhook.webhook_event import (
    EventPayload,
    WebhookEvent,
    WebhookEventRawResults,
)

from client import HarborClient
from webhook_processors.abstract import HarborAbstractWebhookProcessor

ARTIFACT_PUSH_EVENTS = ["PUSH_ARTIFACT"]
ARTIFACT_DELETE_EVENTS = ["DELETE_ARTIFACT"]
ARTIFACT_SCAN_EVENTS = ["SCANNING_COMPLETED", "SCANNING_FAILED", "SCANNING_STOPPED"]


class ArtifactWebhookProcessor(HarborAbstractWebhookProcessor):
    async def should_process_event(self, event: WebhookEvent) -> bool:
        event_type = event.payload.get("type", "")
        return event_type in (
            ARTIFACT_PUSH_EVENTS + ARTIFACT_DELETE_EVENTS + ARTIFACT_SCAN_EVENTS
        )

    async def get_matching_kinds(self, event: WebhookEvent) -> list[str]:
        return ["artifact"]

    async def handle_event(
        self, payload: EventPayload, resource_config: ResourceConfig
    ) -> WebhookEventRawResults:
        event_type = payload.get("type", "")
        event_data = payload.get("event_data", {})

        if event_type in ARTIFACT_DELETE_EVENTS:
            artifact = self._extract_artifact_from_event(event_data)
            logger.info(
                f"Artifact deleted: {artifact.get('digest')} from {event_data.get('repository', {}).get('name')}"
            )
            return WebhookEventRawResults(
                updated_raw_results=[], deleted_raw_results=[artifact]
            )

        client = HarborClient.from_ocean_configuration()
        project_name = event_data.get("repository", {}).get("namespace")
        repo_name = event_data.get("repository", {}).get("name")
        artifact_tag = event_data.get("resources", [{}])[0].get("tag", "")

        if not project_name or not repo_name:
            logger.warning(f"Missing project or repository name in webhook payload")
            return WebhookEventRawResults(
                updated_raw_results=[], deleted_raw_results=[]
            )

        logger.info(
            f"Fetching artifact details for {event_type} event: "
            f"{project_name}/{repo_name}:{artifact_tag}"
        )

        artifacts = []
        try:
            async for artifact_batch in client.get_artifacts(project_name, repo_name):
                for artifact in artifact_batch:
                    if artifact_tag:
                        tags = [tag.get("name") for tag in artifact.get("tags", [])]
                        if artifact_tag in tags:
                            artifacts.append(artifact)
                            break
                    else:
                        artifacts.extend(artifact_batch)
                        break

        except Exception as e:
            logger.error(
                f"Failed to fetch artifact for {project_name}/{repo_name}: {e}"
            )

        logger.info(f"Webhook processed {len(artifacts)} artifacts for {event_type}")
        return WebhookEventRawResults(
            updated_raw_results=artifacts, deleted_raw_results=[]
        )

    def _extract_artifact_from_event(self, event_data: dict) -> dict:
        resources = event_data.get("resources", [{}])
        artifact_info = resources[0] if resources else {}

        return {
            "digest": artifact_info.get("digest", ""),
            "tag": artifact_info.get("tag", ""),
            "resource_url": artifact_info.get("resource_url", ""),
        }

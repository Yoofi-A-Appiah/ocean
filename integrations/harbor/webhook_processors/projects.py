from loguru import logger
from port_ocean.core.handlers.port_app_config.models import ResourceConfig
from port_ocean.core.handlers.webhook.webhook_event import (
    EventPayload,
    WebhookEvent,
    WebhookEventRawResults,
)

from client import HarborClient
from webhook_processors.abstract import HarborAbstractWebhookProcessor

PROJECT_EVENTS = ["PROJECT_QUOTA"]
REPOSITORY_EVENTS = ["PUSH_ARTIFACT", "DELETE_ARTIFACT"]


class ProjectWebhookProcessor(HarborAbstractWebhookProcessor):
    async def should_process_event(self, event: WebhookEvent) -> bool:
        event_type = event.payload.get("type", "")
        return event_type in PROJECT_EVENTS

    async def get_matching_kinds(self, event: WebhookEvent) -> list[str]:
        return ["project"]

    async def handle_event(
        self, payload: EventPayload, resource_config: ResourceConfig
    ) -> WebhookEventRawResults:
        event_data = payload.get("event_data", {})
        project_name = event_data.get("repository", {}).get("namespace")

        if not project_name:
            logger.warning("Missing project name in webhook payload")
            return WebhookEventRawResults(
                updated_raw_results=[], deleted_raw_results=[]
            )

        client = HarborClient.from_ocean_configuration()
        logger.info(f"Fetching project details for: {project_name}")

        projects = []
        try:
            async for project_batch in client.get_projects():
                for project in project_batch:
                    if project.get("name") == project_name:
                        projects.append(project)
                        break
                if projects:
                    break

        except Exception as e:
            logger.error(f"Failed to fetch project {project_name}: {e}")

        logger.info(f"Webhook processed {len(projects)} projects")
        return WebhookEventRawResults(
            updated_raw_results=projects, deleted_raw_results=[]
        )


class RepositoryWebhookProcessor(HarborAbstractWebhookProcessor):
    async def should_process_event(self, event: WebhookEvent) -> bool:
        event_type = event.payload.get("type", "")
        return event_type in REPOSITORY_EVENTS

    async def get_matching_kinds(self, event: WebhookEvent) -> list[str]:
        return ["repository"]

    async def handle_event(
        self, payload: EventPayload, resource_config: ResourceConfig
    ) -> WebhookEventRawResults:
        event_data = payload.get("event_data", {})
        project_name = event_data.get("repository", {}).get("namespace")
        repo_name = event_data.get("repository", {}).get("name")

        if not project_name or not repo_name:
            logger.warning("Missing project or repository name in webhook payload")
            return WebhookEventRawResults(
                updated_raw_results=[], deleted_raw_results=[]
            )

        client = HarborClient.from_ocean_configuration()
        logger.info(f"Fetching repository details for: {project_name}/{repo_name}")

        repositories = []
        try:
            async for repo_batch in client.get_repositories(project_name):
                for repo in repo_batch:
                    if repo.get("name") == repo_name:
                        repositories.append(repo)
                        break
                if repositories:
                    break

        except Exception as e:
            logger.error(f"Failed to fetch repository {project_name}/{repo_name}: {e}")

        logger.info(f"Webhook processed {len(repositories)} repositories")
        return WebhookEventRawResults(
            updated_raw_results=repositories, deleted_raw_results=[]
        )

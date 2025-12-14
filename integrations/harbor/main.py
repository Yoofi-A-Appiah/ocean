from loguru import logger
from port_ocean.context.ocean import ocean
from port_ocean.core.ocean_types import ASYNC_GENERATOR_RESYNC_TYPE

from client import HarborClient
from webhook_processors.artifacts import ArtifactWebhookProcessor
from webhook_processors.projects import (
    ProjectWebhookProcessor,
    RepositoryWebhookProcessor,
)

WEBHOOK_PATH = "/hook"


@ocean.on_resync("project")
async def on_project_resync(kind: str) -> ASYNC_GENERATOR_RESYNC_TYPE:
    logger.info(f"Listing Harbor resource: {kind}")
    harbor_client = HarborClient.from_ocean_configuration()

    async for projects in harbor_client.get_projects():
        logger.info(f"Received batch with {len(projects)} projects")
        yield projects


@ocean.on_resync("user")
async def on_user_resync(kind: str) -> ASYNC_GENERATOR_RESYNC_TYPE:
    logger.info(f"Listing Harbor resource: {kind}")
    harbor_client = HarborClient.from_ocean_configuration()

    async for users in harbor_client.get_users():
        logger.info(f"Received batch with {len(users)} users")
        yield users


@ocean.on_resync("repository")
async def on_repository_resync(kind: str) -> ASYNC_GENERATOR_RESYNC_TYPE:
    logger.info(f"Listing Harbor resource: {kind}")
    harbor_client = HarborClient.from_ocean_configuration()

    async for repositories in harbor_client.get_all_repositories():
        logger.info(f"Received batch with {len(repositories)} repositories")
        yield repositories


@ocean.on_resync("artifact")
async def on_artifact_resync(kind: str) -> ASYNC_GENERATOR_RESYNC_TYPE:
    logger.info(f"Listing Harbor resource: {kind}")
    harbor_client = HarborClient.from_ocean_configuration()

    async for artifacts in harbor_client.get_all_artifacts():
        logger.info(f"Received batch with {len(artifacts)} artifacts")
        yield artifacts


@ocean.on_start()
async def on_start() -> None:
    logger.info("Starting Harbor integration")

    if ocean.event_listener_type == "ONCE":
        logger.info("Skipping webhook creation because the event listener is ONCE")
        return

    if base_url := ocean.app.base_url:
        logger.info(f"Base URL configured: {base_url}")
        logger.info(
            f"Webhook endpoint available at: {base_url}/integration{WEBHOOK_PATH}"
        )
        logger.info(
            "Please configure Harbor webhooks manually to point to this endpoint"
        )
    else:
        logger.info("No base URL configured, webhooks will not be processed")


ocean.add_webhook_processor(WEBHOOK_PATH, ArtifactWebhookProcessor)
ocean.add_webhook_processor(WEBHOOK_PATH, ProjectWebhookProcessor)
ocean.add_webhook_processor(WEBHOOK_PATH, RepositoryWebhookProcessor)

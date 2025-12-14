import hashlib
import hmac

from loguru import logger
from port_ocean.context.ocean import ocean
from port_ocean.core.handlers.webhook.abstract_webhook_processor import (
    AbstractWebhookProcessor,
)
from port_ocean.core.handlers.webhook.webhook_event import EventHeaders, EventPayload


class HarborAbstractWebhookProcessor(AbstractWebhookProcessor):
    async def authenticate(self, payload: EventPayload, headers: EventHeaders) -> bool:
        webhook_secret = ocean.integration_config.get("webhookSecret")

        if not webhook_secret:
            logger.debug("No webhook secret configured, skipping signature validation")
            return True

        signature_header = headers.get("authorization")
        if not signature_header:
            logger.warning("Webhook received without authorization header")
            return False

        computed_signature = self._compute_signature(payload, webhook_secret)

        is_valid = hmac.compare_digest(signature_header, computed_signature)

        if not is_valid:
            logger.warning("Webhook signature validation failed")
            return False

        logger.debug("Webhook signature validated successfully")
        return True

    def _compute_signature(self, payload: EventPayload, secret: str) -> str:
        import json

        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        signature = hmac.new(
            secret.encode("utf-8"), payload_bytes, hashlib.sha256
        ).hexdigest()
        return f"sha256={signature}"

    async def validate_payload(self, payload: EventPayload) -> bool:
        if not isinstance(payload, dict):
            logger.warning(f"Invalid webhook payload type: {type(payload)}")
            return False

        if "type" not in payload:
            logger.warning("Webhook payload missing 'type' field")
            return False

        logger.debug(f"Webhook payload validated for event type: {payload.get('type')}")
        return True

"""Development-only release switches."""

import os

from chancery.common import ToolError


def agy_enabled():
    # Finish agy tasks in this state root before turning the switch off.
    # Re-enabling it restores the usual agy recovery path.
    return os.environ.get("CHANCERY_DEV_ENABLE_AGY") == "1"


def require_agy_support(provider, **refs):
    if provider == "agy" and not agy_enabled():
        raise ToolError("provider_unavailable", "This version does not support agy.",
                        provider=provider, reason="provider_disabled_in_release", **refs)

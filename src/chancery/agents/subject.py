"""Project public backend facts without inferring an account or vendor from a harness."""

import re

from .models import KNOWN_ORIGINS as _REGISTERED_ORIGINS, models_match, public_model_id
from .models import model_origin as _registered_origin
from .quota import agy_quota_group


# Exact registered IDs only (see agents/models.py). In particular, a shared
# quota group is not a model origin. DSH wire pairs resolve to their model.
KNOWN_ORIGINS = frozenset((*_REGISTERED_ORIGINS, "google"))


def model_origin(model, provider=None, *, override_path=None):
    return _registered_origin(model, provider, override_path=override_path) if isinstance(model, str) else None


def _fact(value, level="declared"):
    return {"value": value, "level": level if value is not None else "unknown"}


def subject(provider, route_id, model, *, level="declared", override_path=None):
    """The registration declares the route. The model evidence never identifies an account."""
    if route_id is None:
        route_id = "default"
    if not isinstance(route_id, str) or not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", route_id):
        route_id = None
    # A DSH wire pair is shown as its canonical model; unsafe text stays hidden.
    model = public_model_id(model)
    group = agy_quota_group(model, override_path=override_path) if provider == "agy" else None
    return {"harness": _fact(provider), "route": _fact(route_id), "model": _fact(model, level),
            "model_origin": _fact(model_origin(model, provider, override_path=override_path), level),
            "account_scope": _fact(group)}


def candidate_subject(provider, route_id, model, fresh, *, override_path=None):
    listed = (model is not None and fresh is not None and fresh.catalog_status == "observed"
              and fresh.last_refresh_error is None
              and any(models_match(model, listed_model, provider, glob=False)
                      for listed_model in (fresh.default_model, *(item.model for item in fresh.combinations))))
    return subject(provider, route_id, model, level="catalog" if listed else "declared", override_path=override_path)


def turn_subject(provider, route_id, requested, confirmed, *, override_path=None):
    if confirmed is not None:
        return subject(provider, route_id, confirmed, level="native_confirmed", override_path=override_path)
    model = requested.get("resolved", requested).get("model")
    return subject(provider, route_id, model.get("value") if isinstance(model, dict) else model,
                   override_path=override_path)

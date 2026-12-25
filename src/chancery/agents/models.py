"""Model identity and baseline facts in one place.

A canonical model ID names the served model without the harness encoding
around it. DSH ACP sends ``["deepseek-account","deepseek-flash"]`` and Kimi
sends ``kimi-code/k3.1-pro``; policy, subjects and pricing compare
``deepseek-flash`` and ``k3.1-pro``. Canonicalization only removes wire
encoding. A metadata alias (a dated snapshot or an effort-suffixed
combination) shares the facts of its entry, such as the context window and the
pricing family, but never becomes equal to that entry for policy matching.

Adapters translate a canonical ID back to the exact native wire ID with
``wire_model_id`` and the native menu they negotiated.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from fnmatch import fnmatchcase
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import stat
from threading import Lock
import tomllib

from chancery.providers import HARNESSES
from chancery.common import ToolError
from chancery.state import MODEL_CATALOG_FILE

MODEL_CATALOG_SCHEMA = "agent-chancery-model-catalog/v1"
DSH_DEFAULT_ACCOUNT = "deepseek-account"
KIMI_WIRE_PREFIX = "kimi-code/"

AGY_QUOTA_GROUPS = frozenset({"gemini", "claude_gpt"})
_MAX_RAW = 256
_MAX_CATALOG_BYTES = 1 << 20
_MAX_CATALOG_ENTRIES = 1000
_MAX_TOKENS = 1_000_000_000
# One path segment of a native model or account ID, ASCII only.
_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
_WIRE_ACCOUNT = re.compile(_SEGMENT)
_WIRE_MODEL = re.compile(f"{_SEGMENT}(?:/{_SEGMENT})?")
# The public subject form accepted before v0.4.0, kept for non-wire IDs.
_PUBLIC_ID = re.compile(r"[\w][\w.:-]*(?:/[\w][\w.:-]*)?")
_ORIGIN = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")


class InvalidModelCatalog(ValueError):
    """A model-catalog override file is unreadable or malformed. Nothing from it is used."""


def _wire_pair(raw: str) -> tuple[str, str] | None:
    """Parse a DSH ``[account, model]`` wire ID, or return None when it is not a safe pair."""
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    if (isinstance(value, list) and len(value) == 2 and all(isinstance(part, str) for part in value)
            and _WIRE_ACCOUNT.fullmatch(value[0]) and _WIRE_MODEL.fullmatch(value[1])):
        return value[0], value[1]
    return None


@lru_cache(maxsize=1024)
def _canonical_model_id_str(raw_model: str) -> str | None:
    if not raw_model or len(raw_model) > _MAX_RAW or not raw_model.isprintable():
        return None
    value = raw_model
    if value.startswith("["):
        pair = _wire_pair(value)
        if pair is None:
            return None
        value = pair[1]
    if value.startswith(KIMI_WIRE_PREFIX) and len(value) > len(KIMI_WIRE_PREFIX):
        value = value[len(KIMI_WIRE_PREFIX):]
    return value


def canonical_model_id(raw_model: str | None, provider: str | None = None) -> str | None:
    """Strip the harness wire encoding from a model ID.

    ``'["deepseek-account","deepseek-flash"]'`` becomes ``deepseek-flash`` and
    ``kimi-code/k3.1-pro`` becomes ``k3.1-pro``. Any other printable string is
    its own canonical ID. Non-strings, empty, overlong or non-printable values
    and malformed bracketed wire IDs have no canonical ID (None). ``provider``
    is accepted for symmetry with ``wire_model_id``: both encodings are
    distinctive, so canonicalization does not depend on it.
    """
    if not isinstance(raw_model, str):
        return None
    return _canonical_model_id_str(raw_model if type(raw_model) is str else str(raw_model))


def public_model_id(raw_model: object) -> str | None:
    """The safe model value for public subjects.

    A valid DSH wire pair is shown as its model element. Other values keep the
    pre-v0.4.0 strict form (including Kimi's ``kimi-code/`` prefix); anything
    else, such as paths, control characters or malformed JSON, is withheld.
    """
    if not isinstance(raw_model, str) or len(raw_model) > _MAX_RAW:
        return None
    if raw_model.startswith("["):
        pair = _wire_pair(raw_model) if raw_model.isprintable() else None
        return pair[1] if pair is not None else None
    return raw_model if _PUBLIC_ID.fullmatch(raw_model) else None


def models_match(pattern: str | None, candidate: str | None, provider: str | None = None, *,
                 glob: bool = True) -> bool:
    """Whether a model selector names the candidate.

    Exact text wins first, then canonical identity, so a bracketed DSH wire ID
    always matches itself and its canonical form. With ``glob`` the selector is
    then tried as an ``fnmatchcase`` pattern against the raw and canonical
    candidate. Policy combinations pass ``glob=False`` to stay exact.
    """
    if not isinstance(pattern, str) or not isinstance(candidate, str):
        return False
    if pattern == candidate:
        return True
    wanted, actual = canonical_model_id(pattern, provider), canonical_model_id(candidate, provider)
    if wanted is not None and wanted == actual:
        return True
    if not glob:
        return False
    patterns = dict.fromkeys(value for value in (pattern, wanted) if value)
    candidates = dict.fromkeys(value for value in (candidate, actual) if value)
    return any(fnmatchcase(value, selector) for selector in patterns for value in candidates)


def is_wire_model_id(provider: str | None, model: object) -> bool:
    """Whether ``model`` uses this harness's wire-ID encoding."""
    if not isinstance(model, str):
        return False
    if provider == "dsh":
        return model.startswith("[")
    if provider == "kimi":
        return model.startswith(KIMI_WIRE_PREFIX)
    return False


def native_model_matches(provider: str | None, model: object, choices: Iterable[str]) -> tuple[str, ...]:
    """Native menu values that a requested model strictly names.

    An explicit wire ID matches only the identical menu value. A canonical ID
    matches every menu value with the same canonical ID, so callers can detect
    an ambiguous multi-account menu. Display names and metadata aliases are not
    identities.
    """
    if not isinstance(model, str):
        return ()
    known = tuple(dict.fromkeys(item for item in choices if isinstance(item, str)))
    if is_wire_model_id(provider, model):
        return (model,) if model in known else ()
    canonical = canonical_model_id(model, provider)
    if canonical is None:
        return ()
    return tuple(item for item in known if canonical_model_id(item, provider) == canonical)


@dataclass(frozen=True)
class ModelInfo:
    """Harness-independent facts for one canonical model ID."""

    id: str
    origin: str | None = None
    context_window_tokens: int | None = None
    max_output_tokens: int | None = None
    pricing_family: str | None = None
    aliases: tuple[str, ...] = ()
    wire_ids: tuple[str, ...] = ()
    providers: tuple[str, ...] = ()
    source: str = "builtin"
    quota_group: str | None = None

    @property
    def family(self) -> str:
        return self.pricing_family or self.id

    def to_dict(self) -> dict:
        data = {"model": self.id, "source": self.source}
        for name in ("origin", "context_window_tokens", "max_output_tokens", "pricing_family", "quota_group"):
            if (value := getattr(self, name)) is not None:
                data[name] = value
        for name in ("aliases", "wire_ids", "providers"):
            if value := getattr(self, name):
                data[name] = list(value)
        return data


def _suffixed(model: str, suffixes: Iterable[str]) -> tuple[str, ...]:
    return tuple(f"{model}-{suffix}" for suffix in suffixes)


def _dsh_wire(model: str) -> str:
    return json.dumps([DSH_DEFAULT_ACCOUNT, model], separators=(",", ":"))


_EFFORTS = ("low", "medium", "high")
_GPT6 = dict(context_window_tokens=1_050_000, max_output_tokens=128_000, providers=("codex",))
_MILLION_CTX = 1_000_000


def _builtin_entries() -> tuple[ModelInfo, ...]:
    """The verified 2026 baseline. Later models and limits belong in a model-catalog override."""
    entries = [ModelInfo(model, "openai") for model in (
        "gpt-4o", "gpt-4o-mini", "gpt-4.1", "gpt-4.1-mini", "gpt-4.1-nano",
        "gpt-5", "gpt-5-mini", "gpt-5-nano", "gpt-5-codex", "gpt-5.1", "gpt-5.1-codex",
        "gpt-5.1-codex-max", "gpt-5.1-codex-mini", "gpt-5.2", "gpt-5.2-codex",
        "gpt-5.3-codex", "gpt-5.4", "gpt-5.4-mini", "gpt-5.5", "gpt-6-astra",
        "o1", "o1-mini", "o3", "o3-mini", "o4-mini",
    )]
    entries += [ModelInfo(model, "openai", **_GPT6) for model in (
        "gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.1-sol", "gpt-6.1-terra", "gpt-6-luna",
    )]
    entries += [ModelInfo(model, "anthropic", _MILLION_CTX, aliases=_suffixed(model, _EFFORTS),
                          providers=("claude-code", "agy"))
                for model in ("claude-fable-5-2", "claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5")]
    entries += [
        ModelInfo("grok-4.6", "xai", 500_000, providers=("grok",)),
        ModelInfo("gemini-4-carbon", "google", _MILLION_CTX, aliases=_suffixed("gemini-4-carbon", _EFFORTS),
                  providers=("agy",)),
        *(ModelInfo(model, "google", _MILLION_CTX, aliases=_suffixed(model, (*_EFFORTS, "xhigh")), providers=("agy",))
          for model in ("gemini-4-neon", "gemini-4-hydrogen", "gemini-helium")),
        *(ModelInfo(model, "google", providers=("agy",)) for model in (
            "gemini-4-argon", "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.1-pro")),
    ]
    entries += [ModelInfo(model, "moonshot", providers=("kimi",))
                for model in ("kimi-for-coding", "kimi-for-coding-highspeed", "kimi-k2-thinking")]
    entries += [ModelInfo("kimi-k2.5", "moonshot", 256_000, providers=("kimi",))]
    entries += [ModelInfo(model, "moonshot", context, wire_ids=(KIMI_WIRE_PREFIX + model,), providers=("kimi",))
                for model, context in (("k3", None), ("k3-256k", 256_000),
                                       ("k3.1-pro", 1_048_576), ("k3.1-pro-highspeed", 1_048_576),
                                       ("k3.2-flash", 1_048_576))]
    entries += [
        ModelInfo("deepseek-flash", "deepseek", _MILLION_CTX, 384_000, pricing_family="deepseek-v4-flash",
                  aliases=("deepseek-v4-flash", "deepseek-v4.1-flash", "deepseek-v4.1-flash-1214",
                           "deepseek-v4-flash-vision-exp"),
                  wire_ids=(_dsh_wire("deepseek-flash"),), providers=("dsh",)),
        ModelInfo("deepseek-v4-pro", "deepseek", _MILLION_CTX, wire_ids=(_dsh_wire("deepseek-v4-pro"),),
                  providers=("dsh",)),
        *(ModelInfo(model, "deepseek", providers=("dsh",)) for model in ("deepseek-chat", "deepseek-reasoner")),
    ]
    return tuple(entries)


def _catalog_stat(path: Path, *, optional=False):
    try:
        info = path.lstat()
    except OSError as exc:
        if optional and isinstance(exc, FileNotFoundError):
            return None
        raise InvalidModelCatalog(f"cannot read model catalog override: {exc.strerror or exc}") from exc
    if not stat.S_ISREG(info.st_mode):
        raise InvalidModelCatalog(f"model catalog override is not a regular file: {path}")
    return info


def _optional_catalog(root: str | Path) -> Path | None:
    path = Path(root) / MODEL_CATALOG_FILE
    return path if _catalog_stat(path, optional=True) is not None else None


def model_catalog_path(root: str | Path) -> Path | None:
    """Validate the whole catalog before serving a state-root request, even on policy cache hits."""
    try:
        path = _optional_catalog(root)
        ModelRegistry.load(path)
        return path
    except InvalidModelCatalog as exc:
        raise ToolError("policy_unavailable", "model-catalog.toml is invalid or unreadable.",
                        reason="model_catalog_invalid") from exc


class ModelRegistry:
    """An immutable name index over builtin entries and optional override entries."""

    def __init__(self, entries: Sequence[ModelInfo]):
        self.entries = tuple(entries)
        index: dict[str, ModelInfo] = {}
        for entry in self.entries:
            for name in (entry.id, *entry.aliases):
                if index.setdefault(name, entry) is not entry:
                    raise InvalidModelCatalog(f"model name {name!r} belongs to more than one entry")
        self._index = index

    @classmethod
    def builtin(cls) -> ModelRegistry:
        return _BUILTIN

    @classmethod
    def load(cls, override_path: str | Path | None = None) -> ModelRegistry:
        """The builtin registry, merged with an override file when a path is given (cached by file stamp)."""
        if override_path is None:
            return _BUILTIN
        path = Path(override_path)
        info = _catalog_stat(path)
        key = str(path.absolute())
        stamp = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        with _CACHE_LOCK:
            cached = _CACHE.get(key)
        if cached is not None and cached[0] == stamp:
            return cached[1]
        registry = _BUILTIN.merged(load_model_overrides(path))
        with _CACHE_LOCK:
            _CACHE[key] = (stamp, registry)
        return registry

    @classmethod
    def for_state_root(cls, root: str | Path) -> ModelRegistry:
        """Use ``<root>/model-catalog.toml`` when it exists; otherwise the builtin baseline."""
        return cls.load(_optional_catalog(root))

    def merged(self, overrides: Sequence[ModelInfo]) -> ModelRegistry:
        """Override scalars replace builtin values; aliases, wire IDs and providers are added.

        An override ID or alias claims that name even when a builtin entry listed it
        as an alias. An override alias cannot take over another entry's primary ID.
        """
        entries = {entry.id: entry for entry in self.entries}
        override_ids = {item.id for item in overrides}
        claimed: dict[str, str] = {}
        for item in overrides:
            for name in (item.id, *item.aliases):
                if claimed.setdefault(name, item.id) != item.id:
                    raise InvalidModelCatalog(f"override name {name!r} is claimed by two entries")
                if name != item.id and (name in entries or name in override_ids):
                    raise InvalidModelCatalog(f"override alias {name!r} is already a model ID")
        result = {}
        for entry_id, entry in entries.items():
            aliases = tuple(name for name in entry.aliases if claimed.get(name, entry_id) == entry_id)
            result[entry_id] = replace(entry, aliases=aliases)
        for item in overrides:
            base = result.get(item.id)
            if base is None:
                result[item.id] = item
                continue
            updates = {name: getattr(item, name) for name in (
                "origin", "context_window_tokens", "max_output_tokens", "pricing_family", "quota_group",
            ) if getattr(item, name) is not None}
            result[item.id] = replace(
                base, **updates, source="override",
                aliases=tuple(dict.fromkeys((*item.aliases, *base.aliases))),
                wire_ids=tuple(dict.fromkeys((*item.wire_ids, *base.wire_ids))),
                providers=tuple(dict.fromkeys((*item.providers, *base.providers))),
            )
        return ModelRegistry(tuple(result.values()))

    def lookup(self, model: str | None, provider: str | None = None) -> ModelInfo | None:
        if not isinstance(model, str):
            return None
        if (entry := self._index.get(model)) is not None:
            return entry
        canonical = canonical_model_id(model, provider)
        return self._index.get(canonical) if canonical is not None else None

    def origins(self) -> frozenset[str]:
        return frozenset(entry.origin for entry in self.entries if entry.origin)


def _text_list(value, field: str, check) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(item, str) and check(item) for item in value):
        raise InvalidModelCatalog(f"{field} must be an array of valid strings")
    if len(set(value)) != len(value):
        raise InvalidModelCatalog(f"{field} must not repeat values")
    return tuple(value)


def _token_limit(value, field: str) -> int:
    if type(value) is not int or not 0 < value <= _MAX_TOKENS:
        raise InvalidModelCatalog(f"{field} must be a positive integer of at most {_MAX_TOKENS}")
    return value


def _canonical_name(value: str) -> bool:
    return bool(_WIRE_MODEL.fullmatch(value)) and canonical_model_id(value) == value


_ENTRY_FIELDS = frozenset({"origin", "context_window_tokens", "max_output_tokens", "pricing_family", "quota_group",
                           "aliases", "wire_ids", "providers"})


def load_model_overrides(path: str | Path) -> tuple[ModelInfo, ...]:
    """Read a strict ``model-catalog.toml``. Any defect rejects the whole file.

    Example::

        schema = "agent-chancery-model-catalog/v1"
        version = "2027-01-10"
        [models."deepseek-v5-flash"]
        origin = "deepseek"
        providers = ["dsh"]
        context_window_tokens = 1000000
        max_output_tokens = 384000
        aliases = ["deepseek-v5.1-flash"]
        wire_ids = ['["deepseek-account","deepseek-v5-flash"]']
    """
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with open(path, "rb", opener=lambda name, _: os.open(name, flags)) as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise InvalidModelCatalog("model catalog override is not a regular file")
            raw = stream.read(_MAX_CATALOG_BYTES + 1)
    except OSError as exc:
        raise InvalidModelCatalog(f"cannot read model catalog override: {exc.strerror or exc}") from exc
    if len(raw) > _MAX_CATALOG_BYTES:
        raise InvalidModelCatalog("model catalog override is larger than 1 MiB")
    try:
        document = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeError, tomllib.TOMLDecodeError, ValueError, RecursionError) as exc:
        raise InvalidModelCatalog("model catalog override must be valid UTF-8 TOML") from exc
    unknown = sorted(document.keys() - {"schema", "version", "models"})
    if unknown:
        raise InvalidModelCatalog(f"model catalog override contains unknown fields ({', '.join(unknown)})")
    if document.get("schema") != MODEL_CATALOG_SCHEMA:
        raise InvalidModelCatalog(f"schema must be {MODEL_CATALOG_SCHEMA}")
    if "version" in document and (not isinstance(document["version"], str) or not document["version"].strip()):
        raise InvalidModelCatalog("version must be a nonempty string")
    models = document.get("models", {})
    if not isinstance(models, dict) or len(models) > _MAX_CATALOG_ENTRIES:
        raise InvalidModelCatalog(f"models must be a table of at most {_MAX_CATALOG_ENTRIES} entries")
    entries = []
    for model_id, table in models.items():
        name = f"models.{model_id}"
        if not _canonical_name(model_id):
            raise InvalidModelCatalog(f"{name} must be a canonical model ID without wire encoding")
        if not isinstance(table, dict):
            raise InvalidModelCatalog(f"{name} must be a table")
        if extra := sorted(table.keys() - _ENTRY_FIELDS):
            raise InvalidModelCatalog(f"{name} contains unknown fields ({', '.join(extra)})")
        origin = table.get("origin")
        if origin is not None and (not isinstance(origin, str) or not _ORIGIN.fullmatch(origin)):
            raise InvalidModelCatalog(f"{name}.origin must match {_ORIGIN.pattern}")
        group = table.get("quota_group")
        if group is not None and (not isinstance(group, str) or group not in AGY_QUOTA_GROUPS):
            raise InvalidModelCatalog(f"{name}.quota_group must be gemini or claude_gpt")
        family = table.get("pricing_family")
        if family is not None and (not isinstance(family, str) or not _canonical_name(family)):
            raise InvalidModelCatalog(f"{name}.pricing_family must be a canonical model ID")
        aliases = _text_list(table.get("aliases", []), f"{name}.aliases", _canonical_name)
        if model_id in aliases:
            raise InvalidModelCatalog(f"{name}.aliases must not repeat the model ID")
        wire_ids = _text_list(table.get("wire_ids", []), f"{name}.wire_ids",
                              lambda item, model_id=model_id: item != model_id
                              and canonical_model_id(item) == model_id)
        providers = _text_list(table.get("providers", []), f"{name}.providers", lambda item: item in HARNESSES)
        limits = {key: _token_limit(table[key], f"{name}.{key}")
                  for key in ("context_window_tokens", "max_output_tokens") if key in table}
        entries.append(ModelInfo(model_id, origin, pricing_family=family, aliases=aliases, wire_ids=wire_ids,
                                 providers=providers, quota_group=group, source="override", **limits))
    return tuple(entries)


_BUILTIN = ModelRegistry(_builtin_entries())
_CACHE: dict[str, tuple[tuple[int, ...], ModelRegistry]] = {}
_CACHE_LOCK = Lock()
KNOWN_ORIGINS = _BUILTIN.origins()


def model_metadata(model: str | None, provider: str | None = None, *,
                   override_path: str | Path | None = None) -> ModelInfo | None:
    """Facts for a canonical ID, wire ID or metadata alias; None when the model is not registered."""
    return ModelRegistry.load(override_path).lookup(model, provider)


def _agy_entry(registry, model):
    """Exact names and aliases win. Only configured families gain implicit effort variants."""
    entry = registry.lookup(model, "agy")
    if entry is None and isinstance(model, str):
        base, _, effort = model.rpartition("-")
        if effort in (*_EFFORTS, "xhigh"):
            family = registry.lookup(base, "agy")
            if (family and (family.source == "override" or family.quota_group)
                    and (not family.providers or "agy" in family.providers)):
                return family
    return entry


def _routing_entry(model, provider, override_path):
    registry = ModelRegistry.load(override_path)
    return _agy_entry(registry, model) if provider == "agy" else registry.lookup(model, provider)


def model_quota_group(model: str | None, provider: str | None = None, *,
                      override_path: str | Path | None = None) -> str | None:
    entry = _routing_entry(model, provider, override_path)
    return entry.quota_group if entry else None


def model_origin(model: str | None, provider: str | None = None, *,
                 override_path: str | Path | None = None) -> str | None:
    """Use explicit vendor metadata, never infer a vendor from a configured pool."""
    entry = _routing_entry(model, provider, override_path)
    if entry is not None and entry.origin:
        return entry.origin
    canonical = canonical_model_id(model, provider)
    if canonical is None:
        return None
    # agy's quota groups can name further Gemini families. Import lazily: the
    # quota module depends on policy configuration, which depends on this module.
    from .quota import agy_quota_group

    return "google" if agy_quota_group(canonical) == "gemini" else None


def context_window_tokens(model: str | None, provider: str | None = None, *,
                          override_path: str | Path | None = None) -> int | None:
    entry = _routing_entry(model, provider, override_path)
    return entry.context_window_tokens if entry is not None else None


def max_output_tokens(model: str | None, provider: str | None = None, *,
                      override_path: str | Path | None = None) -> int | None:
    entry = model_metadata(model, provider, override_path=override_path)
    return entry.max_output_tokens if entry is not None else None


def pricing_family(model: str | None, provider: str | None = None, *,
                   override_path: str | Path | None = None) -> str | None:
    """The priced family for a model, or its canonical ID when it is not registered."""
    entry = model_metadata(model, provider, override_path=override_path)
    return entry.family if entry is not None else canonical_model_id(model, provider)


def _wire_style(provider: str, wire: str) -> bool:
    if provider == "dsh":
        return wire.startswith("[")
    if provider == "kimi":
        return wire.startswith(KIMI_WIRE_PREFIX)
    return True


def wire_model_id(provider: str, model: str, known_wire_ids: Sequence[str] = (), *,
                  override_path: str | Path | None = None) -> str:
    """Translate a model ID to the native wire ID at an adapter edge.

    With a native menu (``known_wire_ids``) only an exact entry or the single
    entry with the same canonical ID is returned; an absent or ambiguous model
    is returned unchanged so the native exact-match check still fails closed.
    Without a menu, registered wire IDs for this harness are used, then DSH's
    default ``[account, model]`` form.
    """
    canonical = canonical_model_id(model, provider)
    if canonical is None:
        return model
    if is_wire_model_id(provider, model):
        # An explicit wire ID names one account/model option; never rewrite it
        # to another account's wire ID or to a display-name guess.
        return model
    known = tuple(dict.fromkeys(item for item in known_wire_ids if isinstance(item, str)))
    if known:
        if model in known:
            return model
        matches = [item for item in known if canonical_model_id(item, provider) == canonical]
        return matches[0] if len(matches) == 1 else model
    entry = ModelRegistry.load(override_path).lookup(canonical, provider)
    if entry is not None and entry.id == canonical and (not entry.providers or provider in entry.providers):
        for wire in entry.wire_ids:
            if _wire_style(provider, wire) and canonical_model_id(wire, provider) == canonical:
                return wire
    if provider == "dsh" and not model.startswith("[") and _WIRE_MODEL.fullmatch(canonical):
        return _dsh_wire(canonical)
    return model


__all__ = [
    "DSH_DEFAULT_ACCOUNT", "HARNESSES", "InvalidModelCatalog", "KIMI_WIRE_PREFIX", "KNOWN_ORIGINS",
    "MODEL_CATALOG_FILE", "MODEL_CATALOG_SCHEMA", "ModelInfo", "ModelRegistry", "canonical_model_id",
    "context_window_tokens", "is_wire_model_id", "load_model_overrides", "max_output_tokens", "model_metadata",
    "model_catalog_path", "model_origin", "model_quota_group", "models_match", "native_model_matches",
    "pricing_family", "public_model_id", "wire_model_id",
]

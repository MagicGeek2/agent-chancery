"""Scope the production series to independently named replay fixtures."""

from dataclasses import dataclass
import re

from chancery.agents.quota_signals import (
    BUCKET, HORIZON, KINDS, LIMIT, MAX_GAP, MAX_TIME, QUOTA_TTL_SECONDS, SLOTS,
    Point as WindowPoint, Series, discontinuity, instant, instant_us, number,
)


@dataclass(frozen=True, slots=True)
class Pool:
    provider: str
    scope: str
    alias: str
    generation: int

    def __post_init__(self):
        if (self.provider not in ("codex", "kimi", "agy")
                or not isinstance(self.scope, str) or not isinstance(self.alias, str)
                or not re.fullmatch(r"scope-[1-9][0-9]{0,5}", self.scope)
                or not re.fullmatch(r"pool-[1-9][0-9]{0,5}", self.alias)
                or type(self.generation) is not int or not 0 < self.generation <= 2**31 - 1):
            raise ValueError("invalid_pool")

    @property
    def physical_key(self):
        return self.provider, self.scope, self.alias


@dataclass(frozen=True, slots=True)
class Point(WindowPoint):
    pool: Pool

    def __post_init__(self):
        if type(self.pool) is not Pool or self.slot not in SLOTS:
            raise ValueError("invalid_window")
        WindowPoint.__post_init__(self)

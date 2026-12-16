"""Shared validation diagnostic for policy sections."""


class InvalidPolicy(ValueError):
    """A safe, field-specific policy diagnostic."""

    def __init__(self, message, **details):
        super().__init__(message)
        self.details = details


class StaleRevision(InvalidPolicy):
    def __init__(self):
        super().__init__("policy.toml changed since preview. Review the current policy and retry.")

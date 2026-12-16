"""Publish policy fixtures through the live Mode B policy transaction."""

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state


def publish_fixture_policy(root, data):
    with open_state(root) as state:
        current = read_file(state.root)
        return publish_policy(state, data, expected_revision=current.revision, source="fixture").revision

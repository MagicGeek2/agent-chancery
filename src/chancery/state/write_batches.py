"""Work budgets for slices of already prepared SQLite updates."""

from time import monotonic


MAX_ROWS = 64
MAX_BYTES = 256 * 1024
HOLD_SECONDS = 0.05


def encoded_size(*values):
    """Count variable SQLite bind values, including comparison operands."""
    return sum(len(value.encode("utf-8")) if isinstance(value, str) else len(value)
               for value in values if isinstance(value, (str, bytes)))


class WriteBudget:
    """Create one budget after each successful grant of the root writer."""

    def __init__(self):
        self.rows = 0
        self.size = 0
        self.deadline = monotonic() + HOLD_SECONDS

    def add(self, rows, size):
        """Account for an item before applying it, or leave it for another slice."""
        if rows < 1 or size < 0:
            raise ValueError("A write item needs a positive row count and a nonnegative byte size")
        if self.rows + rows > MAX_ROWS or self.size + size > MAX_BYTES:
            return False
        if self.rows and monotonic() >= self.deadline:
            return False
        self.rows += rows
        self.size += size
        return True

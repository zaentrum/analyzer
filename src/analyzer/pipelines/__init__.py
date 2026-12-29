"""Individual signal detectors. Each pipeline returns a list of candidate
segments tagged with its source. The fuser merges and dedupes them."""

from .. import reasons


class ToolDied(RuntimeError):
    """A tool was killed by a signal, or stopped because it ran out of its
    time: what it found by then is not all there is, and no "nothing". The
    step's report names `reason_code` (reasons)."""

    def __init__(self, message: str, reason_code: str = reasons.OTHER) -> None:
        super().__init__(message)
        self.reason_code = reason_code


class Nothing(list):
    """A detector's empty answer that says why it is empty, as `reason_code`."""

    def __init__(self, reason_code: str) -> None:
        super().__init__()
        self.reason_code = reason_code

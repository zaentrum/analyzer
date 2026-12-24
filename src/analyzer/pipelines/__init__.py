"""Individual signal detectors. Each pipeline returns a list of candidate
segments tagged with its source. The fuser merges and dedupes them."""


class ToolDied(RuntimeError):
    """A tool was killed by a signal, or stopped because it ran out of its
    time: what it found by then is not all there is, and no "nothing"."""

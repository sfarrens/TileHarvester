"""Public exception hierarchy for TileHarvester."""


class TileHarvesterError(Exception):
    """Base class for all TileHarvester errors."""


class JobTimedOut(TileHarvesterError):
    """Raised when a TAP job exceeds the configured wall-clock wait limit.

    The job ID is cleared from the manifest by the caller so the next run
    resubmits a fresh query rather than polling the same (possibly deleted)
    job again.
    """


class JobFailed(TileHarvesterError):
    """Raised when a TAP job ends in a terminal non-COMPLETED phase."""


class ManifestError(TileHarvesterError):
    """Raised when the manifest file cannot be read or is corrupted."""

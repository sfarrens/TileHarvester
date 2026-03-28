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


class QuotaExceeded(TileHarvesterError):
    """Raised when a TAP job fails due to a server-side filesystem quota error.

    This is a fatal condition — no further jobs can be submitted or stored
    until quota is freed on the ESA SAS server.  The script halts immediately
    rather than submitting more jobs that will also fail.
    """


class ManifestError(TileHarvesterError):
    """Raised when the manifest file cannot be read or is corrupted."""

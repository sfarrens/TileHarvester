"""TileHarvester — Download and manage Euclid DR1 catalogue tiles via TAP."""

__version__ = "0.1.0"

from ._config import DownloadConfig
from ._exceptions import JobFailed, JobTimedOut, ManifestError, QuotaExceeded, TileHarvesterError

__all__ = [
    "DownloadConfig",
    "TileHarvesterError",
    "JobTimedOut",
    "JobFailed",
    "QuotaExceeded",
    "ManifestError",
]

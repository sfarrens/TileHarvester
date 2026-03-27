"""Human-readable formatting helpers."""

_SIZE_UNITS = ("B", "KB", "MB", "GB", "TB", "PB")


def fmt_bytes(n: int | float) -> str:
    """Format a byte count as a human-readable string.

    Parameters
    ----------
    n : int or float
        Number of bytes.

    Returns
    -------
    str
        Human-readable size string, e.g. ``"1.4 MB"``.
    """
    for unit in _SIZE_UNITS[:-1]:
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} {_SIZE_UNITS[-1]}"


def fmt_duration(secs: float) -> str:
    """Format a duration in seconds as a human-readable string.

    Parameters
    ----------
    secs : float
        Duration in seconds.

    Returns
    -------
    str
        Formatted string such as ``"2h 05m 30s"``, ``"5m 02s"``, or ``"45s"``.
    """
    s = int(secs)
    h, rem = divmod(s, 3600)
    m, s   = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m {s:02d}s"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def status_colour(status: str) -> tuple[str, str]:
    """Return ``(background, foreground)`` CSS hex colours for a status badge.

    Parameters
    ----------
    status : str
        Tile download status string, e.g. ``"queued"``, ``"completed"``.

    Returns
    -------
    tuple[str, str]
        ``(background_colour, foreground_colour)`` as CSS hex strings.
    """
    return {
        "queued":     ("#6b7280", "#fff"),
        "submitted":  ("#f59e0b", "#000"),
        "retrieving": ("#3b82f6", "#fff"),
        "completed":  ("#22c55e", "#000"),
        "failed":     ("#ef4444", "#fff"),
        "skipped":    ("#374151", "#9ca3af"),
    }.get(status, ("#6b7280", "#fff"))

"""ADQL query construction for the Euclid TAP service."""

from __future__ import annotations

# Used by fetch_all_tiles in _tap.py to discover the full tile list.
TILES_QUERY = """
SELECT DISTINCT tile_index
FROM catalogue.mer_catalogue_wide_survey
ORDER BY tile_index
"""


def build_query(
    sql_template: str,
    tile_indices: int | list[int],
    limit:        int | None,
) -> str:
    """Inject tile index/indices and an optional row limit into the SQL template.

    The template must contain ``{limit_clause}`` and ``{tile_filter}``
    placeholders (see ``data/query.sql``).

    Parameters
    ----------
    sql_template : str
        ADQL query template string.
    tile_indices : int or list[int]
        Single tile index (produces ``= N``) or a list (produces ``IN (…)``).
    limit : int or None
        ``TOP N`` row cap for testing, or ``None`` for no limit.

    Returns
    -------
    str
        Complete ADQL query string ready for submission.
    """
    limit_clause = f"TOP {limit}" if limit else ""
    if isinstance(tile_indices, list):
        id_list     = ", ".join(str(t) for t in tile_indices)
        tile_filter = f"AND mer_cat.tile_index IN ({id_list})"
    else:
        tile_filter = f"AND mer_cat.tile_index = {tile_indices}"
    return sql_template.format(limit_clause=limit_clause, tile_filter=tile_filter)

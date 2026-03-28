# TileHarvester

Download and manage Euclid DR1 weak lensing catalogue tiles via the ESA TAP service.

Each tile is saved as an individual Parquet file, making the output directory a partitioned dataset that can be queried directly with PyArrow, Polars, or Dask — no merge step needed.

## Installation

```bash
pip install .
```

Requires Python 3.11+ and an ESA account with access to the Euclid IDR TAP service.

## Quick start

```bash
# Download all tiles (prompts for ESA credentials)
tileharvester

# Download tiles from a JSON list
tileharvester --tile-list config/my_tiles.json

# Adjust parallelism
tileharvester --workers 8

# Batch multiple tiles into one TAP job (faster for large regions)
tileharvester --workers 8 --batch-size 10
```

Output is written to `output/tiles/tile_<index>.parquet` relative to your working directory. A live HTML progress page is written to `output/download_progress.html`.

## Reading the data

```python
import pyarrow.dataset as ds

data  = ds.dataset("output/tiles/", format="parquet")
table = data.to_table(columns=["she_lensmc_ra", "she_lensmc_dec", "she_lensmc_weight"])
```

## All options

```
tileharvester [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `--workers N` | 4 | Parallel download workers |
| `--batch-size N` | 1 | Tiles per TAP job; results are still split per tile |
| `--tile-list FILE` | — | JSON file of tile indices to download |
| `--tiles IDX…` | — | Download specific tile indices |
| `--force` | off | Re-submit and overwrite tiles already on disk |
| `--limit N` | — | Cap rows per tile (useful for testing) |
| `--job-timeout MINUTES` | 60 | Per-job wall-clock timeout before clearing for resubmission |
| `--environment NAME` | IDR | Euclid TAP environment |
| `--output DIR` | `./output` | Root output directory |
| `--no-progress` | off | Disable HTML progress page |
| `--open-browser` | off | Open the progress page in a browser at startup |
| `--verify` | — | Check manifest checksums and exit |
| `--verbose` | off | With `--verify`: print one line per tile |
| `--add-job TILE JOB_ID` | — | Manually register a pending TAP job in the manifest |
| `--delete-jobs ID…` | — | Delete TAP jobs from the ESA server |
| `--delete-jobs completed` | — | Delete all server jobs for successfully downloaded tiles |
| `--delete-jobs pending` | — | Poll pending jobs; delete only those in a failed/aborted state and clear them from the manifest so they are resubmitted on the next run |

## Tile lists

To convert a tile list exported from the ESA SAS portal (CSV with a `tileId` column):

```bash
th-csv-to-tile-list my_tiles.csv config/my_tiles.json
tileharvester --tile-list config/my_tiles.json
```

## Resuming interrupted downloads

TileHarvester is designed to be re-run safely. On each invocation it:

1. Skips tiles that already have a Parquet file on disk.
2. Reuses saved TAP job IDs for tiles that were submitted but not yet retrieved, so no query is resubmitted.
3. Repairs manifest entries where the file exists but the metadata was not saved (e.g. after a crash).

If a job times out its ID is cleared from the manifest and a fresh query is submitted on the next run. To force a full re-download, use `--force`.

## Verifying downloads

```bash
# Verify all tiles in the manifest
tileharvester --verify

# Verify only a specific list
tileharvester --verify --tile-list config/euclid_tr1_b_north_v1_1.json --verbose
```

The manifest (`output/tiles/manifest.json`) stores the SHA-256 checksum, row count, byte size, TAP job ID, and download timestamp for every tile.

## Query

The default query fetches shear measurements, photometric redshifts, and morphology columns from the Euclid DR1 catalogue, with quality cuts applied:

- `phz_flags = 0`
- S/N > 5
- Valid detection quality flag
- `spurious_flag = 0`
- Flux within the weak lensing magnitude range
- `she_lensmc_weight > 0`

The query template lives in `src/tileharvester/data/query.sql` and can be customised before installing.

## Project layout

```
src/tileharvester/
  _cli.py          # argument parsing and main entry point
  _tap.py          # TAP/UWS network I/O (job submission, polling, fetch, delete)
  _workers.py      # DownloadSession, per-tile and batch download workers
  _progress.py     # HTML progress page and run log
  _manifest.py     # manifest load/save/verify and SHA-256 checksumming
  _config.py       # DownloadConfig dataclass
  _query.py        # ADQL query builder
  _formatting.py   # human-readable byte/duration/colour helpers
  _exceptions.py   # public exception hierarchy
  data/
    query.sql                 # ADQL query template
    progress_template.html    # HTML progress page template
```

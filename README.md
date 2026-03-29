# TileHarvester

Download and manage Euclid DR1 weak lensing catalogue tiles via the ESA TAP service.

Each tile is saved as an individual Parquet file. The output directory is a partitioned dataset that can be queried directly with PyArrow, Polars, or Dask — no merge step needed.

## Installation

```bash
pip install .
```

Requires Python 3.11+ and an ESA account with access to the Euclid TAP service.

## Quick start

```bash
# Download all tiles (prompts for ESA credentials once)
tileharvester

# Download tiles from a JSON list
tileharvester --tile-list tiles.json

# Increase parallelism; batch multiple tiles into one TAP job
tileharvester --workers 8 --batch-size 10

# Check whether a download is already running
tileharvester --status
```

Output lands in `output/tiles/tile_<index>.parquet` relative to your working directory (override with `--output DIR`).
A live HTML progress page is written to `output/download_progress.html` and refreshes automatically.

## Reading the data

```python
import pyarrow.dataset as ds

data  = ds.dataset("output/tiles/", format="parquet")
table = data.to_table(columns=["she_lensmc_ra", "she_lensmc_dec", "she_lensmc_weight"])
```

For interactive exploration, [`notebooks/check_data.ipynb`](notebooks/check_data.ipynb) provides a ready-to-run Jupyter notebook covering tile availability, schema inspection, sample rows, and column statistics. Install the required dependencies with:

```bash
pip install ".[notebooks]"
```

## All options

| Option | Default | Description |
|---|---|---|
| `--workers N` | 4 | Parallel download workers |
| `--batch-size N` | 1 | Tiles per TAP job; results are still split into individual files |
| `--tile-list FILE` | — | JSON file of tile indices to download |
| `--tiles IDX…` | — | Download specific tile indices |
| `--force` | off | Re-submit fresh queries and overwrite tiles already on disk |
| `--limit N` | — | Cap rows per tile — useful for testing |
| `--job-timeout MINUTES` | 60 | Per-job timeout before clearing for resubmission |
| `--environment NAME` | IDR | Euclid TAP environment |
| `--output DIR` | `./output` | Root output directory |
| `--no-progress` | off | Disable the HTML progress page |
| `--open-browser` | off | Open the progress page in a browser at startup |
| `--status` | — | Show all running instances (PID, start time, environment, tile count) and exit — no login required |
| `--auto-resume` | off | On a quota error: delete server jobs to free space, then resume automatically |
| `--query FILE` | built-in | Custom ADQL query template (must contain `{limit_clause}` and `{tile_filter}` placeholders) |
| `--verify` | — | Check all manifest checksums and exit |
| `--verbose` | off | With `--verify`: print one line per tile including OK tiles |
| `--problems` | off | With `--verify`: print only problem tiles (empty, changed, missing, pending, not downloaded) |
| `--export-problems FILE` | — | With `--verify`: write all problem tile IDs to a JSON file in `--tile-list` format, ready for re-download |
| `--add-job TILE JOB_ID` | — | Manually register a TAP job ID in the manifest |
| `--delete-jobs completed` | — | Delete server-side jobs for all successfully downloaded tiles |
| `--delete-jobs pending` | — | Poll pending jobs; delete only failed/aborted ones and clear them from the manifest so they are resubmitted on the next run |
| `--delete-jobs ID…` | — | Delete specific TAP job IDs from the server |

## Tile lists

To convert a tile list exported from the ESA SAS portal (CSV with a `tileId` column):

```bash
th-csv-to-tile-list tiles.csv tiles.json
tileharvester --tile-list tiles.json
```

## Resuming interrupted downloads

TileHarvester is designed to be re-run safely after any kind of interruption — network failure, quota error, power loss, or Ctrl-C. On each invocation it:

1. **Skips** tiles that already have a Parquet file on disk.
2. **Recovers** completed TAP jobs from a previous run before submitting anything new — results are retrieved in parallel, so a large backlog of completed jobs is cleared quickly.
3. **Reuses** saved job IDs for tiles that were submitted but not yet retrieved. No query is resubmitted unless the job has failed or timed out.
4. **Repairs** manifest entries where the file exists on disk but the metadata was not saved (e.g. the process was killed between the file write and the manifest write).

To force a full re-download, use `--force`.

## Server quota errors

If the ESA server returns a quota-exceeded error, TileHarvester shuts down gracefully and saves its progress. All pending job IDs are preserved in the manifest.

### Automatic recovery

Pass `--auto-resume` to handle quota errors without any manual intervention:

```bash
tileharvester --tile-list tiles.json --workers 8 --batch-size 10 --auto-resume
```

When a quota error is hit, the tool will:
1. Stop submitting new jobs immediately
2. Poll all pending jobs and delete any that failed
3. Delete all completed jobs (already on disk) to free server-side storage
4. Wait 30 s for the server to process the deletions
5. Resume downloading from where it left off

This repeats until all tiles are downloaded.

### Manual recovery

```bash
# Check which pending jobs actually failed vs. completed successfully
tileharvester --delete-jobs pending

# Then resume — completed jobs are recovered automatically before new ones are submitted
tileharvester --tile-list tiles.json --workers 8 --batch-size 10
```

## Progress page

While a download is running, open `output/download_progress.html` in a browser.
The page refreshes automatically every 30 seconds and shows:

- A progress bar and live tile counts (completed / active / failed / skipped)
- A searchable, filterable tile table with per-tile status, row count, file size, and job ID
- A **Run Log** tab recording every invocation with its outcome (`completed`, `running`, `crashed`, or `failed`), runtime, and throughput statistics

**Tiles tab** — live status for every tile in the current session:

![Tiles tab](docs/images/progress_tiles.png)

**Run Log tab** — history of every invocation with outcome, runtime, and throughput:

![Run Log tab](docs/images/progress_run_log.png)

## Monitoring

```bash
# Check whether tileharvester is already running (no login required)
tileharvester --status
```

The run log at `output/run_log.json` records every invocation. Runs that were interrupted without a clean exit are automatically marked `crashed` when the next run starts, based on whether the recorded PID is still alive.

## Verifying downloads

```bash
# Verify all tiles in the manifest
tileharvester --verify

# Verify a specific subset, showing only problem tiles
tileharvester --verify --tile-list tiles.json --problems

# Show every tile including OK ones
tileharvester --verify --verbose
```

The manifest (`output/tiles/manifest.json`) stores the SHA-256 checksum, row count, byte size, TAP job ID, and download timestamp for every tile.

## Query

The default query fetches shear measurements, photometric redshifts, and morphology columns from the Euclid DR1 catalogue with quality cuts applied:

- `phz_flags = 0`
- S/N > 5 (`flux_detection_total / fluxerr_detection_total`)
- Valid detection quality flag (`det_quality_flag IN (0, 1, 2, 3, 512, 513, 514, 515)`)
- `spurious_flag = 0`
- Flux within the weak lensing magnitude range
- `she_lensmc_weight > 0`

Columns returned: `object_id`, `pointing_id`, PSF ellipticities, LensMC shape parameters, `she_lensmc_weight`, `phz_mode_1`, fluxes, `flux_radius`, `tile_index`, `patch_id_list`.

The built-in query template lives in `src/tileharvester/data/query.sql`. To use a different query at runtime without reinstalling, pass `--query`:

```bash
tileharvester --query my_query.sql --tile-list tiles.json
```

The custom file must contain two placeholders that TileHarvester injects automatically:

| Placeholder | Injected value |
|---|---|
| `{limit_clause}` | `TOP N` when `--limit N` is set, otherwise empty |
| `{tile_filter}` | `AND <alias>.tile_index = N` or `IN (…)` for batches |

The tile filter is applied to whatever table alias resolves `tile_index` in your query — match the alias used in the built-in query (`mer_cat`) or adjust accordingly.

## Project layout

```
src/tileharvester/
  _cli.py          # argument parsing, command dispatch, main entry point
  _tap.py          # TAP/UWS network I/O (submit, poll, fetch, delete)
  _workers.py      # DownloadSession, per-tile and batch download workers
  _progress.py     # HTML progress page and run log management
  _manifest.py     # manifest load/save/verify and SHA-256 checksumming
  _config.py       # DownloadConfig dataclass
  _query.py        # ADQL query builder
  _formatting.py   # human-readable byte/duration/colour helpers
  _exceptions.py   # TileHarvesterError hierarchy
  data/
    query.sql                # ADQL query template
    progress_template.html   # HTML progress page template
```

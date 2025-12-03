# targets: Discovered Knowledge and Critical Decision Points

An unofficial companion to the [targets manual](https://books.ropensci.org/targets/) covering the "why" behind features, evolutionary design decisions, and hard-won lessons from real-world usage.

## Contents

- [Introduction](#introduction)

**Part I: targets Fundamentals**
- [The Format/Repository Split](#the-formatrepository-split)
- [Content-Addressable Storage (CAS)](#content-addressable-storage-cas)
- [The `tar_format()` Contract](#the-tar_format-contract)
- [Error Handling Philosophy](#error-handling-philosophy)
- [Transient Errors in Cloud/Distributed Workflows](#transient-errors-in-clouddistributed-workflows)

**Part II: Mental Models**
- [The Mental Model Shift: DataFrames to Branches](#the-mental-model-shift-dataframes-to-branches)
- [File Tracking: Expectations vs Reality](#file-tracking-expectations-vs-reality)
- [Memory Management](#memory-management)

**Part III: Deferred Computation Patterns**
- [R's Lazy Evaluation Ecosystem](#rs-lazy-evaluation-ecosystem)
- [Workflow Tools Across Languages](#workflow-tools-across-languages)
- [Out-of-Memory Data](#out-of-memory-data-ff-matter-and-bigmemory)
- [ALTREP: R's Hidden Lazy Evaluation Framework](#altrep-rs-hidden-lazy-evaluation-framework)

**Part IV: Geospatial Patterns**
- [GDAL's Lazy Patterns](#gdals-lazy-patterns)
- [Aggregating Many DataFrames: The DuckDB/Parquet Pattern](#aggregating-many-dataframes-the-duckdbparquet-pattern)
- [Raster Indexing Abstractions](#raster-indexing-abstractions-beyond-coordinates)
- [Datacube Concepts Beyond xarray](#datacube-concepts-beyond-xarray-gti-stac-and-geoparquet)
- [Content-Addressable Storage in Context](#content-addressable-storage-in-context)

**Practical Reference**
- [Practical Patterns](#practical-patterns)
- [Summary: Key Insights](#summary-key-insights)
- [Resources](#resources)
- [Contributing](#contributing)

---

## Introduction

The `targets` package has excellent documentation and a comprehensive user manual. What's harder to find is the accumulated wisdom from GitHub discussions, the reasoning behind design decisions, and the practical knowledge that emerges from running pipelines at scale with real infrastructure.

This document aims to capture some of that "found knowledge" - the insights that become essential months after features are developed and discussed.

---

## Things No One Told You

A quick-reference list of small discoveries that aren't obvious from the documentation:

**Reading `tar_make()` output:**
```
→ 17417 targets ■■■■■■■■■■■■■■■■■■■■■■■ [1m 50.7s, 260+, 12738-]
```
- `17417 targets` = total targets in pipeline
- `260+` = targets built/completed this run
- `12738-` = targets skipped (already up-to-date)
- Remaining: `17417 - 260 - 12738 = 4419` still queued/in progress
- The numbers accumulate as the run progresses

**Quick debugging commands:**
```r
tar_errored()              # List failed targets
tar_meta(fields = error)   # See error messages
tar_load_everything()      # Load all completed targets into environment
```

**`tar_workspace()` - the debugging game-changer:**
```r
# When a target fails, load its exact upstream state:
tar_workspace(failed_target)

# Now you're in the target's environment with all dependencies loaded
# Step through the code, inspect objects, find the bug
# This alone is worth knowing about!
```

To enable it, set in `_targets.R`:
```r
tar_option_set(workspace_on_error = TRUE)
```

**Invalidation helpers:**
```r
tar_invalidate(target_name)        # Force single target to rerun
tar_invalidate(starts_with("scl")) # Pattern matching works
tar_delete(target_name)            # Remove from store entirely
```

**Inspecting branches:**
```r
tar_read(my_target, branches = 1)  # Read just first branch
tar_branch_names(my_target)        # See all branch names
tar_branches(my_target)            # Branch metadata
```

**The `_targets/` directory:**
```
_targets/
├── meta/
│   └── meta         # SQLite database - pipeline state lives here
├── objects/         # Serialized target outputs
├── scratch/         # Temporary files during execution  
└── user/            # Your custom storage (tar_path_target())
```

**Environment variables that help:**
```r
Sys.setenv(TAR_PROJECT = "path/to/_targets.R")  # Run from anywhere
Sys.setenv(TAR_MAKE_REPORTER = "verbose")       # More output
```

**Common gotchas:**
- `format = "file"` requires *local* paths - `/vsis3/` won't work
- `repository = "aws"` was deprecated - use `format = "qs", repository = "aws"`
- `tar_option_get()` shows current settings
- Branch order matches `tar_group()` order (1:n guarantee)
- `tar_destroy()` deletes everything - there's no undo

---

# Part I: targets Fundamentals

## The Format/Repository Split

### What Changed

Early versions of targets used combined format strings like `format = "aws_qs"` or `format = "aws_parquet"`. This was deprecated in favor of separating concerns:

```r
# Old (deprecated)
tar_target(x, data, format = "aws_qs")

# New
tar_target(x, data, format = "qs", repository = "aws")
```

### Why It Matters

The split wasn't just cosmetic. It:

1. **Eliminates combinatorial explosion** - Adding a new cloud provider (GCP) or new format (nanoparquet) doesn't require implementing every combination
2. **Clarifies mental model** - "format" is about serialization, "repository" is about where data lives
3. **Enables CAS** - Content-addressable storage needed a clean separation to work properly

### The Lesson

When you see deprecated patterns in old code or Stack Overflow answers, understand that the new pattern exists because of architectural insights, not arbitrary change.

---

## Content-Addressable Storage (CAS)

### The Problem It Solves

Standard targets storage overwrites files:

```
_targets/objects/my_target  # Always contains latest version
```

CAS stores by content hash:

```
my_cas/
  1fffeb09ad36e84a  # Version 1 of my_target
  68328d833e6361d3  # Version 2 of my_target
  798af464fb2f6b30  # Version 3 of my_target
```

### When to Use It

- **Collaboration** - Multiple people can work on branches without overwriting each other's results
- **Reproducibility** - Roll back to any previous pipeline state by reverting metadata
- **Auditing** - Keep historical versions of outputs

### When NOT to Use It

- Large outputs that change frequently (storage costs accumulate)
- Simple single-user pipelines
- When you don't need historical versions

### Implementation via `tar_repository_cas()`

You can create custom CAS backends for any storage system:

```r
tar_repository_cas(
  upload = function(key, path) { ... },
  download = function(key, path) { ... },
  exists = function(key) { ... }
)
```

This enables targets to work with custom cloud storage, institutional repositories, or specialized file systems.

---

## The `tar_format()` Contract

### The Five Functions

When creating a custom format with `tar_format()`, you provide:

| Function | Purpose | Input | Output |
|----------|---------|-------|--------|
| `read` | Load data from disk | file path | R object |
| `write` | Save data to disk | R object, file path | (side effect) |
| `marshal` | Prepare for transfer to worker | R object | serializable form |
| `unmarshal` | Restore after transfer from worker | serialized form | R object |
| `convert` | Compute hash for change detection | R object | hash string |

### The Critical Insight: `convert()` Controls Everything

The `convert()` function's return value is used for **both** hashing AND gets passed through the pipeline. This is not obvious from the documentation.

If your `convert()` returns a hash string:
- That hash is used for change detection ✓
- But that hash ALSO becomes the value passed to `write()` ✗

This causes problems when you want to:
- Store one thing (a file path)
- But hash something else (an S3 ETag)

### Workaround Pattern

For external file tracking (like S3), use marker files instead of custom formats:

```r
# Write to S3, create local marker with ETag
create_s3_marker <- function(vsis3_uri) {
  etag <- get_s3_etag(vsis3_uri)
  marker_file <- file.path("_s3_markers", digest::digest(vsis3_uri), ".txt")
  writeLines(c(vsis3_uri, etag), marker_file)
  marker_file  # Return local file for targets to track
}
```

This separates the concerns that `tar_format()` conflates.

---

## Error Handling Philosophy

### The Evolution

Error handling in targets has evolved through community discussion, notably [GitHub Discussion #1310](https://github.com/ropensci/targets/discussions/1310).

| Option | Behavior | Use Case |
|--------|----------|----------|
| `error = "stop"` | Halt pipeline on first error | Default, strict correctness |
| `error = "continue"` | Skip errored target, continue others | Batch processing, exploration |
| `error = "null"` | Return NULL, continue downstream | When downstream can handle missing |
| `error = "trim"` | Return partial results from error point | Long-running transformations |

### When to Use `error = "continue"`

Set globally when:
- Running large batch jobs
- Processing many independent items where some may fail
- Exploring data where partial results are valuable

```r
tar_option_set(error = "continue")
```

### Debugging Failed Targets

Enable workspace saving:

```r
tar_option_set(workspace_on_error = TRUE)
```

Then debug with:

```r
tar_workspace(failed_target_name)
# All upstream dependencies are now loaded
```

---

## Transient Errors in Cloud/Distributed Workflows

### The Reality

Documentation assumes errors are deterministic. Real cloud workflows face:

- **Network timeouts** - S3/GCS requests fail intermittently
- **Rate limiting** - Too many API calls trigger throttling
- **Resource contention** - Multiple workers competing for connections
- **Transient outages** - Cloud services have brief unavailability

### Symptoms

- Targets that fail randomly but succeed on retry
- Errors that correlate with parallelism level
- Failures during peak usage times
- "Connection reset" or timeout errors

### Strategies

**1. Reduce parallelism when errors spike:**

```r
# In tar_make_clustermq() or tar_make_future()
# Reduce workers when seeing transient failures
tar_make_future(workers = 2)  # Down from 8
```

**2. Add retry logic in your functions:**

```r
retry_s3_operation <- function(expr, max_attempts = 3, delay = 5) {
  for (i in seq_len(max_attempts)) {
    result <- tryCatch(expr, error = function(e) e)
    if (!inherits(result, "error")) return(result)
    if (i < max_attempts) Sys.sleep(delay * i)  # Exponential backoff
  }
  stop(result)
}
```

**3. Use `error = "continue"` and rerun:**

```r
tar_option_set(error = "continue")

# First run - some targets may fail
tar_make()

# Second run - only retries failed targets
tar_make()
```

**4. Monitor and adapt:**

```r
# Check what failed
tar_errored()

# See error messages
tar_meta() |> 
  dplyr::filter(!is.na(error)) |> 
  dplyr::select(name, error)
```

### The Hard Truth

There's no perfect solution for transient errors. The best approach combines:
- Retry logic in critical operations
- `error = "continue"` for resilience
- Manual reruns for stubborn failures
- Reducing parallelism as a diagnostic step

---

# Part II: Mental Models

## The Mental Model Shift: DataFrames to Branches

### The Common Starting Point

R users naturally think in dataframes:

```r
# "I'll keep everything together"
results <- data.frame(
  region = c("north", "south", "east"),
  input_file = c("n.tif", "s.tif", "e.tif"),
  processed_file = c("n_proc.tif", "s_proc.tif", "e_proc.tif"),
  stats = c(...)
)
```

### The Problem

If one region's input changes:
- The entire dataframe target is invalidated
- ALL regions reprocess
- No parallelism possible

### The targets Way

```r
regions <- c("north", "south", "east") |> tar_target()

processed <- {
  process_region(regions)
} |> tar_target(pattern = map(regions))

stats <- {
  compute_stats(processed)
} |> tar_target(pattern = map(processed))
```

### The Insight

**The pipeline IS your data structure.**

- Each branch is tracked independently
- Only changed branches rebuild
- Branches run in parallel automatically
- Dependencies are explicit and visible

### Bringing It Back Together

When you need combined results:

```r
# No pattern = aggregates all branches
summary <- {
  summarize_all(processed)  # Gets ALL branches
} |> tar_target()
```

### Transition Helpers

- `tar_group()` - Branch over row groups in a dataframe (good transition step)
- `iteration = "list"` - Control how branches combine
- `tar_read(target, branches = 1)` - Inspect individual branches

### The `tar_group()` Contract

When transitioning from grouped dataframes to branches, `tar_group()` provides a critical guarantee that's easy to overlook.

The `tar_group()` function assigns an explicit integer column (`tar_group`) with values 1 to n, which `targets` uses to define both the subsetting and the iteration order of branches. This ordering is deterministic and documented — it's the contract that guarantees branch order matches group order.

Unlike R factors or SQL result sets (where ordering can be arbitrary or implementation-dependent), `tar_group` makes the correspondence explicit and reliable.

```r
# Create grouped data with explicit ordering
data_grouped <- data |>
  group_by(region) |>
  tar_group()

# tar_group column now has integers 1:n
# Branch 1 = group 1, Branch 2 = group 2, etc.
```

**Mapping branches back to groups:**

You have two options:

1. **Carry the identifier through** (more robust):
```r
process_branch <- {
  # Return the group identifier alongside results
  list(
    region = unique(data_grouped$region),
    result = compute_something(data_grouped)
  )
} |> tar_target(pattern = map(data_grouped))
```

2. **Rely on 1:n ordering** (valid but requires care):
```r
# Branch indices match group indices
# Can join back to distinct grouping values
```

**Best practice:** Carry the identifier. The ordering guarantee makes index-based approaches valid, but explicit identifiers are more robust to upstream changes.

**Sanity checks are wise:**
```r
process_branch <- {
  # Assert expected group at branch start

  stopifnot(unique(data_grouped$region) == expected_regions[tar_branch_index()])
  # ... rest of processing
} |> tar_target(pattern = map(data_grouped))
```

This catches upstream bugs early - if grouping changes unexpectedly, you'll know immediately rather than getting silently wrong results.

---

## File Tracking: Expectations vs Reality

### What `format = "file"` Actually Does

1. Target returns a file path (character string)
2. targets calls `file.exists()` to verify
3. targets computes hash from file contents
4. Hash is stored in metadata for change detection

### The Limitation

`file.exists()` only works for **local filesystem paths**.

These DON'T work:
- `/vsis3/bucket/key.tif` (GDAL virtual paths)
- `s3://bucket/key` (S3 URIs)
- `https://...` (URLs - use `format = "url"` instead)

### A Workaround: Marker Files

For cloud storage with direct write (like GDAL's `/vsis3/`):

1. Write to cloud storage
2. Query cloud for content hash (ETag)
3. Store path + hash in local marker file
4. Return marker file path to targets

```r
my_target <- {
  # Write directly to S3
  gdalraster::warp(input, "/vsis3/bucket/output.tif")
  
  # Create marker with ETag
  create_s3_marker("/vsis3/bucket/output.tif")
} |> tar_target(format = "file")

# Downstream: read marker to get S3 path
downstream <- {
  s3_path <- read_s3_marker(my_target)$path
  # Use s3_path with GDAL
} |> tar_target()
```

### Built-in Cloud Support

For standard cloud storage where targets manages uploads:

```r
tar_target(
  x, 
  data,
  format = "qs",
  repository = "aws",  # or "gcp"
  resources = tar_resources(
    aws = tar_resources_aws(bucket = "my-bucket")
  )
)
```

But this doesn't help when you need tools like GDAL to write directly to cloud paths.

---

## Memory Management

### When It Matters

Large pipelines or big data objects can exhaust memory. Symptoms:
- R crashes without error
- Slowdowns late in pipeline
- Out-of-memory errors

### Key Options

```r
tar_option_set(
  memory = "transient",       # Unload targets after use
  garbage_collection = TRUE   # Run gc() between targets
)
```

### `memory = "transient"` vs `"persistent"`

| Setting | Behavior | Use When |
|---------|----------|----------|
| `persistent` | Keep in memory until pipeline ends | Small objects, frequently reused |
| `transient` | Unload after downstream targets run | Large objects, memory pressure |

### Per-Target Override

```r
tar_target(
  big_raster,
  load_huge_file(),
  memory = "transient"  # Override global setting
)
```

### The Trade-off

Transient memory increases I/O (reloading from disk) but prevents memory exhaustion. For cloud storage, this also affects bandwidth.

---

# Part III: Deferred Computation Patterns

## R's Lazy Evaluation Ecosystem

targets isn't alone in leveraging R's lazy evaluation capabilities. Several packages have developed sophisticated patterns for deferred execution, each solving different problems.

### dbplyr: Query Building Without Execution

The `dplyr` → `dbplyr` abstraction is perhaps the most elegant example of lazy evaluation in R:

```r
library(dplyr)
library(dbplyr)

# Connect to database
con <- DBI::dbConnect(RSQLite::SQLite(), "database.db")
tbl_lazy <- tbl(con, "large_table")

# Build a query - nothing executes yet
query <- tbl_lazy |>
 filter(year > 2020) |>
 group_by(region) |>
 summarise(total = sum(value)) |>
 arrange(desc(total))

# Inspect the generated SQL
show_query(query)
#> SELECT region, SUM(value) AS total
#> FROM large_table
#> WHERE year > 2020
#> GROUP BY region
#> ORDER BY total DESC

# Only when you collect() does execution happen
result <- collect(query)
```

The magic: `tbl_lazy` uses a `LIMIT` query (or backend equivalent) to fetch just enough rows to render a preview, while accumulating downstream operations into a coalesced, potentially optimized SQL query. The database's query optimizer then handles execution efficiently.

This pattern - *build a specification, optimize it, execute only when needed* - is foundational to how dbplyr achieves performance parity with hand-written SQL while maintaining dplyr's ergonomics.

### stars: Lazy Operations on Datacubes

The `stars` package extends lazy patterns to spatiotemporal arrays:

```r
library(stars)

# Lazy proxy - doesn't load data
proxy <- read_stars("large_raster.tif", proxy = TRUE)

# Operations are recorded, not executed
result <- proxy |>
 st_warp(crs = 32632) |>
 slice(band, 1:3)

# Data loads only when needed (plot, write, compute)
```

However, `sf` (for vector data) doesn't have equivalent lazy semantics - operations execute immediately. This is a design choice, not a fundamental limitation. Lazy vector patterns exist in several packages: `lazysf`, `gdalraster::GDALVector`, `VicmapR`, and others. The sf package took a specific pathway prioritizing immediate evaluation and tight integration with the tidyverse, but lazy vector geospatial operations are entirely feasible and actively developed elsewhere.

### raster → terra: The Live Pointer Problem

The evolution from `raster` to `terra` illustrates a fundamental tension in R's lazy evaluation story.

`raster` package (legacy):
```r
library(raster)

r <- raster("file.tif")  # Creates R object with file reference
# Object can be serialized (saved to RDS)
# But: slow, memory-inefficient, limited format support
```

`terra` package (modern):
```r
library(terra)

r <- rast("file.tif")  # Creates SpatRaster with C++ pointer
# Fast, memory-efficient, uses GDAL directly
# But: pointer is transient - cannot be serialized!

saveRDS(r, "raster.rds")  # Saves metadata only
r2 <- readRDS("raster.rds")  # Pointer is invalid!
```

The `terra` design is correct for performance - live GDAL dataset handles enable efficient streaming without loading entire rasters into memory. But it breaks assumptions about R object persistence that targets (and users) rely on.

### geotargets: Bridging the Gap

The [geotargets](https://github.com/ropensci/geotargets) package addresses exactly this tension:

```r
library(targets)
library(geotargets)

list(
 tar_terra_rast(
   large_raster,
   terra::rast("input.tif") |>
     terra::project("EPSG:32632")
 )
)
```

`tar_terra_rast()` handles the serialization problem by:
1. Executing the terra operations
2. Writing the result to a file (GeoTIFF, COG, etc.)
3. Returning metadata that targets can serialize
4. Reconstructing the `SpatRaster` on load

This is exactly the pattern we developed for S3 files - store a *reference* (file path, marker) rather than the *object*, and reconstruct on demand.

### The Serialization Spectrum

| Package | Lazy Evaluation | Serializable | Solution |
|---------|-----------------|--------------|----------|
| dbplyr | Query building | Yes (query text) | SQL is text |
| stars (proxy) | Deferred loading | Partial | File references |
| terra | Live pointers | No | geotargets wraps |
| gdalcli | Job specs | Yes (GDALG JSON) | Designed for it |
| targets | Pipeline DAG | Yes (metadata) | Hash-based |

The common thread: **lazy evaluation requires careful thought about what to serialize**. Objects that hold live resources (database connections, file handles, C++ pointers) need wrapper patterns to work with persistence and caching systems like targets.

---

## Workflow Tools Across Languages

Different languages enable different workflow patterns. Understanding these tradeoffs helps you choose the right tool and explains why targets feels different from alternatives.

### R's NSE Advantage

R's Non-Standard Evaluation (NSE) gives targets a fundamental architectural advantage. The pipeline graph exists in **the structure of the code itself**, not as a runtime data structure.

**Python (explicit graph construction):**

```python
from dask import delayed

@delayed
def process(x):
    return x + 1

@delayed  
def combine(a, b):
    return a + b

# Graph is materialized in memory
x = delayed(load_data)()
y = process(x)
z = process(x)
result = combine(y, z)  # result is a Delayed object holding graph structure
```

**R (implicit graph from code):**

```r
# The graph IS the code - targets analyzes it, never materializes it
list(
  tar_target(x, load_data()),
  tar_target(y, process(x)),
  tar_target(z, process(x)),
  tar_target(result, combine(y, z))
)
```

targets uses NSE to:
1. Capture the unevaluated expressions
2. Analyze dependencies by inspecting symbols
3. Build the graph lazily during execution
4. Never hold the full graph as a data structure

### Scaling Implications

Explicit graph construction hits limits with very large workflows:
- **Memory overhead** - Each node is an object
- **Serialization costs** - Graphs must be pickled for distribution
- **Visualization breaks** - Can't render 10,000 node graphs
- **Scheduler overhead** - Must traverse graph data structure

targets avoids these because:
- **Expressions are lightweight** - Just code, not objects
- **Analysis is lazy** - Only inspect what's needed
- **Metadata is separate** - `_targets/meta/` tracks state without graph materialization
- **Incremental by design** - Only outdated targets are even considered

### Python Workflow Tools

Several Python projects provide workflow functionality, each with different tradeoffs:

**Pydra** (from the Nipype neuroimaging ecosystem) is philosophically closest to targets:

```python
from pydra import Workflow, mark

@mark.task
def process_region(region):
    return heavy_computation(region)

# Build workflow
wf = Workflow(name="analysis", input_spec=["regions"])
wf.split("regions")  # Like pattern = map()
wf.add(process_region(region=wf.lzin.regions))
wf.combine("regions")  # Aggregate branches

result = wf(regions=["north", "south", "east"])
```

Pydra provides cached execution, splitter/combiner semantics, and distributed execution (SLURM, SGE, Dask). But compared to targets: more verbose workflow definition (explicit graph construction), smaller ecosystem, originally neuroimaging-focused.

**Prefect** and **Airflow** are workflow orchestrators focused on production deployment - rich UIs, scheduling, triggers. They're designed for *operational* workflows (ETL, ML pipelines in production), not *analytical* workflows (exploratory data science).

**Kedro** focuses on ML pipeline best practices - structured project templates, data catalog abstraction. It's more about *project structure* than *incremental computation*.

### dask-expr: A Different Approach

`dask-expr` (default in Dask 2024+) addressed graph materialization, but only for dataframes:

```python
import dask.dataframe as dd

# dask-expr builds an expression tree, not a task graph
df = dd.read_parquet("s3://bucket/data/")
result = (
    df[df.value > 0]
    .groupby("region")
    .agg({"value": "sum"})
)

# Expression tree optimized at compute time
result.compute()
```

This is essentially a query optimizer - powerful for dataframe operations, but doesn't help with arbitrary computation:

```python
@delayed
def custom_analysis(chunk):
    model = train_complex_model(chunk)
    return model.predict(chunk)

# Falls back to explicit task graph
results = [custom_analysis(chunk) for chunk in chunks]
```

### The Key Distinction

| Concern | dask-expr | targets |
|---------|-----------|---------|
| Optimizes | Single dataframe query | Multi-step pipeline |
| Tracks | Column/row dependencies within query | Target dependencies across pipeline |
| Caches | Nothing (recomputes each run) | Everything (skips unchanged) |
| Scope | DataFrames only | Arbitrary R objects |
| Goal | Fast single execution | Fast incremental re-execution |

dask-expr asks: "How do I run this dataframe query efficiently?"

targets asks: "What's the minimum work needed to update my pipeline?"

These are complementary concerns. In Python, you might use dask-expr within a pipeline orchestrated by Prefect. In R, targets handles both levels.

### Side-by-Side Comparison

**targets (R):**
```r
list(
  tar_target(data, load_data()),
  tar_target(processed, process(data)),
  tar_target(summary, summarize(processed))
)
```

**Pydra (Python):**
```python
wf = Workflow(name="analysis", input_spec=["input"])
wf.add(load_data(name="data"))
wf.add(process(name="processed", data=wf.data.lzout.out))
wf.add(summarize(name="summary", processed=wf.processed.lzout.out))
wf.set_output([("summary", wf.summary.lzout.out)])
```

The R version infers dependencies from symbol usage (`process(data)` → depends on `data`). Python requires explicit wiring (`data=wf.data.lzout.out`).

This isn't to say Python can't do workflow management - clearly it can, with many mature tools. But the specific pattern of "lightweight incremental pipelines with automatic dependency detection" is uniquely enabled by R's language features.

---

## Out-of-Memory Data: ff, matter, and bigmemory

When data exceeds available RAM, several R packages provide memory-mapped or disk-backed alternatives to standard R vectors and matrices:

**ff** - File-backed vectors and arrays:
```r
library(ff)

# Create a file-backed vector (lives on disk, accessed in chunks)
x <- ff(vmode = "double", length = 1e9)  # 1 billion elements
x[1:1000] <- rnorm(1000)  # Only loads/writes chunks as needed
```

**bigmemory** - Shared memory matrices:
```r
library(bigmemory)

# Create a disk-backed matrix
m <- big.matrix(nrow = 1e6, ncol = 1000, type = "double", 
                backingfile = "bigmat.bin", descriptorfile = "bigmat.desc")

# Can be shared across R sessions
m2 <- attach.big.matrix("bigmat.desc")  # Another process can access it
```

**matter** - Out-of-core arrays with delayed operations:
```r
library(matter)

# Create a matter matrix backed by a file
m <- matter_mat(data = rnorm(1e6), nrow = 1000, ncol = 1000,
                path = "matrix.bin")

# Operations are deferred where possible
result <- m %*% t(m)  # Doesn't load entire matrix
```

**Relevance to targets:**

These packages solve a different problem than targets:
- **targets** - "Don't recompute what hasn't changed"
- **ff/bigmemory/matter** - "Don't load what doesn't fit in memory"

But they interact in important ways:

| Concern | targets | ff/bigmemory/matter |
|---------|---------|---------------------|
| Problem | Recomputation waste | Memory limits |
| Solution | Content-addressed caching | Disk-backed storage |
| Granularity | Entire target objects | Chunks/regions |
| Persistence | `_targets/objects/` | Custom backing files |

When using these packages with targets:
- The *file paths* (backing files) can be tracked by targets
- The actual data lives outside targets' store
- Serialization of the R object just saves metadata + file reference
- Similar pattern to terra's `SpatRaster` and our S3 markers!

---

## ALTREP: R's Hidden Lazy Evaluation Framework

ALTREP (Alternative Representations) is an R internals feature (since R 3.5) that enables lazy and deferred evaluation at the vector level. Most R users don't know it exists, but many packages leverage it.

**What ALTREP enables:**

```r
# This sequence doesn't allocate 1 billion doubles:
x <- 1:1e9  # ALTREP compact sequence - stores only start, end, step

object.size(1:1e9)       # 680 bytes (!)
object.size(c(1:1e9))    # Forces materialization - 8 GB

# Subsetting works without materializing:
x[500000000]  # Computed on-the-fly
```

**Packages using ALTREP:**

- **vroom** - Lazy CSV reading (columns load on first access)
- **arrow** - Lazy Parquet/Arrow access
- **data.table** - Some internal optimizations
- **R itself** - Sequences, string interning, memory mapping

**How ALTREP works:**

Instead of storing actual data, an ALTREP vector stores:
1. A *class* defining how to compute/fetch elements
2. *Metadata* sufficient to produce elements on demand
3. Optional *materialized cache* for repeated access

```r
# vroom uses ALTREP - columns aren't read until accessed
library(vroom)
df <- vroom("huge_file.csv", altrep = TRUE)

# Column hasn't been read yet
pryr::object_size(df$column1)  # Small - just ALTREP wrapper

# First access reads from disk
head(df$column1)  # Now it's read (or partially read)
```

**Relevance to targets:**

ALTREP is orthogonal to targets but understanding it helps explain:
- Why some packages feel "faster" despite handling huge data
- Why serialization can be tricky (ALTREP objects may need materialization)
- Why `object.size()` sometimes lies

For targets users:
- ALTREP objects generally serialize correctly (R handles it)
- But the *serialized form* may be fully materialized (larger than in-memory)
- Packages like vroom with ALTREP can make targets appear faster (lazy loading)

### The Common Thread: Deferred Computation

All these patterns share a philosophy:

| Pattern | What's Deferred | Until When |
|---------|-----------------|------------|
| targets | Computation | Outdated + `tar_make()` |
| dbplyr | Query execution | `collect()` |
| terra | Raster I/O | Pixel access |
| gdalcli | GDAL execution | `gdal_job_run()` |
| ff/bigmemory | Memory allocation | Element access |
| ALTREP | Vector materialization | Element access |
| stars proxy | Array loading | Computation/plot |

R's flexibility enables all these patterns, but they don't automatically compose. Understanding which layer is doing what helps you:
- Avoid accidentally forcing materialization
- Choose the right tool for your bottleneck
- Debug unexpected memory or performance issues

---

# Part IV: Geospatial Patterns

## GDAL's Lazy Patterns

GDAL itself has a strong foundation in lazy evaluation - data isn't read until actually needed, and the VSI (Virtual System Interface) family provides abstraction over storage backends. The recent GDALG format and `gdalcli` R package (by Andrew Brown) take this further.

**gdalcli** provides lazy job specification for GDAL operations:

```r
library(gdalcli)

# Nothing executes yet - just builds a specification
pipeline <- gdal_raster_reproject(
  input = "/vsis3/bucket/input.tif",
  dst_crs = "EPSG:32632"
) |>
  gdal_raster_scale(src_min = 0, src_max = 10000, dst_min = 0, dst_max = 255) |>
  gdal_raster_convert(output = "/vsis3/bucket/output.tif", output_format = "COG")

# Inspect the pipeline
pipeline
#> <gdal_job>
#> Pipeline: 3 step(s)
#> [1] raster reproject (input: /vsis3/bucket/input.tif)
#> [2] raster scale
#> [3] raster convert (output: /vsis3/bucket/output.tif)

# Execute only when explicitly requested
gdal_job_run(pipeline)
```

Pipelines can be serialized to GDALG format (JSON) for persistence and sharing:

```r
# Save pipeline for later
gdal_save_pipeline(pipeline, "workflow.gdalg.json")

# Load and execute elsewhere
loaded <- gdal_load_pipeline("workflow.gdalg.json")
gdal_job_run(loaded)
```

**gdalcli and targets are complementary:**

| Concern | gdalcli | targets |
|---------|---------|---------|
| Scope | Single GDAL workflow | Multi-step analytical pipeline |
| Lazy unit | GDAL operations | Arbitrary R code |
| Caching | None (re-executes each run) | Content-addressed with skip logic |
| Change detection | None | Hash-based invalidation |
| Dependencies | Linear pipeline | Arbitrary DAG |
| Goal | Efficient GDAL execution | Incremental pipeline updates |

**Using them together:**

```r
# targets manages the pipeline; gdalcli manages GDAL operations within it
list(
  tar_target(
    processed_raster,
    {
      job <- gdal_raster_reproject(
        input = input_file,
        dst_crs = "EPSG:32632"
      ) |>
        gdal_raster_convert(
          output = paste0("/vsis3/bucket/", region, ".tif"),
          output_format = "COG"
        )
      
      gdal_job_run(job)
      create_s3_marker(paste0("/vsis3/bucket/", region, ".tif"))
    },
    pattern = map(region),
    format = "file"
  )
)
```

Here:
- **targets** handles: caching, invalidation, dependency tracking, parallelism across regions
- **gdalcli** handles: GDAL operation composition, efficient execution, cloud storage I/O

This is the right separation of concerns. GDAL is excellent at what it does (geospatial data transformation), but pipeline orchestration is a different problem requiring different abstractions.

---

## Aggregating Many DataFrames: The DuckDB/Parquet Pattern

A common targets pattern: branch over many inputs, produce a dataframe from each, then combine. The naive approach hits memory and performance walls quickly.

**The problem:**

```r
# 500 branches, each produces a dataframe
processed <- {
  compute_stats(input_file)  # Returns a dataframe
} |> tar_target(pattern = map(input_files))

# Combine them all
combined <- {
  # This tries to hold all 500 dataframes in memory!
  dplyr::bind_rows(processed)
} |> tar_target()
```

**What doesn't scale well:**

| Method | Problem |
|--------|---------|
| `dplyr::bind_rows()` | All dataframes in memory simultaneously |
| `data.table::rbindlist()` | Faster, but still memory-bound |
| `purrr::map_dfr()` | Same memory issue |
| Writing CSVs + `vroom::vroom()` | CSV overhead, no pushdown |

**The duckdbfs + Parquet solution:**

Write Parquet files from each branch, then use DuckDB to query them as a unified dataset with lazy evaluation and predicate pushdown:

```r
library(targets)

list(
  # Each branch writes a parquet file
  tar_target(
    processed,
    {
      df <- compute_stats(input_file)
      out_path <- sprintf("outputs/stats_%s.parquet", input_id)
      arrow::write_parquet(df, out_path)
      out_path  # Return path, not data
    },
    pattern = map(input_files),
    format = "file"
  ),
  
  # Aggregate via DuckDB - streams through files
  tar_target(
    combined,
    {
      duckdbfs::open_dataset(processed) |>
        group_by(region) |>
        summarise(total = sum(value)) |>
        collect()
    }
  )
)
```

**Why this works:**

- **Parquet** - Columnar, compressed, fast to read specific columns
- **DuckDB** - Vectorized execution, predicate pushdown, parallel reads
- **duckdbfs** - Zero-copy integration, treats files as a single table
- **Memory** - Only loads chunks being processed, not entire dataset

**Real example - pixel-wise raster statistics:**

When computing statistics across many rasters, the cell index abstraction lets you use dataframe tools instead of array operations:

```r
# Convert raster pixels to long-form dataframe with cell index
raster_to_df <- function(raster_path) {
  r <- terra::rast(raster_path)
  data.frame(
    cell = 1:terra::ncell(r),
    red = terra::values(r[[1]]),
    green = terra::values(r[[2]]),
    blue = terra::values(r[[3]])
  )
}

# Write each raster's pixels as parquet
tar_target(
  pixel_files,
  {
    df <- raster_to_df(input_raster)
    out <- sprintf("pixels/%s.parquet", basename(input_raster))
    arrow::write_parquet(df, out)
    out
  },
  pattern = map(input_rasters),
  format = "file"
)

# Compute median across all rasters per pixel
tar_target(
  median_pixels,
  {
    duckdbfs::open_dataset(pixel_files) |>
      group_by(cell) |>
      summarise(
        red = median(red, na.rm = TRUE),
        green = median(green, na.rm = TRUE),
        blue = median(blue, na.rm = TRUE)
      ) |>
      collect()
  }
)
```

This pattern:
- Processes hundreds of rasters without loading all into memory
- Leverages SQL-style aggregation (DuckDB is extremely fast at this)
- Parallelizes reads across parquet files automatically
- Works with targets' caching - only outdated rasters reprocess

**The cell index abstraction:**

Representing raster pixels as dataframe rows indexed by cell number enables:
- SQL-style operations (group_by, join, filter)
- Integration with the entire tidyverse/dbplyr ecosystem
- Easy parallelization via file partitioning
- Memory-efficient streaming aggregation

The tradeoff: you lose spatial operations (neighborhoods, focal stats). But for pixel-wise calculations across many rasters (compositing, temporal statistics, classification), dataframe tools can be faster and more memory-efficient than array operations.

**Alternatives and variations:**

| Tool | Use Case |
|------|----------|
| `duckdbfs` | Best for ad-hoc queries, easy setup |
| `arrow::open_dataset()` | Pure Arrow, good for very large datasets |
| `polars` (via reticulate or polars-r) | Fast, lazy, but less mature in R |
| `sparklyr` | When data exceeds single machine |

The duckdbfs pattern has become the go-to for this use case - it's fast, memory-efficient, and composes well with targets.

---

## Raster Indexing Abstractions: Beyond Coordinates

The cell index abstraction touches on a deeper topic: how we reference spatial data. Different indexing schemes have different tradeoffs for storage, computation, and interoperability.

**1D cell index vs per-dimension indices:**

| Approach | Example | Pros | Cons |
|----------|---------|------|------|
| 1D cell index | `cell = row * ncol + col` | Single join key, compact, dataframe-friendly | Loses dimensional structure, harder to chunk |
| Per-dimension | `(row, col)` or `(x, y)` | Natural for arrays, chunk-aligned | Multiple keys, more complex joins |
| Coordinate-based | `(lon, lat)` | Human-readable, CRS-aware | Floating point issues, irregular grids |

**xarray and the index evolution:**

xarray has traditionally used coordinate arrays for indexing (one 1D array per dimension). Recent developments introduce more flexible index types:

- **RasterIndex** - For affine-transformed grids (like GeoTIFFs)
- **MultiIndex** - Hierarchical indexing
- **Custom indexes** - User-defined spatial indexes

This reflects a recognition that coordinates-as-arrays doesn't capture all the ways we reference spatial data. A raster with a simple affine transform shouldn't need to store millions of coordinate values.

**The chunking problem:**

When data is chunked (Zarr, COG, Dask arrays), indices need to map between:
- **Global scope** - Cell 1,000,000 in the full array
- **Chunk scope** - Cell 500 in chunk (3, 7)

xarray and Zarr handle this for array operations, but the abstractions aren't easily separated for use in non-array contexts (like dataframe joins or database queries).

**Rasterized polygon indexes:**

A powerful trick: rasterize polygons not to pixel values, but to a compact index structure. Instead of a full raster, store:

```
row | col_start | col_end | polygon_id
----|-----------|---------|------------
100 | 50        | 75      | 42
100 | 80        | 95      | 43
101 | 48        | 97      | 42
...
```

This run-length encoding (RLE) representation:
- Massively compresses polygon rasters (especially for large, simple polygons)
- Enables fast point-in-polygon lookup (binary search on row, then col range check)
- Can use global cell index instead of (row, col) pairs
- Works as a spatial join acceleration structure

**Packages and projects exploring these ideas:**

| Package | Language | Focus |
|---------|----------|-------|
| `controlledburn` | R | Polygon rasterization with flexible output |
| `rusterize` | Rust | High-performance rasterization primitives |
| `rasterix` | Python | Experimental raster index abstractions |
| `exactextract` | R/C++ | Fast zonal statistics via coverage fractions |
| **Apache Sedona** | Scala/Java/Python/R | Distributed spatial SQL, raster/vector indexing at scale |

**Apache Sedona (SedonaDB)** deserves special mention. It provides:
- Spatial SQL on Spark/Flink (distributed processing)
- Cross-language bindings (Scala, Java, Python, R via sparklyr)
- R-tree and quad-tree spatial indexes
- Raster support with map algebra operations
- GeoParquet integration

Sedona represents the "heavy hitting" end of spatial indexing - when your data exceeds single-machine scale or you need SQL semantics across spatial operations. It's increasingly relevant as geospatial datasets grow and cloud-native formats (COG, Zarr, GeoParquet) enable distributed processing.

**exactextract and the GEOS consolidation:**

`exactextract` (by Dan Baston) introduced efficient coverage-fraction-based zonal statistics to R. Rather than simple point-in-polygon tests, it computes what fraction of each pixel is covered by a polygon - critical for accurate statistics at polygon boundaries.

This work is now being consolidated into GEOS itself as core rasterization functionality:
- [GEOS PR #1232](https://github.com/libgeos/geos/pull/1232) - Initial rasterization support
- [GEOS PR #1295](https://github.com/libgeos/geos/pull/1295) - Further refinements

This is significant because GEOS is the foundational geometry library underlying most open-source geospatial tools. Having efficient rasterization in GEOS means:
- **R**: The `wk` and `geos` packages (and packages building on them) gain these capabilities
- **Python**: Shapely, GeoPandas, and the broader ecosystem benefit
- **PostGIS**: PostgreSQL spatial operations improve
- **GDAL/OGR**: Vector operations get faster rasterization paths

This consolidation points toward a future where high-performance raster/vector operations are available at the library level rather than requiring specialized packages. For R specifically, this strengthens the `wk`/`geos`/`s2` stack as a foundation for next-generation spatial tools - composable, performant primitives that can be assembled in different ways depending on the use case.

**Why this matters for targets workflows:**

These indexing abstractions affect how you structure pipelines:

1. **Storage efficiency** - RLE polygon index vs full raster can be 100x smaller
2. **Join performance** - 1D cell index enables database-style joins
3. **Chunk boundaries** - Index scheme affects how work partitions across branches
4. **Interoperability** - Some indexes serialize better than others

When designing targets pipelines for spatial data, consider:
- What indexing scheme matches your operations?
- Can you use dataframe tools instead of array tools?
- How do chunk boundaries affect your branching strategy?
- What's the most compact representation for your spatial relationships?

The geospatial Python ecosystem (xarray, Zarr, rioxarray) has invested heavily in flexible indexing. R's ecosystem is more fragmented but packages like terra, stars, gdalraster, and controlledburn offer building blocks. Bridging these - perhaps via Parquet/GeoParquet as an interchange format - is an active area of development.

---

## Datacube Concepts Beyond xarray: GTI, STAC, and GeoParquet

The Python xarray ecosystem has championed the "datacube" concept - multidimensional arrays with labeled coordinates, lazy evaluation, and chunked storage (Zarr). But similar concepts are emerging through different pathways, often without the datacube label.

**GDAL's GTI (GDAL Tile Index) format:**

GTI is a meta-format that describes how multiple raster files combine into a virtual mosaic:

```xml
<!-- Simplified GTI structure -->
<GDALTileIndex>
  <IndexDataset>tiles.gpkg</IndexDataset>
  <LocationField>location</LocationField>
  <SortField>datetime</SortField>
  <ResolutionStrategy>Average</ResolutionStrategy>
</GDALTileIndex>
```

GTI provides:
- Virtual mosaics from many files (like VRT but more flexible)
- Attribute-based filtering (by time, sensor, cloud cover, etc.)
- Sort ordering for temporal stacks
- Resolution conflict handling

This is datacube functionality without requiring array infrastructure - just files and metadata.

**STAC (SpatioTemporal Asset Catalog):**

STAC standardizes how we describe collections of spatial data:

```json
{
  "type": "Feature",
  "stac_version": "1.0.0",
  "properties": {
    "datetime": "2024-01-15T10:30:00Z",
    "eo:cloud_cover": 5,
    "platform": "sentinel-2a"
  },
  "assets": {
    "B04": {"href": "s3://bucket/B04.tif"},
    "B08": {"href": "s3://bucket/B08.tif"}
  }
}
```

STAC enables:
- Discovery of data across providers
- Filtering by space, time, and properties
- Direct access to cloud-optimized assets (COG, Zarr)
- Language-agnostic (JSON API, not Python-specific)

**STAC-GeoParquet:**

The newest evolution: STAC catalogs stored as GeoParquet files. Instead of querying a STAC API, you download a single Parquet file containing the entire catalog:

```r
library(duckdbfs)
library(sfarrow)

# Query a STAC catalog as a spatial dataframe
catalog <- open_dataset("s3://bucket/catalog.parquet")

# Filter with SQL pushdown
items <- catalog |>
  filter(datetime >= "2024-01-01", cloud_cover < 10) |>
  filter(st_intersects(geometry, my_aoi)) |>
  collect()

# Get asset URLs
cog_urls <- items$assets$B04$href
```

This brings datacube-style queries (filter by time, space, properties) to any tool that reads Parquet - no Python, no xarray, no specialized APIs.

**The convergence:**

| Concept | xarray/Zarr | GTI | STAC | STAC-GeoParquet |
|---------|-------------|-----|------|-----------------|
| Data model | ND array | Virtual mosaic | Asset catalog | Spatial dataframe |
| Query language | Python/xarray | GDAL SQL | STAC API | SQL/DuckDB |
| Storage | Zarr chunks | Any raster files | Cloud assets | Parquet + COGs |
| Lazy evaluation | Dask | GDAL VRT-like | API pagination | Predicate pushdown |
| Ecosystem | Python-centric | GDAL (any language) | Language-agnostic | Any Parquet reader |

**Why this matters for R and targets:**

These approaches are more accessible from R than the xarray stack:
- **GTI** - Works through any GDAL binding (terra, gdalraster, sf)
- **STAC** - The `rstac` package provides native access
- **STAC-GeoParquet** - Just Parquet queries via arrow/duckdb

For targets pipelines:

```r
list(
  # Query STAC-GeoParquet for items matching criteria
  tar_target(
    stac_items,
    {
      open_dataset("s3://earth-search/sentinel-2.parquet") |>
        filter(datetime >= start_date, cloud_cover < 10) |>
        filter(st_intersects(geometry, aoi)) |>
        collect()
    }
  ),
  
  # Branch over matching scenes
  tar_target(
    processed_scenes,
    {
      cog_url <- stac_items$assets$B04$href
      process_scene(cog_url)
    },
    pattern = map(stac_items)
  )
)
```

The datacube concept is being democratized - you don't need xarray or Python to work with spatiotemporal data collections. GDAL, STAC, and GeoParquet provide the building blocks; targets provides the orchestration.

---

## Content-Addressable Storage in Context

The marker file pattern we developed for S3 tracking shares conceptual DNA with content-addressable storage systems. While these projects don't explicitly reference each other, they solve similar problems with similar patterns.

**Comparison with Icechunk:**

[Icechunk](https://github.com/earth-mover/icechunk) (by Earthmover) provides versioned, content-addressed storage for Zarr arrays:

| Concept | Icechunk | targets + markers |
|---------|----------|-------------------|
| Content addressing | Chunk content hashes | S3 ETags |
| Version tracking | Icechunk manifests | `_targets/meta/meta` |
| Storage backend | S3/GCS/Azure | S3 via `/vsis3/` |
| Rollback capability | Snapshot IDs | Git + metadata |
| Virtualization | VirtualiZarr references | Marker files with paths |

Icechunk solves versioned, content-addressed array storage. Our marker approach solves versioned, content-addressed pipeline outputs. Both decouple:
- **What** the data is (content hash)
- **Where** it lives (cloud path)
- **When** it was created (version/snapshot)

The convergent design suggests these are natural patterns for cloud-native scientific data workflows.

---

# Practical Reference

## Practical Patterns

### Audit Pipeline for External Changes

When external systems might modify your cloud data:

```r
# audit_s3.R - separate pipeline
list(
  tar_target(markers, list.files("_s3_markers", full.names = TRUE)),
  tar_target(
    etag_check,
    check_all_etags(markers)  # Compare stored vs current
  )
)
```

Run periodically:
```r
tar_make(script = "audit_s3.R", store = "_targets_audit")
```

### Conditional Execution

Skip expensive targets during development:

```r
tar_target(
  expensive_model,
  train_model(data),
  cue = tar_cue(mode = if (Sys.getenv("FULL_RUN") == "true") "thorough" else "never")
)
```

### Debug Mode

Load a target's inputs without running it:

```r
tar_load_everything()  # Load all completed targets
# Now manually run/debug target code
```

Or for errored targets:

```r
tar_workspace(failed_target)  # Loads upstream state
```

---

## Summary: Key Insights

1. **Separation of concerns** - Format (serialization) vs Repository (location) are distinct
2. **The pipeline is your data structure** - Think branches, not dataframe rows
3. **`convert()` in `tar_format()` conflates hashing and value passing** - Use marker files for external file tracking
4. **Transient errors are normal in cloud workflows** - Design for retry and recovery
5. **`error = "continue"` is your friend** - Especially for batch processing
6. **Memory management matters at scale** - Use `transient` and garbage collection
7. **External changes need auditing** - Cloud storage can change outside your pipeline
8. **Lazy evaluation patterns vary in serializability** - Understand what can persist
9. **Dataframe tools can outperform array tools** - Cell index abstraction for pixel operations
10. **Datacube concepts are language-agnostic** - GTI, STAC, GeoParquet work everywhere

---

## Resources

- [targets Manual](https://books.ropensci.org/targets/)
- [targets GitHub Discussions](https://github.com/ropensci/targets/discussions) - Rich source of design rationale
- [targets Design Specification](https://books.ropensci.org/targets-design/) - Internal architecture
- [targetopia](https://wlandau.github.io/targetopia/) - Ecosystem of targets extensions
- [geotargets](https://github.com/ropensci/geotargets) - Geospatial targets extensions
- [gdalcli](https://github.com/brownag/gdalcli) - Lazy GDAL operations in R
- [Discussion #1310](https://github.com/ropensci/targets/discussions/1310) - Error handling evolution

---

## Contributing

This document captures discovered knowledge. If you've learned something the hard way that others should know, consider:

1. Opening a GitHub Discussion on the targets repo
2. Contributing to this document
3. Writing a blog post and sharing with the R community

The best documentation comes from real-world experience.
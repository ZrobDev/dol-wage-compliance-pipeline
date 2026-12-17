# DOL WHD compliance pipeline

The pipeline pulls Wage and Hour Division enforcement cases from the DOL API into a warehouse, and publishes aggregates of them.

## Language

**Case**:
One WHD enforcement action against one employer, identified by its case ID. The source can republish a case with changes; the newest version wins.
_Avoid_: record, row (for a case)

**Page file**:
One API page of cases as fetched, kept in the state directory. It is the unit that is loaded into the warehouse.
_Avoid_: batch, chunk

**Pending page files**:
The page files in the state directory that the warehouse has not loaded yet, including any left behind by an earlier, interrupted run.

**State directory**:
The one durable place that holds the checkpoint, the page files and the warehouse file (`warehouse/whd.duckdb`) for a pipeline.
_Avoid_: cache, work dir

**Checkpoint**:
The offset an interrupted run had reached, together with the watermark it was using. Only a full run resumes from it.
_Avoid_: cursor, bookmark

**Watermark**:
The newest `load_dt` already in the warehouse. An incremental run asks the API only for cases published after it.
_Avoid_: high-water mark, cutoff

**Quiet week**:
A run that found no cases past the watermark and had no pending page files to load. This is normal, because DOL publishes about quarterly.

**Broken filter**:
An incremental run that found nothing while the API's newest `load_dt` is past the watermark. It is treated as a failure, never as a quiet week.

**Ingest outcome**:
What one ingest run did: the pages and cases it fetched, the rows it loaded, and the watermark it ran from.

**Small cell**:
An aggregate cell with fewer than 3 cases. It publishes its case count and withholds every measure.

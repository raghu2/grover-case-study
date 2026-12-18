# S3 to warehouse ingestion (local test)

This runs entirely in Docker Compose. MinIO stands in for S3, a generator fills it with fake shop events, and an ingest job loads them into DuckDB (which stands in for Snowflake).

## Run it

```bash
docker compose run --rm --build ingest   # starts MinIO, generates the data, loads it
docker compose run --rm --no-deps ingest # run ingest again, only new files get loaded
docker compose down -v                   # clean up everything
```

While the stack is up you can browse the bucket at http://localhost:9001 (login: test / test12345).

## What happens

- **Generator:** writes 200 files per day for the last 3 days to `s3://events/raw/<yyyy-mm-dd>/<random name>.<json|evt|dat|log>`. Each file is 2-16 KB and holds rental shop events: which product, category, country, device and price.
- **Ingest:** lists the bucket, skips files it has already loaded, downloads the rest in parallel (10 threads), inserts the events and prints how many landed per day.

## Edge cases

| Case | What happens | How to see it |
|---|---|---|
| Re-run or retry | Loaded files are remembered in `loaded_files`, and inserts are safe to repeat, so a half-loaded file just gets picked up again | Run ingest twice, the second run loads 0 new files |
| Duplicate events | `ON CONFLICT (event_id) DO NOTHING`. The generator uploads one file twice on purpose | The load doesn't fail, and event counts stay the same |
| Corrupt file | It's logged and skipped, and the other files carry on. It isn't marked as loaded, so the next run retries it | `Skipping ... JSONDecodeError` in the output |
| Late file | New files are picked up on the next run | Run the generator again, then ingest |
| Nothing new | The run finishes cleanly | The second run |
| Odd file names | The format is read from the content, not the name | Mixed `.json`, `.evt`, `.dat` and `.log` files |

## Not included

There's no Airflow and no Snowflake here. DuckDB replaces Snowflake, and a plain script replaces the DAG. The ingest code is split into small functions, so wrapping it in a DAG later is a small change.

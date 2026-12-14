# Apex trade stream

Polls the Apex `Trade` JDBC procedure and streams the rows to a browser grid over a
WebSocket as JSON. The JDBC connection and value conversion follow
`examples/python/apexjdbc/jdbcquery_repostats_sample.py`; its pandas statistics are left out.

```
trade_stream_server.py   FastAPI app: JDBC poller, diff, WebSocket fan-out
static/index.html        ag-Grid page that applies the snapshot and deltas
static/ag-grid/          ag-Grid Community 36.3.0 (MIT), served locally
requirements.txt         Python dependencies
```

## How it works

```
Apex --JDBC--> poll_loop --diff--> JDBCTradeServer --WebSocket--> browsers
               (every N s)         (one queue per client)
```

* One background task runs the query every `POLL_SECS` on a single JDBC thread, so
  polls never overlap and the event loop is never blocked by JDBC.
* Only the columns in `APEX_PUBLISH_COLUMNS` are read, sent and compared (all
  columns if it is not set). The key column is always included.
* Each result is diffed against the previous one by `APEX_KEY_COLUMN`. Only new,
  changed and deleted rows are sent, as one frame encoded once and shared by all
  clients. When nothing changed, nothing is sent. A change in a column that is not
  published does not count as a change.
* A new client gets a snapshot, then deltas. Every snapshot and delta carries a sequence
  number, and a client that sees a gap reconnects.
* A client that falls more than `CLIENT_QUEUE` frames behind has its backlog
  replaced by a fresh snapshot, so a slow browser cannot grow server memory.
* JDBC failures are pushed to the browser as a `status` frame (the page shows
  "stale"). The server then reconnects with backoff, doubling up to `MAX_BACKOFF_SECS`.
* Decimal columns are sent as exact strings, never as floats.

## Run (PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt

$env:APEX_HOST = "servername"; $env:APEX_PORT = "12345"
$env:APEX_USER = "username";   $env:APEX_PASSWORD = "password"
$env:APEX_JDBC_JAR = "\path\to\JDBCDriver-10.5-jdk17-with-dependencies.jar"
$env:APEX_KEY_COLUMN = "TradeNo"
$env:APEX_PUBLISH_COLUMNS = "TradeNo,Ver,Type,Counterparty,StartCash,EndCash"   # optional

uvicorn trade_stream_server:app --host 0.0.0.0 --port 8000
```

On a LAN, consider adding `--ws-per-message-deflate false` to the `uvicorn` command.
By default uvicorn compresses every WebSocket message again for each client, so the
server's CPU cost grows with the number of browsers even though the JSON is encoded
only once.

Then open http://localhost:8000/. Credentials are read from the environment only,
never from source.

| Variable | Default | |
|---|---|---|
| `APEX_HOST` / `APEX_PORT` | required | Not needed if `APEX_JDBC_URL` is set. |
| `APEX_USER` / `APEX_PASSWORD` | required | |
| `APEX_JDBC_JAR` | none | Path to the Apex JDBC driver jar. Optional if it is already on the classpath. |
| `APEX_KEY_COLUMN` | required | Unique per row. If it's wrong, the error lists the columns the query returned. |
| `APEX_PUBLISH_COLUMNS` | all columns | Comma-separated columns to send and compare, in display order. The key column is added first if missing. An unknown name fails with the list of available columns. |
| `APEX_QUERY` | the sample's EUR `call Trade(...)` | |
| `POLL_SECS` | `5.0` | Fixed rate. A warning is logged if a fetch takes over half the interval. |
| `MAX_BACKOFF_SECS` | `30` | Longest wait between reconnect attempts after a failure. |
| `APEX_JDBC_URL` / `APEX_JDBC_DRIVER` | `jdbc:apex://host:port` / Apex driver | Override for other environments. |
| `CLIENT_QUEUE` | `64` | Frames buffered per client before it is resynced. |
| `LOG_LEVEL` | `INFO` | `DEBUG` logs each poll's fetch and diff time. |

The page needs no internet access: ag-Grid is served by this app from
`static/ag-grid/`. Its license is in `static/ag-grid/LICENSE.txt`.

## Wire protocol

One JSON object per binary WebSocket frame (UTF-8):

```
{"t":"snap",  "seq":N, "key":"TradeRef", "cols":[{"name":..,"type":..}], "rows":[[..],..]}
{"t":"delta", "seq":N, "up":[[..],..], "del":[key,..]}
{"t":"status","ok":true|false, "err":str|null, "ts":epoch_ms}
```

A delta applies on top of `seq` N-1. Column types are `str | int | decimal | bool | date`.

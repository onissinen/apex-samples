"""Apex trade stream: polls the Apex ``Trade`` JDBC procedure and pushes changes to
browsers as JSON over a WebSocket.

How it works, end to end:

    Apex --JDBC--> poll_loop --diff--> TradeBroadcaster --WebSocket--> browsers
                   (every N s)         (one queue per client)

  1. A background task (poll_loop) runs the query every POLL_SECS seconds on a
     dedicated JDBC thread, so the web server never blocks on the database.
  2. Each result is compared with the previous one by a key column (the trade
     reference). Only new, changed and deleted rows are put in a "delta" message.
  3. The delta is encoded to JSON once and the same bytes are queued for every
     connected browser. A browser that has just connected, or has fallen behind,
     gets a full "snapshot" instead.

Connection and value conversion come from
apex-samples/examples/python/apexjdbc/jdbcquery_repostats_sample.py;

To Run (credentials are retrived environment variables):
    set APEX_HOST / APEX_PORT / APEX_USER / APEX_PASSWORD / APEX_JDBC_JAR / APEX_KEY_COLUMN
    set APEX_PUBLISH_COLUMNS=TradeNo,Ver,StartCash...   (optional; default is every column)
    set LOG_LEVEL (INFO, DEBUG etc. optional; default is INFO)
    uvicorn trade_stream_server:app --host 0.0.0.0 --port 8000
    open http://localhost:8000/

Wire protocol: one JSON object per binary WebSocket frame (UTF-8). Three types of messages:
1. Snap - all trades and their columns. Columns are published as name-type once in the message, followed by trade row values in the same order.
2. Delta - trades that have been modified/added/deleted are sent. Modified+added are under "up" (upsert) and deleted are under "del".
3. Status - Exception/Error messages, "ok" with value of true indicates service is up.

    {"t":"snap",  "seq":N, "key":"TradeRef", "cols":[{"name":..,"type":..}], "rows":[[..],..]}
    {"t":"delta", "seq":N, "up":[[..],..], "del":[key,..]}
    {"t":"status","ok":true|false, "err":str|null, "ts":epoch_ms}

A delta applies on top of seq N-1. A client that sees a gap reconnects and gets a new
snapshot. Column types are str | int | decimal | bool | date. Decimal values are sent as
plain strings ("-1234.56") so no precision is lost to JavaScript doubles.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path

import jaydebeapi
import jpype
import orjson
from fastapi import FastAPI, WebSocket
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

# Configure logger
log = logging.getLogger("trade_stream")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")

STATIC_DIR = Path(__file__).with_name("static")

# The EUR query from the sample: everything '<all>' apart from currency.
JDBC_TRADE_QUERY = ("call Trade('<all>','EUR','<all>','<all>','<all>','<all>','<all>',null,false,false,false,false,false,false,false,false)")


# --------------------------------------------------------------------------- config

@dataclass(frozen=True, slots=True)
class Config:
    """All settings, read once from environment variables at startup.
    frozen=True makes the settings read-only once loaded."""
    driver: str
    url: str
    user: str
    password: str
    jar: str | None
    query: str
    key_column: str          # unique per row (trade reference); used to diff polls
    publish_columns: tuple   # columns sent to clients and diffed; empty = all
    poll_secs: float
    max_backoff_secs: float
    client_queue: int        # frames buffered per client before it is resynced

    @classmethod
    def from_env(cls) -> Config:
        """Build a Config from environment variables.

        Required variables raise a clear error when missing; the rest have
        sensible defaults."""
        def need(name: str) -> str:
            value = os.environ.get(name)
            if value is None:
                raise RuntimeError(f"environment variable {name} is not set")
            return value

        url = os.environ.get("APEX_JDBC_URL") or f"jdbc:apex://{need('APEX_HOST')}:{need('APEX_PORT')}"
        return cls(
            driver=os.environ.get("APEX_JDBC_DRIVER", "com.fisglobal.apex.JDBCDriver.ApexDriver"),
            url=url,
            user=need("APEX_USER"),
            password=need("APEX_PASSWORD"),
            jar=os.environ.get("APEX_JDBC_JAR"),   # optional if already on the classpath
            query=os.environ.get("APEX_QUERY", JDBC_TRADE_QUERY),
            key_column=need("APEX_KEY_COLUMN"),
            # "TradeRef, Price,,Qty" -> ("TradeRef", "Price", "Qty")
            publish_columns=tuple(c.strip() for c in os.environ.get("APEX_PUBLISH_COLUMNS", "").split(",")
                                  if c.strip()),
            poll_secs=float(os.environ.get("POLL_SECS", "5.0")),
            max_backoff_secs=float(os.environ.get("MAX_BACKOFF_SECS", "30")),
            client_queue=int(os.environ.get("CLIENT_QUEUE", "64")),
        )


@dataclass(frozen=True, slots=True)
class Columns:
    """The result set's layout. Read from the metadata on the first poll only: the
    query's columns are assumed never to change while the server runs."""
    cols: tuple          # ((name, type_tag), ...), as sent to clients
    kinds: tuple         # reader kind per column, a key of _bind_readers' table
    indices: tuple       # 1-based ResultSet position per column
    key_index: int       # position of the key column in cols


# DataSnapshot + diff
@dataclass(frozen=True, slots=True)
class DataSnapshot:
    """One poll's result. Never mutated after creation, so the event loop can read it
    while the JDBC thread builds the next one."""
    seq: int = 0                                # increases by one on every change
    cols: tuple = ()                            # ((name, type_tag), ...)
    key_index: int = -1
    rows: dict = field(default_factory=dict)    # key -> row tuple, in query order
    

# java.sql.Types name -> (type tag sent to clients, reader kind).
# The type tag tells the browser how to display a column; the reader kind picks
# the function that reads the value out of the JDBC ResultSet (see _bind_readers).
_TYPES = {
    "VARCHAR": ("str", "str"), "LONGVARCHAR": ("str", "str"), "CHAR": ("str", "str"),
    "INTEGER": ("int", "int"), "SMALLINT": ("int", "int"), "TINYINT": ("int", "int"),
    "BIGINT": ("int", "int"),
    "DECIMAL": ("decimal", "dec"), "NUMERIC": ("decimal", "dec"),
    "FLOAT": ("decimal", "dec"), "DOUBLE": ("decimal", "dec"),
    "DATE": ("date", "obj"), "TIME": ("date", "obj"), "TIMESTAMP": ("date", "obj"),
    "BIT": ("bool", "bool"), "BOOLEAN": ("bool", "bool"),
}
_FALLBACK = ("str", "obj")                          # unhandled types: value as string


# --------------------------------------------------------------------------- JDBC side
# Everything in this section runs on the single JDBC thread (see _jdbc below).
# Python talks to the Java JDBC driver through JPype, which runs a JVM inside
# this process; jaydebeapi wraps that in a familiar Python DB-API interface.

def create_database_connection(cfg: Config):
    """Open a JDBC connection, starting the JVM on first use.

    The sample lets jaydebeapi.connect() start the JVM. Here it is started explicitly
    so that Ctrl+C / SIGTERM go to Python (interrupt=False, -Xrs) instead of the JVM
    exiting the process under uvicorn while the poller is mid-query.
    convertStrings=True matches what jaydebeapi would have used.
    """
    if not jpype.isJVMStarted():
        jpype.startJVM("-Xrs", classpath=[cfg.jar] if cfg.jar else None,
                       convertStrings=True, interrupt=False)
    return jaydebeapi.connect(cfg.driver, cfg.url, [cfg.user, cfg.password])


def read_columns(meta, key_column: str, publish_columns: tuple) -> Columns:
    """Read names and types from ResultSetMetaData, keep the published columns and
    locate the key column among them.

    With no publish_columns every column is kept. Otherwise the columns are kept in
    the configured order, with the key column put first if it is not listed.
    Columns that are not published are never read, sent or compared."""
    # java.sql.Types holds the integer codes the driver reports; map them to our table.
    T = jpype.JClass("java.sql.Types")
    by_code = {int(getattr(T, name)): v for name, v in _TYPES.items()}

    # Every column in the result, in query order. JDBC numbers columns from 1.
    found = []                                      # (name, type_tag, kind, index)
    for i in range(1, meta.getColumnCount() + 1):
        tag, kind = by_code.get(int(meta.getColumnType(i)), _FALLBACK)
        found.append((str(meta.getColumnLabel(i)), tag, kind, i))
    names = [name for name, *_ in found]
    if key_column not in names:
        raise RuntimeError(f"key column {key_column!r} not in result; columns are {names}")

    # Narrow down to the configured columns. A typo fails loudly instead of
    # silently publishing an empty column.
    if publish_columns:
        missing = [n for n in publish_columns if n not in names]
        if missing:
            raise RuntimeError(f"publish columns {missing} not in result; columns are {names}")
        wanted = list(dict.fromkeys(publish_columns))  # drop duplicates, keep order
        if key_column not in wanted:
            wanted.insert(0, key_column)            # the diff and the browser need the key
        found = [found[names.index(n)] for n in wanted]
        names = wanted

    return Columns(tuple((name, tag) for name, tag, _, _ in found),
                   tuple(kind for _, _, kind, _ in found),
                   tuple(i for _, _, _, i in found),
                   names.index(key_column))


def _bind_readers(rs, kinds):
    """Return one reader per column, bound to this ResultSet.

    A reader is a small function that takes a column number and returns that
    cell of the current row as a plain Python value (str, int, bool or None).

    Follows the sample's per-java.sql.Types handlers, with these changes:
      * Readers close over the ResultSet's bound methods, which saves the per-cell
        JPype attribute lookup and dict lookup that the sample does. Binding is a
        handful of closures per poll; the metadata itself is not read again.
      * Formatted numbers stay exact decimal strings. JSON has no decimal type, and
        a browser would parse a bare number into a float anyway.
      * Integers are read as text and parsed in Python, like decimals: one Java
        call per cell, and a NULL or blank value reads as None, not 0.
      * The boolean reader checks wasNull(), so NULL is not read as false.
      * A NULL DATE/TIME/TIMESTAMP reads as None, not the string 'None'.
    """
    # Look the Java methods up once here rather than once per cell: with
    # thousands of rows per poll, those lookups add up.
    get_string, get_object = rs.getString, rs.getObject
    get_bool, was_null = rs.getBoolean, rs.wasNull

    def r_str(i):
        return get_string(i)                        # str or None (convertStrings=True)

    def r_dec(i):
        s = get_string(i)                           # Apex formats numbers: '1,234.56'
        if s is None:
            return None
        s = s.replace(",", "").strip()
        return s or None

    # Apex returns integers as text too ('1,234', or '' when empty), so parse
    # the string rather than trust getObject to give a Java Integer.
    def r_int(i):
        s = get_string(i)
        if s is None:
            return None
        s = s.replace(",", "").strip()
        return int(s) if s else None

    # JDBC returns false for a NULL boolean; wasNull() tells them apart. The
    # driver decides what counts as true, so no guessing at its text format.
    def r_bool(i):
        v = get_bool(i)
        return None if was_null() else bool(v)

    def r_obj(i):
        o = get_object(i)
        return None if o is None else str(o)

    by_kind = {"str": r_str, "dec": r_dec, "int": r_int, "bool": r_bool, "obj": r_obj}
    return [by_kind[k] for k in kinds]


def fetch_trades(conn, cfg: Config, columns: Columns | None):
    """Run the query; return (columns, rows) with each row a tuple of JSON-ready values.

    The metadata is read only when columns is None (the first successful poll);
    after that the given layout is reused as is."""
    curs = conn.cursor()
    try:
        curs.execute(cfg.query)
        rs = curs._rs        # raw java.sql.ResultSet, as in the sample: skips JayDeBeApi's converters
        if rs is None:
            raise RuntimeError("query returned no result set")
        if columns is None:
            columns = read_columns(rs.getMetaData(), cfg.key_column, cfg.publish_columns)
            log.info("published columns: %s", ", ".join(f"{n} ({t})" for n, t in columns.cols))
        # Pair each published column's JDBC position with its reader.
        cells = tuple(zip(columns.indices, _bind_readers(rs, columns.kinds)))
        # The hot loop: one iteration per row. Local names avoid attribute lookups.
        rs_next = rs.next
        rows = []
        append = rows.append
        while rs_next():
            append(tuple([read(i) for i, read in cells]))
        return columns, rows
    finally:
        curs.close()         # closes the ResultSet and statement; the connection is reused


def next_datasnapshot(prev: DataSnapshot, columns: Columns, rows):
    """Diff a fresh result against the previous snapshot.

    Rows are matched by their key column. A row whose key is new, or whose values
    differ from last time, goes in "up" (upserts); a key that has disappeared goes
    in "del". Rows hold only the published columns, so changes in other columns
    are not seen here at all.

    Returns (datasnapshot, delta_frame). datasnapshot is prev itself if nothing changed. delta_frame is
    None when clients need a full snapshot instead (first poll)."""
    k = columns.key_index
    new = {r[k]: r for r in rows}                   # index the rows by key
    if len(new) != len(rows):
        log.warning("%d rows share a %s with another row; only the last of each is kept",
                    len(rows) - len(new), columns.cols[k][0])

    if not prev.cols:                               # first poll: nothing to diff against
        return DataSnapshot(prev.seq + 1, columns.cols, k, new), None

    old = prev.rows
    # Tuples compare element by element, so one != tells whether any value changed.
    up = [r for key, r in new.items() if old.get(key) != r]
    gone = [key for key in old if key not in new]
    if not up and not gone:
        return prev, None                           # nothing to send this time
    seq = prev.seq + 1
    return DataSnapshot(seq, columns.cols, k, new), orjson.dumps({"t": "delta", "seq": seq, "up": up, "del": gone})


def poll_once(conn, cfg: Config, prev: DataSnapshot, columns: Columns | None):
    """One poll: fetch the rows, diff them against prev, and log how long each step took.

    Returns (datasnapshot, delta_frame, columns); pass columns back in on the next poll."""
    t0 = time.perf_counter()
    columns, rows = fetch_trades(conn, cfg, columns)
    t1 = time.perf_counter()
    datasnapshot, delta = next_datasnapshot(prev, columns, rows)
    t2 = time.perf_counter()
    log.debug("fetched %d rows in %.0f ms, diffed in %.1f ms", len(rows), (t1 - t0) * 1e3, (t2 - t1) * 1e3)
    return datasnapshot, delta, columns


# --------------------------------------------------------------------------- fan-out
# Everything in this section runs on the event loop thread.

class TradeBroadcaster:
    """Holds the latest snapshot and fans each update out to every connected browser.

    Each browser gets its own bounded asyncio.Queue of encoded frames. Messages are
    encoded to JSON once and the same bytes are shared, so each extra client
    costs only a cheap queue put, not another encoding."""

    def __init__(self, client_queue: int):
        self.datasnapshot = DataSnapshot()
        self._snap: bytes | None = None             # cached encoding of datasnapshot
        self._ok = False
        self._status = self._status_frame(False, "connecting")
        self._client_queue = max(client_queue, 2)   # room for at least snapshot + status
        self.clients: set[asyncio.Queue[bytes]] = set()

    @staticmethod
    def _status_frame(ok: bool, err: str | None) -> bytes:
        """Encode a status message: is the database reachable, and if not, why."""
        return orjson.dumps({"t": "status", "ok": ok, "err": err, "ts": int(time.time() * 1000)})

    def publish(self, datasnapshot: DataSnapshot, delta: bytes | None) -> None:
        """Make datasnapshot current and send clients the delta (or a full snapshot)."""
        self.datasnapshot, self._snap = datasnapshot, None
        self._broadcast(delta if delta is not None else self.snapshot())    

    def snapshot(self) -> bytes:
        """The full current table as one message, for new or lagging clients.

        Encoded lazily and at most once per datasnapshot, then shared by every client."""
        if self._snap is None:
            b = self.datasnapshot
            self._snap = orjson.dumps({
                "t": "snap", "seq": b.seq,
                "key": b.cols[b.key_index][0] if b.cols else None,
                "cols": [{"name": n, "type": t} for n, t in b.cols],
                "rows": list(b.rows.values()),
            })
        return self._snap

    def _broadcast(self, frame: bytes) -> None:
        """Queue one frame for every client without ever waiting on a slow one."""
        for q in self.clients:
            try:
                q.put_nowait(frame)
            except asyncio.QueueFull:
                # Slow consumer: drop its backlog and send the current state instead.
                # Memory per client stays bounded and it catches up in one frame.
                while not q.empty():
                    q.get_nowait()
                q.put_nowait(self.snapshot())
                q.put_nowait(self._status)

    def addClient(self) -> asyncio.Queue[bytes]:
        """Register a new client. Its queue starts with the current snapshot and status."""
        q: asyncio.Queue[bytes] = asyncio.Queue(maxsize=self._client_queue)
        q.put_nowait(self.snapshot())
        q.put_nowait(self._status)
        self.clients.add(q)
        log.info("client joined (%d connected)", len(self.clients))
        return q

    def removeClient(self, q: asyncio.Queue[bytes]) -> None:
        """Forget a client that has disconnected."""
        self.clients.discard(q)
        log.info("client left (%d connected)", len(self.clients))

    def set_status(self, ok: bool, err: str | None = None) -> None:
        """Tell clients whether polling works, so the page can show a connection banner."""
        if ok and self._ok:
            return                                  # don't resend "ok" on every poll
        self._ok = ok
        self._status = self._status_frame(ok, err)
        self._broadcast(self._status)        


# --------------------------------------------------------------------------- poller

# One thread owns the JVM-side connection: JDBC connections are not safe to share
# between threads, and this keeps polls from overlapping.
_jdbc = ThreadPoolExecutor(max_workers=1, thread_name_prefix="jdbc")


def _one_line(e: Exception) -> str:
    """Short error text for the browser: Java exceptions stringify with a full stack trace."""
    lines = str(e).strip().splitlines()
    return f"{type(e).__name__}: {lines[0] if lines else ''}"[:300]


async def poll_loop(cfg: Config, tradebroadcaster: TradeBroadcaster) -> None:
    """Poll Apex forever and publish every change, reconnecting after errors.

    The blocking JDBC calls run on the _jdbc thread via run_in_executor, so the
    event loop stays free to serve WebSocket clients while a query runs. On an
    error the connection is dropped and retried with exponential backoff
    (poll_secs, 2x, 4x, ... up to max_backoff_secs), so a database outage does
    not turn into a flood of reconnect attempts."""
    loop = asyncio.get_running_loop()
    conn = None
    columns: Columns | None = None      # read once, then kept across polls and reconnects
    backoff = cfg.poll_secs
    try:
        while True:
            try:
                if conn is None:
                    #Connect to Apex via JDBC
                    log.info("connecting to %s", cfg.url)
                    conn = await loop.run_in_executor(_jdbc, create_database_connection, cfg)
                    log.info("JDBC connection created")
                t0 = loop.time()

                #Run JDBC query and return a datasnapshot, delta and column list
                datasnapshot, delta, columns = await loop.run_in_executor(_jdbc, poll_once, conn, cfg, tradebroadcaster.datasnapshot, columns)
                if datasnapshot is not tradebroadcaster.datasnapshot:   # something changed
                    tradebroadcaster.publish(datasnapshot, delta)
                tradebroadcaster.set_status(True)
                backoff = cfg.poll_secs
                delay = cfg.poll_secs - (loop.time() - t0)   # fixed rate, not fixed gap
            except Exception as e:                          # CancelledError is not an Exception
                log.exception("poll failed")
                tradebroadcaster.set_status(False, _one_line(e))
                if conn is not None:
                    with suppress(Exception):
                        await loop.run_in_executor(_jdbc, conn.close)
                    conn = None
                delay, backoff = backoff, min(backoff * 2, cfg.max_backoff_secs)
            await asyncio.sleep(max(0.0, delay))
    finally:
        # Runs on shutdown (task cancelled): close the connection cleanly.
        if conn is not None:
            with suppress(Exception):
                await loop.run_in_executor(_jdbc, conn.close)

# --------------------------------------------------------------------------- web app
@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start the poller when the web server starts, and stop it on shutdown."""
    cfg = Config.from_env()
    app.state.tradebroadcaster = tradebroadcaster = TradeBroadcaster(cfg.client_queue)
    poller = asyncio.create_task(poll_loop(cfg, tradebroadcaster), name="apex-poller")
    try:
        yield                                       # the server runs while we wait here
    finally:
        poller.cancel()
        with suppress(asyncio.CancelledError):
            await poller

app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")   # ag-grid etc.

@app.get("/")
async def index():
    """Serve the browser page that shows the live trade grid."""
    return FileResponse(STATIC_DIR / "index.html")


@app.websocket("/ws")
async def trades_ws(ws: WebSocket):
    """One browser connection: forward its queued frames until it disconnects.

    Sending and receiving run side by side: a background task (pump) writes
    frames from the client's queue, while this coroutine waits for the
    disconnect."""
    tradebroadcaster: TradeBroadcaster = ws.app.state.tradebroadcaster
    await ws.accept()
    q = tradebroadcaster.addClient()

    async def pump():
        while True:
            await ws.send_bytes(await q.get())

    sender = asyncio.create_task(pump())
    try:
        # Read until the client goes away, so a closed socket is noticed even when
        # the datasnapshot is quiet and nothing is being sent.
        while (await ws.receive())["type"] != "websocket.disconnect":
            pass
    finally:
        sender.cancel()
        with suppress(asyncio.CancelledError, Exception):
            await sender
        tradebroadcaster.removeClient(q)

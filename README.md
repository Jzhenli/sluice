# sluicegate

**sluicegate** is the PyPI distribution of **sluice** - a bus + storage foundation library for embedded gateways. Pure standard library (`sqlite3` / `asyncio` / `threading`), zero third-party runtime dependencies, built for single-process ARM/eMMC gateways.

Four facades: **Bus** (in-memory fan-out) / **Store** (single-writer persistence) / **DurableLog** (offset-based consumption) / **Kv** (mirrored KV), plus **Tasks** (rollups, retention cleanup, event & outbox pruning - scheduled by the app, no built-in timers).

- The PyPI name is `sluicegate`; the import name stays `sluice`.

## Docs

- User guide, design document (Chinese) and the architecture diagram: [docs/](https://github.com/Jzhenli/sluice/tree/main/docs)
- [Changelog](CHANGELOG.md)

## Requirements

- Python >= 3.12 (3.13+ recommended); SQLite >= 3.51.3 (or backports 3.44.6 / 3.50.7 — the withdrawn 3.52.0 is rejected). `Store()` fails fast with `SqliteVersionError` on older SQLite; pass `allow_old_sqlite=True` for the single-connection degraded mode.
- Install: `pip install sluicegate`, or `pip install -e .` from a clone.

## Quick start

```python
import asyncio, time
from sluice import DurableLog, Kv, SeriesId, Store, Tasks, TimestampMs
from sluice.ops import SampleOp

async def main():
    store = Store("gateway.db")             # version check + schema init at construction
    kv, log, tasks = Kv(store), DurableLog(store), Tasks(store)

    await kv.reload()                       # rebuild the KV mirror at startup

    ts = TimestampMs(int(time.time() * 1000))
    await store.commit([SampleOp(SeriesId(1), ts, 21.5)])       # telemetry (NORMAL)
    seq = await log.append("cmd", "reboot", {"by": "remote"})   # event (FULL by default)

    rows = await store.read_samples([1], ts, ts + 1)            # day-partitioned query

    await tasks.rollup_1m()                 # app-scheduled; the library never spawns timers

    await store.close()

asyncio.run(main())
```

- **Writes**: `store.offer()` for high-frequency telemetry (non-blocking, `False` on a full queue), `commit()` when you need confirmation. `NORMAL` for telemetry, `FULL` for commands/config/offsets; avoid per-item `commit()` in hot loops.
- **Threading in one line**: the event loop never touches SQLite — reads go through a read-only thread pool, writes through the single-writer store thread; non-loop threads may only use `offer()`, `read_sync()` and other sync APIs.
- **Domain types**: `SeriesId` / `TimestampMs` are zero-cost `NewType`s — misaligned arguments fail in your IDE / mypy.

## Tests & benchmarks

```bash
python -m pytest -q
python benchmarks/bench_sluice.py
python benchmarks/bench_stress.py
```

## Known limitations

- Delivery semantics: DB-writing handlers are **exactly once** (ops and offset share one transaction); side-effect handlers are **at least once** with a stable `seq` for dedup.
- The outbox ships storage primitives only; the sending driver and the retry cap are app responsibilities.
- No real power-cut test rig yet; durability is validated via SQLite WAL semantics and all-or-nothing batches.
- Rollups are mean-only; `Source` is a protocol (collectors are app plugins); multi-process access to one database file is unsupported.

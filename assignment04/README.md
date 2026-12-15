# Sliding Search Query Counter

This minimal assignment has two local processes. `generator.py` is a TCP server that emits one JSON line per event (`timestamp` and `query`). `streaming.py` connects with Spark's socket source, validates the JSON, normalizes the query, performs an event-time aggregation, and prints changed counts to the terminal. No Kafka or Docker is needed.

## Installation

The validated environment uses PySpark 4.3.0, Python 3.13, and Java 21.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run

Start the generator first in terminal 1:

```bash
source .venv/bin/activate
python generator.py --host 127.0.0.1 --port 9999
```

Then start Spark in terminal 2:

```bash
source .venv/bin/activate
python streaming.py --host 127.0.0.1 --port 9999
```

Stop either program with Ctrl-C. For a quick demonstration, add `--trigger "5 seconds"` to the streaming command. The production/default intended trigger is 5 minutes.

## Normalization and time semantics

Valid queries contain one or two lowercase ASCII words of one to three letters. Spark splits each query into words, sorts the array, and joins it again using native SQL functions. Thus `big dat` and `dat big` both become `big dat`; no Python UDF is used.

These four time settings have different jobs:

- **Window duration: 24 hours.** Each count covers a 24-hour event-time interval.
- **Slide interval: 5 minutes.** A new overlapping 24-hour window begins every 5 minutes. Spark windows are start-inclusive and end-exclusive.
- **Trigger interval: 5 minutes.** Spark attempts a new micro-batch every 5 minutes. A trigger does not guarantee strict end-to-end latency: processing time, scheduling, connection delays, and backlogs can make output later.
- **Watermark: 10 minutes.** Spark tracks the greatest event time observed and may discard data more than 10 minutes behind that progress when it can no longer update relevant state. This bounds eventual state cleanup, but very late events may be omitted, so results are not complete for arbitrarily late input.

The console sink uses **update mode**, which is supported for this aggregation and prints rows whose counts changed. Append mode would wait until watermarked windows were final; complete mode would repeatedly print every active window and query. Because each event belongs to 288 overlapping windows, console output can still be large. Invalid JSON, invalid timestamps, and queries outside the required shape are dropped.

## Tests

Tests use fixed timestamps and batch DataFrames, so they do not wait 24 hours:

```bash
source .venv/bin/activate
python verify.py
```

They check generator constraints, order-independent normalization, repeated counts, exclusion outside a selected 24-hour window, exact `[start, end)` boundaries, and malformed records.

## Known limitations

- Spark's socket source is for demonstrations: it is not fault tolerant and can lose input during restarts.
- State and checkpoints are not durable in this assignment.
- The generator accepts one Spark connection at a time and uses its current UTC clock.
- A 24-hour window sliding every 5 minutes creates 288 window memberships per event; this is intentionally literal but not economical at large scale.
- The 10-minute watermark trades bounded state for incomplete results when events arrive excessively late.

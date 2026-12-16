# Deloitte Technology Job Simulation

Telemetry normalization solution completed for the **Deloitte Australia Technology Engineering** simulation on [Forage](https://www.theforage.com/simulations/deloitte-au/technology-fz0w?reloaded=true).

## Overview

Industrial IoT telemetry arrives in two incompatible payload schemas:

- **Format 1 (`data-1.json`)**: Flat device metrics with Unix epoch millisecond timestamps and slash-delimited `location` strings (`country/city/area/factory/section`).
- **Format 2 (`data-2.json`)**: Nested `device` and `data` objects, explicit location fields, and ISO-8601 UTC timestamps (`YYYY-MM-DDTHH:MM:SS.fffZ`).

`main.py` normalizes both formats into the unified telemetry structure defined in `data-result.json` (`deviceID`, `deviceType`, `timestamp` in UTC epoch milliseconds, structured `location` object, and `data` payload).

## Repository Structure

```text
├── .github/workflows/ci.yml              # GitHub Actions CI running unittest suites
├── tests/
│   └── test_main.py                      # Schema, UTC conversion, batch, and error-handling tests
├── data-1.json                           # Sample Format 1 telemetry payload
├── data-2.json                           # Sample Format 2 telemetry payload
├── data-result.json                      # Unified target telemetry payload
├── main.py                               # Format converters, router, and built-in TestSolution suite
└── Deloitte complettion certificate.jpg  # Program completion certificate
```

## Requirements

- **Python**: 3.11+ (uses Python standard library only; zero external dependencies)

## Running Tests

From any directory (fixture paths resolve relative to `main.py`):

```bash
python main.py -v
python -m unittest discover -s tests -v
```

Both suites validate:
1. Exact schema equivalence between normalized `data-1.json` / `data-2.json` and `data-result.json`.
2. Timezone-independent UTC millisecond conversion (`Z` suffix and explicit offsets).
3. Batch list processing across mixed formats and explicit validation errors for malformed payloads.

## Completion Certificate

<img width="1072" height="796" alt="Deloitte Technology Job Simulation Completion Certificate" src="https://github.com/user-attachments/assets/afcfde10-2ec9-43d1-8aee-9609aae361ac" />

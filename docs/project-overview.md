# torch-board

A lightweight dashboard for monitoring machine-learning training in real
time.

## Purpose

`torch-board` helps you observe what happens during model optimization
while training runs on a **remote machine** and the dashboard runs on
your **local machine**.

Train a model with a chosen architecture and dataset, watch its
statistics live, spot problems such as exploding gradients, `NaN`
values, or infinities, then adjust the architecture or training setup
and repeat.

The central idea is to keep training and telemetry production close to
the remote compute, while keeping visualization and interaction on the
local machine.

## High-level architecture

                                    Remote machine
                                    Model training
                                 Telemetry collection
                                          |
                                          | HTTP
                                          |
                                          ∨
                                     Local machine
                                       Backend
                          FastAPI • Validation • Async worker
                          |                                      |
                          |                                      |
                          |                                      |
                          ∨                                      ∨
                       Database                             Live Updates
                        SQLite                               WebSockets
                                                                 |
                                                                 |
                                                                 |
                                                                 ∨
                                                             Frontend
                                                         Dashboard • Charts

### Data flow

1.  A training process runs on a remote machine.
2.  A telemetry collector extracts training information.
3.  The remote machine sends telemetry to the local backend over HTTP.
4.  The backend validates incoming data and queues it for the shared asynchronous ingestion worker.
5.  The worker batches adjacent metric requests, writes metrics and ingestion receipts in a transaction, and acknowledges HTTP requests and publishes live updates after commit.
6.  The local frontend displays the dashboard and charts.

## Telemetry collection

The project should support multiple ways of collecting training
information, ranging from lightweight integrations to richer data:

-   **stdout** - read statistics already printed by a
    training process.
-   **JSON telemetry** - send structured telemetry from the remote
    machine.
-   **Remote-produced histograms** - create histogram data on
    the remote machine, avoiding the need to transmit every underlying
    sample.

These are complementary collection paths. They should feed a common
backend pipeline so the dashboard does not need to know how each kind of
telemetry was produced.

## Technology stack

Backend: FastAPI, Uvicorn, Pydantic, async SQLAlchemy/aiosqlite | HTTP API, validation and batching

Storage: SQLite (WAL), Alembic | Durable experiments, runs, metrics and ingestion receipts

Live updates: WebSockets    | Push new data to the dashboard

Frontend: React, TypeScript, Vite, TanStack Router and TanStack Query | Dashboard

Charts: uPlot | Render training statistics

## Project scope

The primary goal is live monitoring of training statistics, not
providing a model-training framework. The user remains responsible for
defining and running the training workload; `torch-board` collects and
presents its telemetry.

## Current ingestion contract

- Protocol 0.3 and a stable message UUID are required for the envelope endpoint.
- The run-scoped metrics endpoint accepts a compact batch and an Idempotency-Key UUID.
- Both await commit and deduplicate retries using per-run, per-endpoint receipts. A status receipt records the status confirmed in the transaction, so an exact replay succeeds even after the run advances. Conflicting or unconfirmed status receipts return HTTP 409.
- Producers must await acknowledgements for all pending metric writes before sending a terminal status. Fresh metrics for completed or failed runs return HTTP 409; identical committed retries still succeed. The demo retries uncertain telemetry with the original envelope and stops without reporting completion if confirmation cannot be obtained.
- A shared worker waits up to 10 ms or collects 200 requests, and partitions metric transactions at 10,000 samples.
- WebSocket updates follow commit. Reconnecting clients fetch missed rows by increasing metric ID over HTTP.
- Startup validates mapped tables and columns before starting the worker. The health endpoint returns HTTP 503 when the worker or database schema is unavailable.
- SQLite supports concurrent reads and the single writer through WAL mode. The in-process queue and WebSocket manager require a single backend process.

See the [database migration guide](../src/board/db/alembic/README.md) for initialization and schema upgrades.

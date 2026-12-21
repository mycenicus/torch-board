# torch-board frontend

React, TypeScript and Vite dashboard using TanStack Router, TanStack Query
and uPlot.

## Local development

Initialize a fresh database and run the backend as described in the
[repository README](../../README.md#database-initialization). The Vite
development server proxies `/api` and `/ws` to the backend on port 8000.

From this directory:

```sh
npm ci
npm run dev
```

Open the URL printed by Vite (normally port 5173).

The dashboard fetches committed run history over HTTP and receives live
updates over WebSockets. After reconnecting it recovers missed metrics using
the metric ID cursor and deduplicates them. The current telemetry producers
use protocol 0.3 or the run-scoped metrics endpoint, and the backend broadcasts
only after a successful transaction. For nonfinite samples the read API
supplies a null value and an explicit nonfinite code.

## Checks

```sh
npm run test
npm run check
npm run eslint
npm run build
```

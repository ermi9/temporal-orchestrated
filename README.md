# temporal-orchestrated

The orchestrated counterpart of [eda-choreography-engine](https://github.com/ermi9/eda-choreography-engine),
built on [Temporal](https://temporal.io) to compare the two on speed and reliability.

Only who is in control differs. Both call the same
[sample services](https://github.com/ermi9/sample-services) over the same HTTP participant
contract, run the same flows with the same parallel branches, retries and undo steps, are written
in Java, and are driven by the same load script. Here a central Temporal server keeps each run's
state and a worker decides every next step; in the choreography engine, each service hands the
run on to the next one over Kafka and no part sees the whole run.

The orchestrator offers the same two calls as the engine, so the engine's benchmark script
(`benchmarks/speed`) drives either:

| Call | What it does |
|---|---|
| `POST /api/flows/{flow}/runs` | starts a run with the body as its input, answers `{"correlationId": ...}` |
| `GET /api/runs/{id}` | `RUNNING`, then `COMPLETED` or `COMPENSATED` |

## Running it

On the machine that runs the sample services (their network is `choreography_default`, or set
`SERVICES_NETWORK`), with the engine stack stopped so the two never share the machine:

```sh
mkdir -m 777 -p timings      # the worker appends its timing events here
docker compose up -d --build # the API is on port 8090
```

Then, from the engine's repository, `ENGINE=http://localhost:8090 SYSTEM=temporal
benchmarks/speed/speed.sh` runs the same cases against it.

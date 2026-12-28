# temporal-orchestrated

The orchestrated counterpart of [EDA-choreography](https://github.com/ermi9/EDA-choreography),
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

## How the server and worker are set up

I want the comparison to be with Temporal set up reasonably, not with its development defaults. My
first version ran on those, and three settings have changed since:

| Setting | First version | Now | Why |
|---|---|---|---|
| History shards | 4, the image's fallback | 512 | What Temporal suggests for a [small production cluster](https://temporal.io/blog/scaling-temporal-the-basics) |
| Pollers | five of each kind, fixed | they follow the load | What Temporal [recommends](https://docs.temporal.io/develop/worker-performance) for most workers |
| Eager activities | refused by the server | allowed | The Java SDK asks for them, but a self-hosted server says no unless told otherwise |

The server also moved from the `auto-setup` image, which is deprecated, to the plain server image, at
the same version. The first setup can still be run, to see what the changes do:

```sh
docker compose down -v       # the number of shards is fixed once the database exists
HISTORY_SHARDS=4 SERVER_SETTINGS=server-defaults POLLERS=fixed docker compose up -d --build
```

What they change is in the engine's
[benchmark results](https://github.com/ermi9/EDA-choreography/blob/main/benchmarks/results/2026-12-28-rounds.md).
It is still one server, one worker and one database on one machine. If you run Temporal and see
something I should set differently, please open an issue.

## Running it

On the machine that runs the sample services (their network is `choreography_default`, or set
`SERVICES_NETWORK`), with the engine stack stopped so the two never share the machine:

```sh
mkdir -m 777 -p timings      # the worker appends its timing events here
docker compose up -d --build # the API is on port 8090
```

Then, from the engine's repository, `ENGINE=http://localhost:8090 SYSTEM=temporal
benchmarks/speed/speed.sh` runs the same cases against it.

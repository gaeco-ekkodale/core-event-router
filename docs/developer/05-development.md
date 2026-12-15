# Development

## Running locally

Next to a running gaeco platform (network `gaeco-local`), from `_docker/`:

```sh
cp .env.example .env
docker compose -f docker-compose.yml -f docker-compose.override.yml up -d --build
```

`.env.example` holds the dev secret of the client `core-event-router` from the platform's realm
export. The override builds from source and publishes the ports on `127.0.0.1` only: Postgres `5462`,
server `5260`, plugin `5261`. The server build reads a NuGet config with access to the `Gaeco.*`
packages as the build secret `nugetconfig` (path in `docker-compose.override.yml`). The plugin
appears in the PluginHost under "Event Router" as soon as the AppOrchestrator sees the container.

The plugin without the shell: `npm run dev` in `Client/` with a `.env` from `Client/.env.example`.
It logs in to Keycloak by itself, with a public client of its own (see
[Keycloak clients per app](https://github.com/gaeco-ekkodale/gaeco/blob/main/docs/developer/keycloak/own-keycloak-client.md)),
and needs a running router at `VITE_API_URL`.

## Tests

`dotnet test Gaeco.EventRouter.slnx` checks the rules in memory and the contract
(`Packages/Contracts.Tests`, which also writes the JSON Schemas to `docs/developer/schemas/`;
`Server/ServiceContracts.Tests` writes those of the service topics). `npm test` in `Client/` tests the
progress board.

| Variable | Effect |
|---|---|
| `EVENTROUTER_TEST_POSTGRES` | connection string of a user that may create databases: also runs the tests against Postgres, each in its own database, among them a batch of 50,000 events and its full replay (`--filter Category=Throughput`), which print how long staging, checking, applying, sending and saving take |
| `EVENTROUTER_TEST_LARGE=1` | the same with 230,000 events; `MemoryTests` (`--filter Category=Memory`) measures memory ([architecture](07-memory.md)); the GC settings are the test process's |
| `EVENTROUTER_TEST_READERS=<n>` | in both, `n` use cases may read everything, so every state goes out `n` times |
| `EVENTROUTER_TEST_GCDUMP=<folder>` | writes heap dumps (`dotnet-gcdump`; with `EVENTROUTER_TEST_DUMP=full` full dumps through `dotnet-dump`) |
| `EVENTROUTER_API_SAMPLES=<folder>` | the debug API tests write every answer as JSON there, named after the client type in `Client/src/api.ts` it can be checked against |

`SendBeforeSaveTests` and `SaveTests` play through failures while sending and saving,
`RightsFanoutTests` and `UseCaseDeletionTests` failures in the middle of a distribution and a deletion;
the test sender imitates Kafka transactions (aborted ones are seen by no reader). `KafkaTests` run
against a real broker (Testcontainers, `apache/kafka:3.7.2`, skipped without Docker): inboxes with
`read_committed` and corrected settings, compacted state topics with CloudEvents headers on
tombstones too, and the transactions of the state producer. The debug API is tested over HTTP
(`DebugApiTests`, with a test login, without Kafka).

The NUKE build, as the pipelines run it: `./build.ps1 <Target>` (targets from the package
`Gaeco.Pipelines.Build`).

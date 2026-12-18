<div align="center">
  <img src="https://raw.githubusercontent.com/gaeco-ekkodale/.github/main/assets/gaeco_logo_horizontal_color.png" width="200" alt="gaeco logo">

  # core-event-router

  <em>Checks the graph claims of every module and sends each use case the part of the graph it may read.</em>

  [![License](https://img.shields.io/badge/license-fair--code-blue.svg)](LICENSE.md)
  [![Version](https://img.shields.io/github/v/release/gaeco-ekkodale/core-event-router)](../../releases)

  [gaeco-ekkodale Organization](https://github.com/gaeco-ekkodale) · [All Repos](https://github.com/orgs/gaeco-ekkodale/repositories)
</div>

---

gaeco (Graphs for Architecture, Engineering, Construction, Operations) is an event-driven microservice platform for BIM data management. It translates external building-industry standards (IFC, IBPDI, Brick Schema, ASHRAE 223 and others) into a shared, versioned classification and relationship model (Guideline + Ontology) and exposes consistent, graph-based building data (Instance) across use cases and departments — without forcing every consumer onto one rigid schema. Built for organizations managing building/portfolio data across disconnected departmental systems (construction, facilities management, leasing, accounting) that need automatic, reliable data propagation instead of manual, error-prone hand-offs.

> This project is licensed under the [Source Available](LICENSE.md). Source code is viewable and usable; commercial use is restricted.

# Event Router

The gate between the modules and the gaeco graph. Every module writes what its sources and users say
into its own Kafka inbox. The router checks each change against the rights of the use case it comes
through and against the guidelines and ontologies, applies it to **one** graph shared by all use
cases (a version per node, changes merged like git, conflicts kept open), and sends every use case
the part of the graph it may read on its state topic `ekkodale.gaeco.graph.public.<useCaseId>.current`.
It is the only writer of these topics. Its debug plugin shows batches, rejections, conflicts and a
map of all topics.

It runs as part of the gaeco platform; start the platform as described in the
[quick start](https://github.com/gaeco-ekkodale/gaeco).

**Writing a module?** Start with the [event contract](docs/developer/06-contract.md): topics, headers, keys,
batches and reading rules, for any Kafka client in any language. All topics as AsyncAPI 3.0 in
[docs/developer/asyncapi.yaml](docs/developer/asyncapi.yaml), the JSON Schemas of every body in
[docs/developer/schemas/](docs/developer/schemas/). The NuGet packages `Gaeco.Graph.Contracts`
([README](Packages/Contracts/README.md)) and `Gaeco.Graph.Projection`
([README](Packages/Projection/README.md)) implement it for .NET.

| Part | What |
|---|---|
| `Server/Api` | The router (.NET 10, PostgreSQL, Kafka) and its debug API |
| `Client` | The debug plugin (React, Module Federation) |
| `Packages/Contracts`, `Packages/Projection` | The NuGet packages |
| `docs/` | User guide of the debug plugin; developer docs: architecture, contract, AsyncAPI, JSON Schemas |
| `_docker/` | The package for the AppOrchestrator: `manifest.yaml`, `docker-compose.yml`, `.env.schema*.yaml` |
| `build/`, `_pipeline/` | The CI build; not part of the public repository |

## Develop locally

Next to a running gaeco platform, from `_docker/`:

```sh
cp .env.example .env
docker compose -f docker-compose.yml -f docker-compose.override.yml up -d --build
```

The server image restores the `Gaeco.*` packages with the build secret `nugetconfig`
(`_docker/nuget.config`): copy `_docker/nuget.config.example` to
`_docker/nuget.config` and add a GitHub token with `read:packages`.

Ports on `127.0.0.1`: server `5260`, plugin `5261`, Postgres `5462`. Tests: `dotnet test
Gaeco.EventRouter.slnx` (the Postgres and Kafka tests need `EVENTROUTER_TEST_POSTGRES` and Docker);
details in [docs/developer/05-development.md](docs/developer/05-development.md).

## Documentation

- [docs/user/](docs/user/README.md): the debug plugin
- [docs/developer/](docs/developer/README.md): how the router checks, applies, merges, distributes and
  saves; interfaces, configuration, development
- [docs/developer/06-contract.md](docs/developer/06-contract.md): the event contract for module developers
- The platform: [user guide](https://github.com/gaeco-ekkodale/gaeco/tree/main/docs/user),
  [writing an app](https://github.com/gaeco-ekkodale/gaeco/tree/main/docs/developer/modules)

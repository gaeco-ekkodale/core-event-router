# Event Router: developer documentation

The event router is the gate between the modules and the gaeco graph: it checks what every module
writes into its Kafka inbox, applies it to one graph shared by all use cases, and sends every use case
the part of the graph it may read on its state topic. Module developers start with the
[event contract](06-contract.md).

- [Architecture](01-architecture.md): who sends, batches and single changes, what is checked, rights changes, deleted use cases, saving and retrying
- [Interfaces](02-interfaces.md): topics, who gets what, the debug API and its map data, the progress hub
- [Data model](03-data-model.md): the graph (provenance, existence, deleting, merging, conflicts), the database
- [Configuration](04-configuration.md): package variables, router settings, labels
- [Development](05-development.md): running locally, tests
- [Event contract](06-contract.md): topics, headers, keys, batches and reading rules for any Kafka client
- [Memory](07-memory.md): what the router holds, runtime settings, measurements
- [asyncapi.yaml](asyncapi.yaml): all topics as AsyncAPI 3.0
- [schemas/](schemas/): the JSON Schemas of every body

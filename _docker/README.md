# Event Router

The Event Router checks the graph claims every module writes into its inbox and sends each use case the part of the graph it may read. Its debug plugin shows what the router decided; it needs the client role `admin` of `core-event-router`.

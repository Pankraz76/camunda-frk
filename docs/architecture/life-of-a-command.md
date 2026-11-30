# Life of a command

This page follows one command, "create a process instance" sent to the REST API, from the HTTP
request to the moment the new instance shows up in a search result. It names the class that does
the work at each hop, so you can set a breakpoint, find the right test, or see which layer a change
belongs in.

It complements [the architecture overview](overview.md), which describes the modules and the
CQRS split between the write and the read path. For how-to guides on adding records, processors
or REST endpoints, see `docs/zeebe/developer_handbook.md`.

Other commands (complete a job, publish a message, cancel an instance) take the same route; only
the controller method, the service method, the broker request and the engine processor differ.

## Overview

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant R as ProcessInstanceController<br/>(zeebe/gateway-rest)
  participant S as ProcessInstanceServices<br/>(service)
  participant BC as BrokerClient<br/>(zeebe/broker-client)
  participant H as CommandApiRequestHandler<br/>(zeebe/broker)
  participant L as Log (Raft)<br/>(zeebe/logstreams, zeebe/atomix)
  participant P as ProcessingStateMachine<br/>(zeebe/stream-platform)
  participant E as Engine + processors<br/>(zeebe/engine)
  participant X as ExporterDirector + CamundaExporter
  participant DB as Secondary storage<br/>(ES/OS or RDBMS)

  C->>R: POST /v2/process-instances
  R->>S: createProcessInstance(request, authentication)
  S->>BC: BrokerCreateProcessInstanceRequest
  BC->>H: command to the partition leader
  H->>L: append command (LogStreamWriter.tryWrite)
  L-->>P: read command (uncommitted reader)
  P->>E: process(command)
  E-->>P: follow-up events, commands, response
  P->>L: append follow-up records
  L-->>P: records committed
  P-->>BC: send response (side effect)
  BC-->>S: ProcessInstanceCreationRecord
  S-->>R: CompletableFuture completes
  R-->>C: 200 OK with processInstanceKey
  L-->>X: read committed records
  X->>DB: bulk write (flush)
  C->>R: POST /v2/process-instances/search
  R->>S: search(query, authentication)
  S->>DB: ProcessInstanceSearchClient.searchProcessInstances
```

## Step by step

### 1. REST gateway

`ProcessInstanceController#createProcessInstance` in `zeebe/gateway-rest` handles
`POST /v2/process-instances`. It:

- maps the generated request type to a `ProcessInstanceCreateRequest` with
  `ProcessInstanceMapper` (`gateways/gateway-mapping-http`). Validation problems are returned as
  an RFC 9457 problem response without reaching the service layer;
- picks the `ProcessInstanceServices` for the physical tenant from the `ServiceRegistry`;
- calls the service through `RequestExecutor`, which turns the returned `CompletableFuture` into a
  Spring `DeferredResult`, so no request thread waits for the engine.

### 2. Service layer

`ProcessInstanceServices#createProcessInstance` in `service/` builds a
`BrokerCreateProcessInstanceRequest` (`zeebe/gateway`) and chooses a partition strategy:

- by default, `sendWithPerProcessRoundRobin` spreads new instances of a process across partitions
  through a `RequestRetryHandler` kept per process definition;
- when a business ID is set, the request goes through `sendRequestWithRetryPartitions`.

`RequestRetryHandler` retries on another partition only for errors such as connection failures or
resource exhaustion, never on timeouts. Before sending, `ApiServices` applies the caller's
authentication to the broker request, so the engine can check authorizations.

With `awaitCompletion`, the service sends a `BrokerCreateProcessInstanceWithResultRequest`
instead and the response arrives only when the instance completes.

### 3. Broker client

`BrokerClientImpl#sendRequest` (`zeebe/broker-client`) hands the request to
`BrokerRequestManager`, which resolves the partition leader from the cluster topology and sends
the command over the Atomix messaging transport. A `PARTITION_LEADER_MISMATCH` error, for example
during a leader change, is retried.

### 4. Broker command API

On the leader, `CommandApiRequestHandler` (`zeebe/broker/.../transport/commandapi`) decodes the
command and appends it to the partition's log with `LogStreamWriter#tryWrite`. If the write is
refused, for example because the request limit (backpressure) is exhausted, the client gets an
error response right away. Otherwise
the handler sends nothing yet: the response comes from the engine later (step 6).

### 5. Stream processing

Each partition runs one `StreamProcessor` (`zeebe/stream-platform`). Its
`ProcessingStateMachine` loops through `tryToReadNextRecord`, `processCommand`, `writeRecords`,
`updateState` and `executeSideEffects` (see the diagram in the class's Javadoc).

The processing reader is created with `LogStream#newUncommittedLogStreamReader`, so the engine
can process a command before Raft has committed it. That is safe because nothing leaves the
partition until the records are committed (step 6).

`Engine#process` (`zeebe/engine`) looks up the processor for the record's value type and intent
in a `RecordProcessorMap`. For `PROCESS_INSTANCE_CREATION` with intent `CREATE`,
`BpmnProcessors` registers `ProcessInstanceCreationCreateProcessor`, which:

1. finds the deployed process, checks the caller's authorization, and validates the command;
   on failure it appends a rejection and writes a rejected response;
2. generates the process instance key and stores the variables;
3. appends an `ACTIVATE_ELEMENT` command for the process (or activates the start instructions);
4. appends a `CREATED` event with `stateWriter.appendFollowUpEvent`, which also applies the event
   to the RocksDB state through the `EventApplier`;
5. writes the accepted response with `responseWriter.writeAcceptedResponseOnCommand`.

The `ACTIVATE_ELEMENT` command is handled by `BpmnStreamProcessor`, which walks the BPMN model:
`ELEMENT_ACTIVATING`, `ELEMENT_ACTIVATED`, then the start event, and so on. Follow-up commands
like this one are usually processed in the same batch as the original command
(`ProcessingStateMachine#batchProcessing`, bounded by `maxCommandsInBatch`); whatever does not fit
is written to the log and processed in a later iteration.

### 6. Commit and response

`writeRecords` appends all follow-up records of the processed batch to the log, and
`updateState` commits the RocksDB transaction. The response and any post-commit tasks are handed
to `SideEffectRunner`, which runs them only once the log position of the written records is
committed by Raft. A client therefore never sees a key for a record that could still be lost in
a failover.

The response travels back through the broker client to the service, the `CompletableFuture`
completes, and `ResponseMapper#toCreateProcessInstanceResponse` builds the HTTP body.

### 7. Export

`ExporterDirector` (`zeebe/broker/.../exporter/stream`) reads the log with
`LogStream#newLogStreamReader`, which only returns committed records, and passes each one to every
configured exporter. For the Camunda Exporter (`zeebe/exporters/camunda-exporter`):

- `CamundaExporter#export` adds the record to an `ExporterBatchWriter`;
- the batch writer asks every registered `ExportHandler` whether it handles the record. For the
  process instance itself, `ListViewProcessInstanceFromProcessInstanceHandler` reacts to
  `PROCESS_INSTANCE` records of the process element and updates the list-view entity
  (`ListViewTemplate` in `webapps-schema`). Other handlers build flow node instances,
  variables, and so on;
- the batch is flushed when it reaches the configured bulk size or memory limit, or when the
  bulk delay has passed. After a successful flush the exporter acknowledges its position with
  `updateLastExportedRecordPosition`, which lets the broker compact the log.

The RDBMS exporter (`zeebe/exporters/rdbms-exporter`) follows the same pattern and writes
through `db/rdbms`.

### 8. Read

`POST /v2/process-instances/search` calls `ProcessInstanceServices#search`, which applies the
caller's security context and queries `ProcessInstanceSearchClient` (`search/`). Depending on
the configured secondary storage, the query is answered by a document-based reader for
Elasticsearch or OpenSearch (`ProcessInstanceDocumentReader`) or by `ProcessInstanceDbReader` for
RDBMS. The broker is not involved.

## Consequences worth knowing

- **Reads are eventually consistent.** A `200 OK` from step 6 means the instance exists in the
  engine, not that it is searchable. It becomes visible after the export flush in step 7. Tests
  and clients that create and then search must wait for the data, not assume it is there.
- **Rejections are records too.** A rejected command is written to the log and exported like any
  other record; the client gets the rejection type and reason as an error response.
- **The engine is single-threaded per partition.** All commands of a partition are processed in
  log order by one `ProcessingStateMachine`. Keep processors fast and free of blocking I/O;
  anything external runs as a post-commit task or through exporters.
- **Replay rebuilds state from events.** After a restart, the engine replays events and applies
  them with the `EventApplier`s; processors are not run again. Changing how an event is applied
  therefore changes how existing logs replay (see `docs/zeebe/event-applier-golden-files.md`).

## Where to change what

|                 You want to…                 |                            Start here                            |
|----------------------------------------------|------------------------------------------------------------------|
| Change the REST request or response shape    | `zeebe/gateway-rest` controller, `gateways/gateway-mapping-http` |
| Change validation before the engine          | `ProcessInstanceMapper` and the request validators it uses       |
| Change how requests are routed to partitions | `ProcessInstanceServices`, `RequestRetryHandler`                 |
| Change what the engine does with a command   | the processor registered in `BpmnProcessors` (or its owner)      |
| Change how state is updated from an event    | the matching `EventApplier` in `zeebe/engine/.../state/appliers` |
| Change what Operate or the search API shows  | the Camunda Exporter handler and `webapps-schema` template       |
| Change how a search query is executed        | `search/` (ES/OS) or `db/rdbms` (RDBMS)                          |

## Tests for each hop

|      Hop       |                                                                           Test                                                                           |
|----------------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| REST mapping   | `zeebe/gateway-rest/src/test/.../controller/ProcessInstanceControllerTest.java`                                                                          |
| Service        | `service/src/test/java/io/camunda/service/ProcessInstanceServiceTest.java`                                                                               |
| Engine         | `zeebe/engine/src/test/.../processing/processinstance/CreateProcessInstanceTest.java` (uses `EngineRule`)                                                |
| Export handler | `zeebe/exporters/camunda-exporter/src/test/.../handlers/ListViewProcessInstanceFromProcessInstanceHandlerTest.java`                                      |
| End to end     | `qa/acceptance-tests/src/test/java/io/camunda/it/client/ProcessInstanceCreateIT.java` (`@MultiDbTest`, can run against each supported secondary storage) |

To run one of them, use the commands from the `maven-run-build` skill
(`.agents/skills/maven-run-build/SKILL.md`), for example:

```shell
./mvnw verify -pl zeebe/engine -Dtest=CreateProcessInstanceTest -DskipTests=false -DskipITs -Dquickly
```

## Glossary

- **Command**: a request to change state (intent such as `CREATE`). Written by a client or by the
  engine itself.
- **Event**: a fact that state changed (intent such as `CREATED`). Applied to state by an
  `EventApplier`, both during processing and during replay.
- **Rejection**: the record written when a command cannot be applied.
- **Follow-up record**: a command or event that a processor appends while handling a command.
- **Partition**: one Raft-replicated log with its own state and stream processor.
- **Position**: a record's offset in a partition's log. Commit, export and compaction are tracked
  by position.
- **Side effect**: work that must only happen after commit, such as sending a response.
- **Secondary storage**: Elasticsearch, OpenSearch or a relational database that serves the read
  path.


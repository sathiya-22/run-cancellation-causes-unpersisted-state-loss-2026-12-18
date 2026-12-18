# RunSafe Checkpointer & Graceful Cancellation Daemon

## The Real Problem
In complex agentic graph execution engines (like LangGraph, custom event loops, or stateful multi-agent orchestrators), abrupt cancellation (SIGINT, container eviction, or user-requested halts) interrupts execution mid-stream. Because state transitions are typically flushed only at node boundaries or explicit commit points, pending in-flight state—such as partial tool outputs, streaming reasoning steps, or uncommitted scratchpads—is lost in memory. 

This causes two severe issues for developers:
1. **Unreproducible Failures**: The debugging trail vanishes right when the agent hit an anomaly requiring cancellation.
2. **Resumption Failure**: Resuming from the last checkpoint repeats costly work or fails because critical delta states were dropped.

## Why This Project Shape?
We built a **Go service daemon with a local SQLite-backed Write-Ahead Log (WAL) and interceptor middleware**. 
- **Go** was chosen for its deterministic concurrency primitives (`context.Context`, channels, signal handlers), low memory footprint, and robust IPC/HTTP server capabilities.
- **SQLite with WAL mode** provides ACID guarantees with zero configuration, allowing high-frequency streaming state snapshots without locking read paths.
- **Zero-API-Key Fixtures**: The daemon includes a test harness that simulates an asynchronous agent graph emitting streaming state updates, receiving an abrupt SIGINT, and executing a zero-loss drain-and-persist sequence.

## Setup and Usage Instructions (Zero API Keys Required)

### Prerequisites
- Go 1.21 or higher installed.

### Build & Run the Prototype
1. Clone or copy the project files into a directory.
2. Initialize and run the simulation test suite:
   ```bash
   go test -v ./...
   ```
3. Run the live demonstration server which simulates incoming graph execution and handles graceful cancellation:
   ```bash
   go run main.go
   ```
   You will see output demonstrating how in-flight state is intercepted, buffered, and safely flushed to disk upon an interrupt signal.

## Optional Real-LLM Adapter
This infrastructure is purely focused on state-machine reliability and orchestration interception. It handles raw JSON payloads representing agent state vectors, memory deltas, and tool outputs. Therefore, it requires **zero LLM API keys** by design. If you wish to plug real agent traces into it, simply POST JSON payloads matching the schema in `fixtures/agent_state.json` to the `/checkpoint` endpoint.

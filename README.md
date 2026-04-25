# Raft Consensus Protocol

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/release/python-3120/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-00a393.svg)](https://fastapi.tiangolo.com)
[![Kubernetes](https://img.shields.io/badge/kubernetes-statefulset-326ce5.svg)](https://kubernetes.io/)

A production-ready, pure-Python implementation of the [Raft Consensus Algorithm](https://raft.github.io/), serving a distributed JSON key-value store. 

This project is built using **Clean Architecture** principles and fully embraces modern Python features (`asyncio`, `Pydantic v2`, and strict typing). It includes a smart client that gracefully handles leader redirection and dynamic Kubernetes configurations that support an arbitrary `N` number of pods out of the box.

---

## 🏗 Architecture

The codebase strictly adheres to **Clean Architecture** to ensure that the complex consensus logic remains fully decoupled from network I/O and disk persistence:

1. **Domain (`src/domain/`)**: Pure Raft logic (`RaftCore`). Manages state transitions, log term/index validations, and RPC payloads. Contains zero I/O code.
2. **Infrastructure (`src/infrastructure/`)**: Concrete implementations for the Domain Interfaces. Features an atomic JSON `LogRepository`, an in-memory `StateMachine` with JSON flushing, and an `httpx`-backed `PeerClient`.
3. **Application (`src/application/`)**: The `RaftNode` orchestrator. It uses `asyncio.Lock` and `asyncio.Event` to coordinate the election timer, leader heartbeats, and state machine apply loops.
4. **API (`src/api/`)**: `FastAPI` routes that handle incoming HTTP requests (`/raft/*` for node-to-node RPCs, `/data/*` for client interactions) and dependency injection.

---

## 🚀 Deployment (Kubernetes)

The cluster is deployed as a Kubernetes **StatefulSet** (`deploy/k8s/raft-all.yaml`). 

### The "Dynamic N Pods" Feature
Instead of hardcoding a 3-node ConfigMap, the StatefulSet uses a clever **initContainer**. This container executes a bash script that reads the pod's ordinal hostname (e.g., `raft-0`) and the `REPLICAS` environment variable. It then dynamically generates the cluster topology and peers array on the fly. You can seamlessly scale the `replicas` field in the manifest to `5` or `7` pods, and the cluster will configure itself automatically.

### Spin it up in one move (via `kind`)

Assuming you have Docker and [kind](https://kind.sigs.k8s.io/) installed:

```bash
# 1. Spin up a local Kubernetes cluster
kind create cluster --name raft-cluster

# 2. Build the Docker image locally
docker build -t raftproject:latest -f deploy/Dockerfile .

# 3. Sideload the image into the kind cluster
kind load docker-image raftproject:latest --name raft-cluster

# 4. Deploy the dynamic N-pod StatefulSet and Services
kubectl apply -f deploy/k8s/raft-all.yaml
```

Watch the pods initialize and establish quorum:
```bash
kubectl get pods -w
```

---

## 🧪 Testing the Cluster

The project includes a **Smart Client** (`src/client.py`) that transparently follows HTTP `307 Temporary Redirect` responses. If the client queries a Follower, the Follower instantly redirects the client to the currently elected Leader.

The easiest way to test the cluster is to execute the client directly from within one of the running pods:

```bash
# Execute the smart client script inside the raft-0 pod
kubectl exec -it raft-0 -- python src/client.py
```

**Expected Output:**
```
greeting = hello
```
*(The client writes `"hello"` to the `greeting` key. The Leader replicates this entry to all followers. Once a majority persists it, the client reads the value back).*

---

## 🛠 Local Development & Unit Tests

If you want to modify the codebase or run the comprehensive unit/integration test suite locally without Kubernetes:

1. Create a virtual environment and install dependencies:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -e ".[dev]"
   ```

2. Run the `pytest` suite:
   ```bash
   pytest -v
   ```
   *The test suite covers pure logic validations, log matching properties, concurrent event loop handling, and FastAPI integration tests.*

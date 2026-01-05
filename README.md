# Lamport Clock Replicated Key–Value Store (Python)

This project is a starter kit that implements a **minimal distributed key–value store** using **Lamport logical clocks** for ordering events and **replication** between nodes.  
The implementation uses **only the Python standard library** and communicates over **HTTP (JSON)**.

The system demonstrates basic concepts of distributed systems:
- logical clocks (Lamport clocks),
- replication,
- eventual consistency,
- last-writer-wins (LWW) conflict resolution.

---

## Project Structure

```
.
├── node.py     # Node server: Lamport clock, replication, conflict resolution
├── client.py   # CLI client to interact with nodes (PUT / GET / STATUS)
├── README.md
```

### File Descriptions

- **node.py**
  - Runs an HTTP server representing a node (A, B, or C).
  - Maintains:
    - a local Lamport clock,
    - a key–value store,
    - replication logic to peer nodes.
  - Resolves conflicts using **Last-Writer-Wins (LWW)** based on Lamport timestamps.

- **client.py**
  - Simple command-line client.
  - Sends HTTP requests to nodes:
    - `PUT` — write a value,
    - `GET` — read a value,
    - `STATUS` — inspect node state (clock + stored data).

---

## Network & Ports

Each node runs on its **own EC2 instance** and listens on a separate port.

⚠️ **Important**:  
The EC2 **Security Group** must allow **inbound TCP traffic** on node ports (e.g. `8000`, `8001`, `8002`) **from peer nodes**.

Example ports:
- Node A → `8000`
- Node B → `8001`
- Node C → `8002`

---

## Running on EC2

Each node must be started **in its own terminal / EC2 instance**.

### Node A
```bash
python3 node.py --id A --port 8000 --peers http://<B_IP>:8001,http://<C_IP>:8002
```

### Node B
```bash
python3 node.py --id B --port 8001 --peers http://<A_IP>:8000,http://<C_IP>:8002
```

### Node C
```bash
python3 node.py --id C --port 8002 --peers http://<A_IP>:8000,http://<B_IP>:8001
```

Replace `<A_IP>`, `<B_IP>`, `<C_IP>` with the actual IP addresses of your EC2 instances.

---

## Using the Client

Run the client from any machine that has network access to the nodes.

### Write values (PUT)
```bash
python3 client.py --node http://<A_IP>:8000 put x 1
python3 client.py --node http://<B_IP>:8001 put x 2
```

### Read value (GET)
```bash
python3 client.py --node http://<C_IP>:8002 get x
```

### Check node status
```bash
python3 client.py --node http://<C_IP>:8002 status
```

The `status` command shows:
- current Lamport clock,
- stored key–value pairs,
- timestamps and origin node IDs.

---

## Required Experiment Ideas

### 1. Delay / Reordering
Add an artificial delay inside `replicate_to_peers()`:
```python
time.sleep(2)
```
Observe message reordering while Lamport clocks preserve causality.

### 2. Concurrent Writes
Send concurrent updates:
```text
PUT x 1 → node A
PUT x 2 → node B
```
Conflicts are resolved using Lamport timestamps and node ID tie-breaking.

### 3. Temporary Outage
1. Stop node B.
2. Perform updates on node A.
3. Restart node B.

Observe eventual convergence of node states.

---

## Conflict Resolution

- Strategy: **Last-Writer-Wins (LWW)**
- Ordering rules:
  1. Higher Lamport timestamp wins
  2. If timestamps are equal → lexicographically larger **origin node ID** wins

This ensures deterministic conflict resolution.

---

# Simple Python Cluster

This is a lightweight, cross-platform cluster lib for simple “embarrassingly parallel” tasks, built entirely with Python’s standard library (`multiprocessing`).  

## Quick Start

**Install**

```bash
cd cluster
pip install .
```

**Master Node:**

```python
from cluster import MasterNode
master = MasterNode(HOST='0.0.0.0', PORT=5000, AUTHKEY='secret')
master.start_master_server()
```

**Worker Node:**

```python
from cluster import WorkerNode
worker = WorkerNode('master_host', 5000, 'secret', nprocs=4)
worker.join_cluster()
```

## Define Tasks

1. **Load environment** (functions & dependencies):
```python
master.load_envir("f = lambda x: x * 2", from_file=False)
```

2. **Register target function**:
```python
master.register_target_function("f")
```

3. **Load arguments** (must be unique):
```python
master.load_args(range(10))
```

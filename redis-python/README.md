# Redis Python Client
Compatible with `redis-cli`.

## Commands
Supports most Redis commands including: `PING`, `ECHO`, `GET`, `SET`, `INCR`, `TYPE`, `LPUSH`, `RPUSH`, `LLEN`, `LRANGE`, `LPOP`, `BLPOP`, `DISCARD`, `ZADD`, `ZRANGE`, `ZRANK`, `ZREM`, `ZCARD`, `ZSCORE`, `XADD`, `XREAD`, `XRANGE`.

Codecrafters: https://app.codecrafters.io/courses/redis/overview

## Redis Architectures
The key difference between **Redis HA**, **Redis Sentinel**, and **Redis Cluster** lies in their primary focus: **High Availability vs. Scalability and Sharding**.

Here is a breakdown of the three architectures:

---

## 🛡️ Redis HA (High Availability) via Sentinel

This is the primary way to achieve High Availability (HA) for a single, non-sharded Redis dataset.

| Feature | Description |
| :--- | :--- |
| **Primary Goal** | **High Availability (HA)** and automatic failover for a single master. |
| **Architecture** | A single **Master** instance with one or more **Replica** (Slave) instances, monitored by a cluster of **Sentinel** processes. |
| **Data Distribution** | **No Sharding**. All data resides on the single Master. Replicas hold a full copy of the data. |
| **Failover** | **Automatic**. Sentinels monitor the Master and elect a new Replica as the Master if the original fails, then reconfigure the other Replicas. |
| **Scaling** | Primarily **Vertical Scaling** (bigger machine) and **Read Scaling** (reads can be distributed to Replicas). **No Write Scaling** as all writes go to the single Master. |
| **Best For** | Smaller to medium datasets that can fit on a single server, where High Availability and reliability are critical. |

---

## 📈 Redis Cluster

This is the solution for scaling a Redis dataset beyond the capacity of a single server, while also providing high availability.

| Feature | Description |
| :--- | :--- |
| **Primary Goal** | **Horizontal Scalability (Sharding)** and High Availability. |
| **Architecture** | Multiple **Master** nodes, each responsible for a subset of the data (a **shard**), with one or more **Replica** nodes for each Master. |
| **Data Distribution** | **Automatic Sharding**. Data is split across all Master nodes using **Hash Slots** (16,384 slots), allowing the total data size to be much larger than a single server's RAM. |
| **Failover** | **Automatic**. Cluster nodes use a **Gossip Protocol** to monitor each other and promote a Replica to Master if its corresponding Master fails. |
| **Scaling** | **Horizontal Scaling** for both **Reads** and **Writes** by adding more Master nodes to the cluster. |
| **Best For** | Large datasets (gigabytes to terabytes) and high-throughput applications that have outgrown a single Redis instance. |

---

### Key Comparison

| Criterion | Redis HA (Sentinel) | Redis Cluster |
| :--- | :--- | :--- |
| **Sharding/Data Size** | No Sharding; limited by single-server RAM. | **Automatic Sharding**; data distributed across many servers. |
| **Write Scaling** | No (writes only to a single Master). | **Yes** (writes distributed across all Master nodes). |
| **Client Complexity** | Client needs to connect to Sentinel for **Master Discovery**. | Client must be **Cluster-Aware** to know which node holds the data for a key. |
| **Multi-Key Ops** | **Yes** (all data on one server). | **No**, unless keys belong to the same **Hash Slot**. |
| **Minimum Nodes** | 3 Sentinel processes + Master/Replica (e.g., 3 total nodes). | Minimum 3 Master nodes (and often 3 Replicas for HA, 6 total nodes). |

In short: use **Sentinel** if your data fits on one machine but you need failover; use **Cluster** if your data is too large or your write traffic is too high for one machine.

Source: https://architecturenotes.co/p/redis


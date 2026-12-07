# relaykit

A lightweight topic-based pub/sub message broker in Go. It speaks a small length-prefixed binary protocol over **TCP** and tracks client liveness with **UDP** heartbeats. Each connection gets one reader and one writer goroutine, and a slow subscriber is cut off instead of stalling everyone else.

```
            TCP :7400  (SUB / UNSUB / PUB / MSG / PING / PONG / ERR)
 publishers ───────────────►┌──────────────────────────────┐
                            │ server: reader goroutine/conn │
                            │   └─► broker (RWMutex topic   │──► per-subscriber bounded queue
                            │        map, non-blocking fan-  │        └─► writer goroutine/conn
                            │        out, slow-consumer      │             (batched bufio, flush
                            │        eviction)               │              when queue drains)
                            └──────────────────────────────┘
 clients ── UDP :7401 "HB <id>" ──► presence tracker (TTL expiry) ──► "ACK <alive>"
 ops ────── HTTP :7402 /metrics (Prometheus text), /healthz
```

## Why it's built this way

| Decision | Reason |
|---|---|
| Length-prefixed binary frames | No delimiter scanning. The 1 MiB frame cap and 255-byte topic cap stop memory-exhaustion attacks. |
| One writer goroutine per connection, writes batched in `bufio`, flushed only when the queue empties | Bursts become fewer syscalls, so throughput holds up under fan-out. |
| Bounded per-subscriber queues, **non-blocking** publish, evict a subscriber whose queue is full | One slow reader can never block publishers or other subscribers (head-of-line isolation). |
| Frame encoded **once** per publish and shared across subscribers | Fan-out costs a channel send, not N re-encodings. |
| UDP heartbeats for presence | A lost heartbeat is harmless, and liveness traffic stays off the ordered TCP stream. |
| Reader drains the writer before closing | Clients actually receive the `ERR` frame explaining why they were disconnected. |
| Graceful shutdown on SIGTERM | Stops accepting, closes connections, waits for handlers. |

## Results

Measured with `relaybench` on a **2-vCPU** Linux VM, with the server and the load generator **sharing the same 2 cores**. Payload 256 B, 2 publishers, 8 subscribers (8× fan-out), 8 s per run, paced in 1 ms batches:

| Offered rate | Delivered | p50 | p95 | p99 | Dropped |
|---|---|---|---|---|---|
| 75k msg/s | 74,955 msg/s (19 MB/s) | 0.15 ms | 0.31 ms | 0.48 ms | 0 |
| 302k msg/s | 302,220 msg/s (77 MB/s) | 0.27 ms | 0.59 ms | 1.05 ms | 0 |
| 586k msg/s | 586,360 msg/s (150 MB/s) | 0.40 ms | 1.00 ms | 2.32 ms | 0 |
| 1.19M msg/s | **1,193,360 msg/s (306 MB/s)** | 0.71 ms | 2.61 ms | 5.03 ms | 0 |
| 1.81M msg/s (saturation) | 1,806,880 msg/s (463 MB/s) | 3.14 ms | 10.98 ms | 19.29 ms | 0 |

**1,000 concurrent subscriber connections** (4 publishers, 128 B, 1k msg/s each): **1.93M msg/s delivered**, p50 36 ms, p99 146 ms. On 2 cores this is CPU-bound by the 1000-way fan-out.

Latency is end to end: the publisher stamps a monotonic timestamp into the payload, and the subscriber computes deliver minus publish.

**Tests:** 19 tests plus a fuzz target, all passing under `-race`. Statement coverage across the library packages is **84.3%** (broker 97.9%, presence 93.8%, protocol 89.8%, server 81.8%). The protocol decoder was fuzzed for 20 s without a crash.

Reproduce:

```bash
make build
./bin/relayd -queue 8192 &
./bin/relaybench -pubs 2 -subs 8 -size 256 -rate 80000 -d 8s
```

## Protocol

```
frame   = length(uint32 BE) type(uint8) payload
payload = topic_len(uint16 BE) topic data      ; SUB, UNSUB, PUB, MSG
        | <empty>                              ; PING, PONG
        | message                              ; ERR
```

| Type | Code | Direction |
|---|---|---|
| SUB | 1 | client → server |
| UNSUB | 2 | client → server |
| PUB | 3 | client → server |
| MSG | 4 | server → client |
| PING / PONG | 5 / 6 | both |
| ERR | 7 | server → client (then disconnect on protocol errors) |

Topics: 1–255 bytes, no whitespace or control characters.

## Usage

```bash
make test          # go vet + race tests
make cover         # coverage report
make fuzz          # fuzz the protocol decoder
make build         # bin/relayd, bin/relaybench
docker build -t relaykit . && docker run -p 7400:7400 -p 7401:7401/udp -p 7402:7402 relaykit
```

Go client:

```go
c, _ := client.Dial("localhost:7400")
c.Subscribe("orders")
c.Publish("orders", []byte(`{"id":42}`))
f, _ := c.Next() // f.Topic == "orders"
```

Heartbeat from a shell: `echo -n "HB worker-1" | nc -u -w1 localhost 7401` replies `ACK 1`.

## Layout

```
protocol/   wire format, encode/decode, fuzz test
broker/     topic map, non-blocking fan-out, slow-consumer eviction
server/     TCP accept loop, per-connection reader/writer, graceful shutdown
presence/   UDP heartbeat tracker with TTL expiry
metrics/    atomic counters, Prometheus text exposition
client/     Go client library
cmd/relayd  server binary;  cmd/relaybench  load generator
```

## Limitations and next steps

- At-most-once delivery, with no persistence or acknowledgements. Next step: a per-topic ring buffer for replay.
- Single node. Next step: consistent-hash topics across nodes.
- No auth. Next step: TLS plus token auth on the first frame.

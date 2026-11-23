# Authora

A small private blockchain written in Rust, using **Proof of Authority (PoA)**.
Three validator nodes receive signed transactions, gossip them to each other
over WebSockets, and take turns producing one signed block every
`BLOCK_TIME_SECS` seconds. A benchmark client floods the network with
transactions and checks that every node ends up with the same chain.

The original assignment (in French) is in [authora.md](authora.md). A recap of
the network bugs found while testing on real machines is in
[NETWORK_RECAP.md](NETWORK_RECAP.md).

**Contents**:
[What it does](#what-it-does) ·
[Quick start](#quick-start-one-machine-4-terminals) ·
[Running on 3 machines](#running-on-3-machines) ·
[Architecture](#architecture) ·
[Design choices](#design-choices) ·
[Configuration](#configuration) ·
[Node HTTP API](#node-http-api) ·
[Dashboard](#dashboard) ·
[Testing](#testing) ·
[Benchmarks and profiling](#benchmarks-and-profiling) ·
[Known limits](#known-limits)

## What it does

1. Three nodes start, each with its own ed25519 key, and find each other on the
   local network through mDNS.
2. The client signs transactions with many sender keys and sends them in
   batches to one node (`POST /transactions`).
3. That node checks each transaction, adds the valid ones to its mempool and
   gossips them to the other nodes.
4. Validators take turns (round-robin): the expected proposer drains its
   mempool, builds a block, signs it and broadcasts it.
5. Every node checks every block (hashes, signatures, proposer, nonces) before
   adding it to its chain.
6. The client waits until every transaction is included on **all** nodes, then
   prints throughput, propagation latency, finality time and per-node metrics.

## Quick start (one machine, 4 terminals)

Requires a recent stable Rust toolchain (edition 2024). Open 4 terminals at the
repository root. The keys below are demo keys: never use them for anything real.

```bash
# Same validator list for the 3 nodes, in the same order (it defines the rotation).
export AUTHORIZED_VALIDATORS=8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c,8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394,ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1
```

Run that `export` in each node terminal, then:

```bash
# Terminal 1: node A
SECRET_KEY=0101010101010101010101010101010101010101010101010101010101010101 PORT=3000 cargo run --release -p node

# Terminal 2: node B
SECRET_KEY=0202020202020202020202020202020202020202020202020202020202020202 PORT=3001 cargo run --release -p node

# Terminal 3: node C
SECRET_KEY=0303030303030303030303030303030303030303030303030303030303030303 PORT=3002 cargo run --release -p node
```

Wait for `connected to peer` / `incoming peer connected` and the first
`block added` lines. Open <http://127.0.0.1:3000/> to watch the live dashboard.

```bash
# Terminal 4: client, 10 000 TX at full speed, confirmed on all 3 nodes
NODE_URL=http://127.0.0.1:3000 \
METRICS_URLS=http://127.0.0.1:3000,http://127.0.0.1:3001,http://127.0.0.1:3002 \
TX_COUNT=10000 MIN_BATCH_SIZE=100 MAX_PAUSE_MS=0 \
cargo run --release -p client
```

Expected summary line:

```text
confirmed everywhere: 10000/10000, pending: 0
```

Other client modes:

```bash
# Small smoke test
TX_COUNT=10 CONCURRENCY=2 BATCH_SIZE=5 cargo run -p client

# Continuous random traffic (random batch sizes and pauses) until Ctrl+C
cargo run --release -p client
```

## Running on 3 machines

Nodes listen on `0.0.0.0` and discover each other through mDNS when they share
a LAN, Wi-Fi or phone hotspot. Each machine can keep `PORT=3000`.

1. On each machine, create a secret key and read its public key:
   ```bash
   openssl rand -hex 32
   SECRET_KEY=<secret> cargo run -p node
   ```
   The node prints `node public key: <hex>`, then exits because
   `AUTHORIZED_VALIDATORS` is missing.
2. Share the 3 public keys. On each machine, copy `.env.example` to `.env` at
   the repository root and fill it. `AUTHORIZED_VALIDATORS` must be **identical,
   in the same order**, on all machines:
   ```env
   SECRET_KEY=<this machine's secret>
   AUTHORIZED_VALIDATORS=<PUB_A>,<PUB_B>,<PUB_C>
   PORT=3000
   BLOCK_TIME_SECS=2
   ```
3. Start a node on each machine: `cargo run --release -p node`. Allow port 3000
   if the firewall asks.
4. Run the client from one machine. To check inclusion on all nodes, list them:
   ```bash
   METRICS_URLS=http://127.0.0.1:3000,http://<IP_B>:3000,http://<IP_C>:3000 \
   TX_COUNT=10000 cargo run --release -p client
   ```
5. Watch `http://<IP_A>:3000/` in a browser.

If a school or office Wi-Fi blocks traffic between devices (client isolation),
mDNS will not work there: use a phone hotspot instead.

## Architecture

```text
[client] -- HTTP POST /transactions (batches) --> [node A]
                                                     |  WebSocket gossip (/ws)
                                     +---------------+---------------+
                                  [node B] <-------- WS --------> [node C]
```

Cargo workspace with three crates:

```text
crates/
├── blockchain/          library: protocol types and rules, no networking
│   └── src/ transaction.rs  signed transfer, hash = TX id
│            block.rs        BlockData + validator signature, tx_root
│            chain.rs        validated chain, validator rotation, nonces
│            mempool.rs      pending TXs indexed by hash and by (sender, nonce)
├── node/                binary + library: full validator node
│   ├── src/ main.rs         reads config (.env / env vars), logging
│   │        lib.rs          shared state, gossip messages, routes, startup
│   │        api.rs          HTTP API (submit TXs, blocks, metrics, mempool)
│   │        p2p.rs          one WebSocket per peer: replay, heartbeat, gossip
│   │        discovery.rs    mDNS announce/browse, dial and reconnect loop
│   │        validator.rs    block production and received-block handling
│   │        metrics.rs      lock-free counters (TPS, propagation, finality)
│   │        dashboard.html  live dashboard served on /
│   │        testnet.rs      in-process 3-node network (feature `testnet`)
│   ├── tests/network.rs     end-to-end test of the final demo
│   └── benches/network.rs   Criterion network benchmarks + stress ramp
└── client/              binary: load generator and benchmark
    └── src/ main.rs         config, sender workers, summary
             confirmation.rs waits for inclusion on every node
scripts/
├── stress.sh            local or multi-machine stress test with final checks
└── profile-nodes.sh     3 nodes under samply for per-node flamegraphs
```

`blockchain` knows nothing about the network, so all consensus rules are unit
tested without sockets. `node` and `client` both depend on it, so they agree on
the exact encoding of transactions and blocks.

### Data structures

| Type | Fields | Checked rules |
|---|---|---|
| `Transaction` | `from`, `to` (public keys), `amount`, `nonce`, `timestamp` (ms), `signature` | ed25519 signature of the sender over every other field; its SHA-256 hash is the TX id |
| `Block` | `BlockData` (`index`, `timestamp`, `prev_hash`, `hash`, `transactions`, `tx_root`) + `validator` + `signature` | `tx_root` and `hash` recomputed; validator signature over the header |
| `Chain` | blocks since genesis + ordered validator list + next nonce per sender | index, `prev_hash`, non-decreasing timestamp, authorized **and expected** proposer, signatures, sender nonces, at most `MAX_TXS_PER_BLOCK` (20 000) TXs |
| `Mempool` | pending TXs by hash, plus a `(sender, nonce)` index | rejects duplicates and already-seen TXs; `drain` takes only TXs whose nonce follows the chain |

### Gossip messages

JSON `{"type", "payload"}` over one WebSocket per pair of nodes:

| Message | Purpose |
|---|---|
| `Hello(public key)` | First message: who is talking (detects a connection to ourselves) |
| `NewTx` / `NewTxs` | Admitted transactions, one message per admitted batch |
| `NewBlock` | Produced or relayed block |
| `HistoryEnd` | End of the chain replay sent to a new peer |
| `Ping` | Heartbeat on idle connections |

## Design choices

### Proof of Authority with strict round-robin

Block `n` belongs to `AUTHORIZED_VALIDATORS[n % len]`. The rule is
deterministic, needs no voting, and every node can check that a block came from
the right validator. This is why the validator list must be identical, in the
same order, on every node. Validators produce **empty blocks** too: skipping a
turn when the mempool is empty would leave the others waiting on that turn
forever.

### Replay protection with per-sender nonces

Each sender's transactions must carry exactly the next nonce the chain expects.
That rejects replays, duplicates and out-of-order TXs, inside a block and across
blocks. The mempool keeps an index by `(sender, nonce)` so `drain` reads the
next runs directly instead of sorting the whole pool for each block.

### Everything is verified, off the locks

Every node checks every signature it receives: TXs from the API, TXs from
gossip and TXs inside blocks. Profiling showed signature checks were 61% of CPU
and ran under the mempool lock, so:

- a batch's signatures are checked in parallel with `rayon`, outside the chain
  and mempool locks;
- TXs already verified in the mempool are not checked again when they arrive
  inside a block (`VerifiedTransaction`, `Chain::push_trusted`);
- a received block is hashed and its unknown signatures checked before the
  locks are taken. Under the lock only the chain rules run.

Locks are always taken in the same order (`chain`, then `mempool`) to avoid
deadlocks.

### Batches everywhere

The spec asked for `POST /tx` with one transaction. The node exposes
`POST /transactions`, which takes a batch, and gossips each admitted batch as one
`NewTxs` message. One gossip message per TX overflowed the broadcast channel
under load and stalled the chain. Blocks are capped at 20 000 TXs so a block
always fits in a 16 MB WebSocket frame.

### mDNS discovery instead of hard-coded peers

The spec hard-coded peer addresses. mDNS lets three laptops find each other
with no IPs to type, which mattered for the live demo. For each pair, only the
node with the smaller ID dials, so each pair keeps one connection, and that node
re-dials after any drop. The node ID is derived from the public key, so a
restarted node reuses the existing dial loop instead of opening a second one.

### Catch-up by replay, and no production before sync

When a connection opens, each side replays its whole chain, then its mempool
(100 TXs per message), then sends `HistoryEnd`. A late or restarted node
catches up through the same path as a new one.

A restarted node starts from genesis. If it produced its block 1 right away, it
forked the running chain. A node now waits `3 x BLOCK_TIME_SECS` for discovery,
then until every connected peer has finished its replay, before producing.

### Network failures seen on real machines

Tests on 3 laptops over ZeroTier and phone hotspots found failures that never
happen on loopback. Each has its own fix:

| Problem | Fix |
|---|---|
| Restarted node forks the chain ("expected 33, got 1" reconnect loop) | Wait for every peer's history (`HistoryEnd`) before producing |
| A connection dies silently (NAT/VPN path change); a node stays isolated and the rotation stalls | `Ping` every 2 s when idle; drop a peer silent for 15 s; reconnect replays history |
| iPhone hotspot gives every device `192.0.0.2`: a node dials itself | Skip `192.0.0.0/24` and link-local addresses; `Hello` with own key closes the connection |
| Restarts multiplied connections on mobile data | Stable node ID derived from the public key |
| Slow uplinks timed out on large replay messages | Smaller replay messages (~21 KB), 15 s send timeout |
| A lagging peer silently missed a block from the broadcast channel | Disconnect a lagged peer and count a `sync_reset`; reconnecting replays history |

### Invalid blocks drop the connection

A block that fails validation closes the connection to the peer that sent it.
The reconnect replays both histories, and the `sync_resets` metric counts these
events. Already-known blocks are ignored.

### Metrics that measure the real run

- **TPS** is the rate between the first and last TX of the latest burst (a
  burst ends after 1 s without TXs). An average over node uptime shrank the
  longer the node ran before a benchmark.
- **Propagation latency**: TX timestamp set by the client, to reception on each
  node.
- **Finality**: TX submission to inclusion in a block.
- **Sync lag**: compare `height`, `last_block_hash` and `mempool_len` across
  nodes, or read the dashboard banner.

### Spec deviations

| Spec | Implementation | Why |
|---|---|---|
| `POST /tx`, one TX | `POST /transactions`, a batch | Throughput: fewer requests, one gossip message per batch |
| Hard-coded peers | mDNS discovery | No IPs to configure on 3 machines |
| `Message { NewTx, NewBlock, Ping }` | adds `NewTxs`, `HistoryEnd`, `Hello` | Batches, catch-up at startup, self-connection detection |
| `mempool.drain()` takes every TX | Nonce order, 20 000 TXs max per block | Replay protection and frame size |
| Successor checks index and hash | Also timestamp, expected proposer, nonces | Consensus safety |
| Block only when TXs are pending | Empty blocks too | The rotation must not stall |

## Configuration

Both binaries read environment variables. The node also reads an optional
`.env` at the current directory (template: [.env.example](.env.example)).
Variables set in the shell win, so several local nodes can share one `.env`
and override `SECRET_KEY` and `PORT` on the command line. `.env` is ignored by
git: never commit a secret key.

### Node

| Variable | Default | Purpose |
|---|---|---|
| `SECRET_KEY` | required | ed25519 secret key, 64 hex chars |
| `AUTHORIZED_VALIDATORS` | required | Comma-separated hex public keys; order defines the rotation |
| `PORT` | `3000` | HTTP + WebSocket port |
| `BLOCK_TIME_SECS` | `2` | Block interval in seconds |
| `LOG_FILE` | `logs/node-<PORT>.log` | Logs are also appended here, without ANSI colors |
| `RUST_LOG` | `node=debug,tower_http=debug` | Log filter |

### Client

| Variable | Default | Purpose |
|---|---|---|
| `NODE_URL` | `http://127.0.0.1:3000` | Node that receives the TXs |
| `TX_COUNT` | unset | Total TXs, then wait for confirmations. Unset: send until Ctrl+C |
| `CONCURRENCY` | `50` | Parallel workers, one sender key each |
| `BATCH_SIZE` | `100` | Max TXs per `POST /transactions` |
| `MIN_BATCH_SIZE` | `1` | Min batch size (uniform draw up to `BATCH_SIZE`) |
| `MAX_PAUSE_MS` | `1000` | Max random pause before each batch; `0` = full speed |
| `METRICS_URLS` | `NODE_URL` | Nodes to check for inclusion and read `/metrics` from |
| `CONFIRM_TIMEOUT_SECS` | `60` | Max wait for inclusion on all nodes |
| `POLL_INTERVAL_MS` | `500` | Block polling interval while confirming |

## Node HTTP API

| Route | Purpose |
|---|---|
| `POST /transactions` | Submit a `[Transaction]` batch; results in the same order; valid TXs are gossiped |
| `GET /transactions/{hash}` | TX status: `pending`, or `included` with block index and hash |
| `GET /blocks?limit=N` | Latest N block summaries without TXs, newest first (default 20, max 100), with per-block timing |
| `GET /blocks/{index}` | Full block by index |
| `GET /metrics` | `txs_received`, `tps`, `avg_propagation_ms`, `txs_committed`, `avg_finality_ms`, `chain_len`, `mempool_len`, `txs_rejected`, `sync_resets`, `height`, `last_block_hash`, `public_key` |
| `GET /peers` | Peers found through mDNS: `[{node_id, urls}]` |
| `GET /mempool` | Mempool grouped into runs of consecutive nonces per sender |
| `GET /` | Live dashboard |
| `GET /ws` | Node-to-node WebSocket |

Read-only routes send CORS headers so a dashboard served by one node can poll
the others.

## Dashboard

Every node serves a live dashboard on `/`. It finds the other nodes through
`GET /peers`. If mDNS does not work, pass the list in the URL:
`http://<IP_A>:3000/?nodes=http://<IP_A>:3000,http://<IP_B>:3000,http://<IP_C>:3000`.

It shows:

- received TX/s per node over the last 60 s;
- TXs per block for the last 40 blocks, colored by producer;
- per-node mempool treemap: one square per run of consecutive nonces, colored
  by next block, later block (block full) or stuck behind a missing nonce;
- per-block processing breakdown (lock wait, off-lock signatures, validation,
  publish), with slow blocks flagged and the likely cause on hover;
- height, mempool, propagation and finality per node;
- a consensus banner: synced, node lagging or stuck, no new block, divergence.

The scripts print the dashboard URL. Testnet nodes (tests, benches) list each
other in `/peers`, so any node's `/` shows the whole network.

## Testing

```bash
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all --check
```

- Unit tests in `blockchain` cover signatures, tampering of every field,
  commitments, rotation, timestamps, nonces and the block size limit.
- Unit tests in `node` cover block production and acceptance, the sync gate,
  metrics, batch gossip, history replay, the heartbeat, self-dial detection,
  the HTTP API and the in-process testnet (rogue peers, late nodes).
- `crates/client/src/confirmation_tests.rs` tests confirmation against a mock
  node.
- `crates/node/tests/network.rs` replays the final demo: 3 validators through
  `node::testnet`, 500 TXs sent to node A, then every node must hold the same
  chain with all TXs and an empty mempool. It needs the `testnet` feature,
  hence `--all-features`.

## Benchmarks and profiling

### Criterion network benchmarks

`node::testnet` (feature `testnet`) runs 3 validator nodes as Tokio tasks on
loopback ports, and a 4th task sends TXs over HTTP.

```bash
cargo bench -p node --features testnet            # full run
cargo bench -p node --features testnet -- --test  # quick check, 1 iteration
cargo bench -p node --features testnet -- stress  # stress ramp only
DASHBOARD_PORT=3200 cargo bench -p node --features testnet  # fixed ports 3200-3202, follow live
```

| Bench | Measures |
|---|---|
| `sync/load_to_sync/{100,1000,5000}` | N TXs to node A until all 3 nodes have the same blocks and empty mempools |
| `bad_sync/reset_on_bad_block` | Time for a node to drop a peer sending an invalid block |
| `bad_sync/load_with_bad_blocks/1000` | Same load while a rogue peer sends 5 invalid blocks |
| `catch_up/late_node/1000` | A new node catching up on a chain holding 1000 TXs |
| `stress/ramp/{tps}` | 10 ms blocks; 12 paced senders offer `tps` TX/s for 2 s, then 5 s to commit. Starts at 5000 TX/s, x1.5 per step, stops after the first step above 1% errors. 3 runs per step, outside Criterion |

After the run, extra statistics are printed and written to
`target/criterion/network_stats.json`: sync time (mean, p50, p95, max), error
rate, sync resets, propagation, finality, TPS to sync and largest block.

Measured on 3 validators with 50 ms blocks, after the performance work:
6 x 5000 TXs synced at ~12.7k TX/s (was 4.7k), 12 x 5000 at ~11.9k TX/s (was
stalling).

### Stress test script

Needs `curl` and `jq` (plus `openssl` in local mode). It prints client progress
and node metrics every 2 s, then waits until all nodes have the same last
block, the same committed TXs and an empty mempool. It exits with code 1
otherwise.

```bash
scripts/stress.sh                                           # 3 local nodes, 2 clients
NODES=http://<IP_A>:3000,http://<IP_B>:3000,http://<IP_C>:3000 scripts/stress.sh  # running nodes
```

| Variable | Default | Purpose |
|---|---|---|
| `NODES` | unset (local mode) | URLs of already running nodes |
| `CLIENTS` | number of nodes (2 locally) | Parallel clients, spread over the nodes |
| `TX_COUNT` | `50000` | TXs **per client** |
| `CONCURRENCY` / `BATCH_SIZE` | `50` / `100` | Passed to each client |
| `CONFIRM_TIMEOUT_SECS` | `120` | Per-client confirmation timeout |
| `SETTLE_TIMEOUT_SECS` | `60` | Final convergence timeout |
| `LOG_DIR` | `target/stress` | Local node logs |

### Per-node flamegraphs (samply)

`scripts/profile-nodes.sh` starts 3 nodes (`node-1..3`, ports 3101-3103) under
one [samply](https://github.com/mstange/samply) process, then sends `TX_COUNT`
TXs (default 50 000, `SAMPLE_RATE` 4000 Hz). It builds with
`--profile profiling` (release + debug symbols). On macOS each node runs under
its own samply, because samply cannot attach to the signed system `bash`.

```bash
cargo install --locked samply                # once
sudo sysctl kernel.perf_event_paranoid=1     # Linux, once per boot
scripts/profile-nodes.sh
samply load target/profiles/nodes.json.gz    # expand node-N, Ctrl+click its tokio-rt-worker tracks, "Flame Graph" tab
```

## Known limits

- **No turn skipping**: if a validator is down, the chain waits for its turn.
- **No fork choice**: a fork that already formed is not repaired; there is no
  longest-chain rule.
- **Slow links**: over relayed or mobile networks, throughput between nodes
  drops a lot. Prefer a single LAN.
- **No balances**: `amount` is signed and stored but no account state is
  checked; this is a ledger of signed transfers, not a currency.

## License

MIT, see [LICENSE](LICENSE).

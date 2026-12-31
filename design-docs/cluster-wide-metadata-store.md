# Cluster-wide Metadata Store

> **Status: early draft.** Nothing in this document is implemented yet. The API, file formats and limits are proposals, and the [open questions](#open-questions) are at the end. It builds on the code in the `cluster-v2` branch.

## Overview

This is a proposal for an internal store that keeps **the same small, rarely changing definitions on every node of a cluster**, such as function libraries. A node that was offline gets everything it missed when it returns, including deletions.

The store and the features using it don't depend on the cluster bus protocol. Raft is implemented first, and Gossip can follow behind the same interface.

## Motivation

Some definitions are meant for the whole cluster, but Valkey keeps them per shard or per node:

- **Functions** replicate within a shard. After a slot moves to another shard, `FCALL` can fail with `Function not found` or run a different version of the function ([#58](https://github.com/valkey-io/valkey/issues/58)). `valkey-cli --cluster add-node` [copies the libraries to a new primary](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/valkey-cli.c#L7579-L7615), but only at that moment.
- **ACLs** are managed on each node separately. If a user is deleted while a node is offline, that node can still accept the user when it returns.
- **Named databases** ([#3821](https://github.com/valkey-io/valkey/pull/3821)) would need the same aliases on every primary.

Sending a command to every node only reaches the nodes that are online. The hard part is everything else: ordering concurrent changes, catching up a node that missed a replacement or a deletion, and surviving a restart. The cluster protocol already solves this for the topology. The store makes it available to other features, so that they don't each have to solve it again.

## Scope

| This proposal | Later, in separate proposals |
| --- | --- |
| Read local entries, subscribe to changes, and change one or more entries atomically | Reads that wait until the node is up to date, reads from other threads |
| Protocol-independent store and API, implemented for Raft | Gossip implementation |
| Internal C API | Functions, ACLs, named databases, Module API |

**Nothing changes for users yet.** There are no new commands, configs or `INFO` fields, except for a debug command used by tests. Each feature that uses the store later gets its own config, off by default as suggested in [#3875](https://github.com/valkey-io/valkey/issues/3875#issuecomment-6631948052). Before the first one does, `INFO` should show the state of the store: the revision, number of entries and size of each namespace, and whether the node is synchronized.

## How it works

```mermaid
flowchart LR
    F["Features<br/>Functions, ACLs"] -->|read and write| S["Metadata store"]
    S -->|notify| F
    S -->|propose a write| P["Cluster protocol<br/>Raft, later Gossip"]
    P -->|apply a change<br/>or a snapshot| S
    P <-->|cluster bus| N["Other nodes"]
    S -->|save and load| M[("Metadata file")]
    C[("nodes.conf")] -.->|refers to| M
```

- A **namespace** belongs to one feature, for example `functions`. It contains **entries**, each with a binary-safe key and value. The store doesn't interpret the values.
- A **revision** identifies the contents of a namespace. The cluster protocol creates a new one for every change.
- A **write** changes one or more entries of a namespace. It includes the revision that the feature has checked its change against, and it's rejected if the namespace has changed since.

For example, this is how a cluster-wide `FUNCTION LOAD` could work with Raft. Revisions are shown as plain numbers.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Node A
    participant L as Raft leader
    participant B as Node B
    participant D as Node C

    Note over D: Offline
    C->>A: FUNCTION LOAD
    Note over A: Compile the library, check its<br/>function names at revision 41
    A->>L: Write, if the revision is still 41
    L->>A: Log entry
    L->>B: Log entry
    Note over A,B: Once committed, every node<br/>applies it as revision 42
    Note over A,B: Functions is notified on every node<br/>and loads the library
    A->>C: OK
    Note over D: Returns
    L->>D: Missed log entries, or a snapshot
    Note over D: Has revision 42 and<br/>loads the library
```

If another write is committed first, the revision is no longer 41. Every node then rejects this one, and node A gets a conflict and can check its change again.

### Who does what

| Store | Cluster protocol | Feature |
| --- | --- | --- |
| Check the revision, and apply a write completely or not at all | Order, replicate and recover writes | Validate values, and load or compile them |
| Notify features of changes | Create and compare revisions | Decide whether to retry after a conflict |
| Save its contents, and export them for snapshots | Report whether the node is synchronized | Handle requests that arrive before a change is active, and failures to activate it |
| | | Check or wait for other nodes, if needed |

**Neither the store nor a feature checks which protocol is in use.** The protocols can't give the same guarantees, though. The [differences](#what-depends-on-the-protocol) are listed below.

The store doesn't track whether other nodes have activated a change. That means something different for each feature: a compiled library, or a revoked user's connections being closed. For example, Valkey Search [already checks the other nodes itself](https://github.com/valkey-io/valkey-search/blob/ab74d84c67dc6ea68b0ac10c70d57731d756f2f1/src/commands/ft_create.cc#L68-L76) in `FT.CREATE`.

## API

This is an internal C API, which a Module API could wrap later.

### For features

```c
/* src/cluster_metadata.h */

typedef struct clusterMetadataNamespace clusterMetadataNamespace;

typedef struct clusterMetadataChange {
    const_sds key;
    const_sds value; /* NULL deletes the key. */
} clusterMetadataChange;

typedef enum {
    CLUSTER_METADATA_OK,            /* The protocol accepted the write. */
    CLUSTER_METADATA_CONFLICT,      /* The namespace has changed. Nothing was written. */
    CLUSTER_METADATA_TOO_LARGE,     /* Over a size limit. Nothing was written. */
    CLUSTER_METADATA_NOT_SUPPORTED, /* Some nodes don't support the store yet. Nothing was written. */
    CLUSTER_METADATA_UNKNOWN,       /* It may or may not have been written. */
} clusterMetadataResult;

typedef enum {
    CLUSTER_METADATA_SAME,
    CLUSTER_METADATA_BEFORE,    /* b includes every change in a, and more. */
    CLUSTER_METADATA_AFTER,     /* a includes every change in b, and more. */
    CLUSTER_METADATA_UNORDERED, /* The protocol can't tell. */
} clusterMetadataOrder;

typedef void (*clusterMetadataChangedCallback)(void *ctx);
typedef void (*clusterMetadataVisitor)(void *ctx, const_sds key, const_sds value);
typedef void (*clusterMetadataWriteCallback)(void *ctx, clusterMetadataResult result, const_sds revision);

/* Returns NULL if the cluster protocol doesn't support the store. */
clusterMetadataNamespace *clusterMetadataRegister(const char *name, void *ctx, clusterMetadataChangedCallback on_changed);

/* Returns NULL if the key doesn't exist. */
const_sds clusterMetadataGet(clusterMetadataNamespace *ns, const_sds key);
void clusterMetadataForEach(clusterMetadataNamespace *ns, void *ctx, clusterMetadataVisitor visitor);
const_sds clusterMetadataRevision(clusterMetadataNamespace *ns);
bool clusterMetadataIsSynchronized(void);

/* Applies all changes, or none if the namespace no longer has this revision. */
void clusterMetadataWrite(clusterMetadataNamespace *ns, const_sds revision, const clusterMetadataChange *changes, int num_changes, void *ctx, clusterMetadataWriteCallback callback);

clusterMetadataOrder clusterMetadataCompareRevisions(const_sds a, const_sds b);
```

Functions could use it like this. `functionsMetadataChanged` loads the libraries that have changed, and `functionLoadDone` replies to the client.

```c
/* At startup. NULL means that functions stay local to each shard. */
functions_ns = clusterMetadataRegister("functions", NULL, functionsMetadataChanged);

/* In FUNCTION LOAD, after compiling the library and checking its function names. */
clusterMetadataChange change = {.key = name, .value = code};
clusterMetadataWrite(functions_ns, clusterMetadataRevision(functions_ns), &change, 1, blockClientAsync(c), functionLoadDone);
```

- **Registration.** The cluster state is loaded [before modules and ACLs](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/server.c#L8216-L8223), so a feature registers after the store has been loaded and then reads its namespace. The store also keeps namespaces that nobody has registered on this node, since any node may have to send a complete snapshot.
- **Reads.** Reads are local and can lag behind the cluster. All functions are called on the main thread, where changes are applied too, so the contents don't change while a command reads them. Returned strings are valid until the namespace changes.
- **Writes.** Each key can appear once per write. The arguments are copied. Commands such as `FUNCTION RESTORE` and `ACL LOAD` replace several entries at once, and writing those one by one would expose intermediate states on other nodes.
- **Callbacks.** They never run while the protocol is applying changes, or while a long script or loading blocks the server, so a feature can compile code in them. After a write, `on_changed` runs first and the write's callback second, so the node has already activated the change when it replies. Several changes can share one `on_changed` call. The write's callback runs exactly once, after `clusterMetadataWrite` has returned, unless the server shuts down first.
- **Results.** `OK` comes with the new revision, and never means that other nodes have activated the change. After `UNKNOWN`, the feature reads the namespace again before deciding whether to retry.
- **Conflicts.** After `CONFLICT`, the feature checks its change against the new contents. They may already include the same change, because clients can send commands such as `FUNCTION LOAD` to every shard at once. The feature should then reply as if its own write had succeeded.
- **Failed activation.** A node may be unable to activate a committed change, for example if a library fails to load. The store doesn't roll the change back, since other nodes may already be using it. The feature has to make the failure visible, and try again after the next change or a restart.
- **Revisions.** They are opaque bytes to everyone but the protocol. A feature can compare its revision with one reported by another node, for example to check whether that node has caught up.

### What depends on the protocol

| | Raft | Gossip, later |
| --- | --- | --- |
| `OK` | The change is committed and applied to the store on the requesting node | The requesting node accepted the change and will spread it |
| Concurrent writes | One succeeds and the others get `CONFLICT` | Several can succeed, and one can later replace another |
| Comparing revisions | Always possible within a cluster | Only shows whether they are the same |

These differences are documented, but the API doesn't report them. Every feature is off by default, so operators can decide whether the guarantee is enough for them.

### For cluster protocols

The protocol-specific part goes into `clusterBusType`. Commands such as `CLUSTER FORGET` already work this way: [the legacy bus completes them synchronously, and a consensus-based one after the commit](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_bus.h#L149-L156).

```c
/* src/cluster_bus.h, in clusterBusType. NULL if the protocol doesn't support the store. */
void (*metadataWrite)(const char *ns, const_sds revision, const clusterMetadataChange *changes, int num_changes, void *ctx, clusterMetadataWriteCallback callback);
clusterMetadataOrder (*metadataCompareRevisions)(const_sds a, const_sds b);
bool (*metadataIsSynchronized)(void);
```

```c
/* src/cluster_metadata.h, called by the protocol */

/* Applies all changes under the new revision, or none. Returns CONFLICT if
 * expected isn't the current revision. NULL skips that check. */
clusterMetadataResult clusterMetadataApply(const char *ns, const_sds expected, const_sds revision, const clusterMetadataChange *changes, int num_changes);

/* Returns the whole store as text lines, for snapshots sent to other nodes. */
sds clusterMetadataExport(void);

/* Replaces the whole store. Returns C_ERR and changes nothing if the lines are corrupt. */
int clusterMetadataImport(const_sds lines);

void clusterMetadataClear(void);
```

The result of `clusterMetadataApply` depends only on the store's contents and the arguments, not on time, random values or configs. Every node that applies the same changes therefore ends up with the same store.

## Raft implementation

**Revisions.** A revision consists of the cluster ID and the log index of the last change to the namespace, for example `bd3639f45e39beb7-1042`. It means the same on every node. A namespace that has never been written has an empty revision, written as `-` in messages and files.

**Log entry.** One new entry type carries the namespace, a request ID, the expected revision and a list of changes. Every node compares the revision when it applies the entry. Since a write is a single log entry, it's committed and applied as a unit. The random request ID lets the requester recognize its own write. If it can't tell whether the write was applied, for example after a timeout, the result is `UNKNOWN`.

**Without a majority.** Reads keep working, since they are local. A write can't be committed and ends with `UNKNOWN` when its proposal [expires](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/design-docs/cluster-raft.md#proposal-retry-on-leader-change), like any other proposal today.

**Resent proposals.** A node resends pending proposals [after reconnecting to the leader](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_raft.c#L1126-L1133) or [when the leader changes](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_raft.c#L2836-L2840), so the log can contain the same change twice. This is why every write is conditional. Otherwise, a deleted entry could come back:

| Log order | Unconditional | Conditional |
| --- | --- | --- |
| 1. Set `cart` | `cart` exists | `cart` exists, new revision |
| 2. Delete `cart` | `cart` is gone | `cart` is gone, new revision |
| 3. Set `cart`, resent | **`cart` is back** | `CONFLICT`, no change |

The requester must not report that `CONFLICT` if the first copy was applied:

- An applied entry completes the write that has the same request ID, whichever copy it is.
- If the leader rejects a write, the requester first applies the log up to the point at which the leader rejected it. If an earlier copy is in there, the write has succeeded.
- If the write was resent and the requester has installed a snapshot in the meantime, it can't tell, and the result is `UNKNOWN`.

The leader rejects a write without appending it only if the expected revision is older than its own. A new leader may not have applied everything that the requester has.

**Size limits.** These are constants and not configs, so that all nodes agree on them.

| Limit | Starting point | When it's exceeded |
| --- | --- | --- |
| One write, as an encoded log entry | 1 MiB, which fits a bit less than 768 KiB of source code | `TOO_LARGE`. The write isn't split, since that would lose atomicity. |
| Entries in one message | 1 MiB, but at least one entry | The rest follows in the next messages. Today, [one message contains everything a node has missed](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_raft.c#L2752-L2760). |
| Whole log | 8 MiB | Applied entries are compacted into a snapshot. Uncommitted entries can't be, so the leader delays further metadata writes until they are applied. Today, only [the number of entries](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_raft.c#L2233-L2241) triggers that. |

**Snapshots.** `INSTALL_SNAPSHOT` includes all entries and the revision of every namespace, even an empty one. Otherwise, a node restored from a snapshot could accept a write that the others reject.

**Size of the store.** There is no limit yet, but snapshots set one in practice. A snapshot is a single message, and the leader [drops the connection](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/src/cluster_raft.c#L4199-L4226) if a node acknowledges nothing for half the node timeout. A snapshot that takes longer than that to arrive is sent again from the start, and never gets through. At 1 Gbit/s, this happens at roughly 900 MB with the default timeout of 15 seconds, and at 125 MB with 2 seconds. Sending snapshots in parts would remove this limit, but it isn't part of this proposal.

## Persistence

The store saves its entries and revisions in a file of its own, and `nodes.conf` refers to that file. The whole of `nodes.conf` is rewritten on elections, failovers and slot changes, while the main thread waits. With a separate file, these rewrites stay small unless the metadata has changed too.

### File format

One line is added to `nodes.conf`. It contains the number, size and checksum of the metadata file, and it's the same for every protocol. With Raft:

```
<node lines>
vars currentTerm 3 lastApplied 1042 snapshotTerm 3 clusterId bd3639f45e39beb7 ...
metadata 8 4821 5d0c3a91b27fe604
crc e943e5721a8465a2
log <crc> 1043 3 METADATA functions <request-id> bd3639f45e39beb7-1042 set:bXlsaWI=:<value> del:b2xkbGli
```

- The `metadata` line comes before the `crc` line, which covers it, and before the log lines, which are appended to the end of the file. With Gossip, there are no `crc` and `log` lines. A damaged reference is still detected, since it doesn't match the file.
- Keys and values are base64-encoded, because Raft messages and log lines are split on spaces and newlines. The `set:` and `del:` prefixes also avoid empty fields, which are lost when a line is split.
- The metadata file is named after `cluster-config-file`, here `nodes.conf.metadata.8`, since several nodes can share a directory. It starts with a format version, followed by the revision and entries of each namespace. It's never modified after it has been written.

### Saving both files

With Raft, a change is first appended to the log in `nodes.conf`, like any other log entry. When the whole of `nodes.conf` is rewritten, the node:

1. Writes and syncs a new metadata file, if the metadata has changed since the last one.
2. Replaces `nodes.conf`, which now refers to the new file. This switches both files at once.
3. Deletes the old metadata file, once the new `nodes.conf` is safely on disk.

| Crash | After a restart |
| --- | --- |
| During or right after step 1 | `nodes.conf` still refers to the old file and contains the log entries since then, so nothing is lost. |
| Right after step 2 | The new file is loaded. |

At startup, the node deletes metadata files that `nodes.conf` doesn't refer to. If the one it refers to is missing or corrupt, the node refuses to start instead of continuing with an empty store.

**Why not two independent files?** `nodes.conf` contains the state as of `lastApplied`, and older log entries are gone. If the metadata file were older than that, the changes in between would be lost without anyone noticing. The metadata file could track its own position in the log, but then the log could only be trimmed up to the older of the two, and there would be two ways to recover.

## Membership and restarts

With Raft, the store behaves as follows:

| Case | Behavior |
| --- | --- |
| Restart | Load the entries and revisions, then replay the log. |
| Return after being offline | Catch up through the log or a snapshot, including replacements and deletions. |
| Join with an empty store | Take the entries and revisions of the cluster. |
| Join with entries of its own | Refuse if the other side is also in a cluster or has entries. Such a node doesn't count as new, so the existing rule that two clusters can't merge applies. |
| Removed from the cluster | Keep the entries until `CLUSTER RESET`, which the node already needs before it can join a cluster again. |
| `CLUSTER RESET` | Clear all entries and revisions. |

After a restart, `clusterMetadataIsSynchronized()` returns false until the node has applied everything up to the commit index reported by the leader. A feature must not delete local state before that.

## Compatibility

- **Clusters that don't use the store.** Nothing is written until a feature uses it: no log entry, no metadata file and no new line in `nodes.conf`. With Gossip, registering returns `NULL` and nothing else changes.
- **Mixed versions.** An older node stops at a Raft entry type it doesn't know and applies nothing after it, including slot changes and failovers. The new entries must only be written once every node supports them, which depends on the feature activation discussed in [#5637](https://github.com/valkey-io/valkey/issues/5637). This is a prerequisite unless the store is part of the first Raft release.
- **Downgrade.** This works until the store is enabled, as [#5637](https://github.com/valkey-io/valkey/issues/5637) proposes for every new Raft feature. Enabling a feature would be a separate step by the operator after the upgrade, and permanent, since older nodes can't apply the new entries. If the store is part of the first Raft release, there is no older Raft version to go back to. The reference in `nodes.conf` follows the same rule: a version that doesn't know the `metadata` line refuses to start. If it were a variable in the `vars` line, that version would skip it, start without the metadata, and drop the reference the next time it saves the file.
- **Backups.** `nodes.conf` and the metadata file have to be copied together.

## Alternatives

**Typed log entries.** Topology keeps them. The Raft design [prefers them to a key-value store with compare-and-swap](https://github.com/valkey-io/valkey/blob/133b69efbfc8e6a555413d5d67dffa2307e0a6fd/design-docs/cluster-raft.md#why-typed-entries-instead-of-a-key-value-store), because the apply function knows enough to resolve conflicts. That doesn't hold for these definitions. Function names must be unique across libraries, but they are only known after a library is loaded, and Lua code shouldn't run while applying the log. So the feature validates a change first, and the store checks that nothing has changed since.

**Propagating commands only**, as proposed in [#3821](https://github.com/valkey-io/valkey/pull/3821). This reaches the connected nodes, but each feature still has to recover the changes and deletions that a node has missed.

## Implementation plan

1. Store, API and metadata file, without any cluster code. Unit tests use a small fake protocol, and metadata files that are cut short or corrupt.
2. Raft: log entry, snapshots, reference in `nodes.conf`, size limits, and clearing the store on join and `CLUSTER RESET`. Tests cover conflicting and resent writes, catching up through the log and through a snapshot, and crashes at each step of saving the files. The debug command returns a digest of the whole store, so that tests can check that the nodes have the same contents and not just the same revisions.
3. Membership and status: refuse a node that joins with entries of its own, report whether a node is synchronized, and add the state of the store to `INFO`.

Steps 1 and 2 go into one PR as separate commits, so that the API can be reviewed together with a working implementation. Step 3 follows before any feature uses the store.

## Open questions

1. Does this API work for both Raft and Gossip, with Raft implemented first? Is it OK for the write guarantee to differ between them?
2. What should the limits be per write and for the log?
3. Is a separate file with a reference in `nodes.conf` a good way to save the entries?

## Notes for later proposals

- **Gossip** probably needs a version per entry and a record of each deletion to merge changes, as [Valkey Search does for its index definitions](https://github.com/valkey-io/valkey-search/blob/ab74d84c67dc6ea68b0ac10c70d57731d756f2f1/src/coordinator/metadata_manager.cc#L581-L599). Both would go into the metadata file and extend the API for protocols, but not the API for features or the format of `nodes.conf`.
- **Functions.** `valkey-cli --cluster add-node` restores functions on the new node before `CLUSTER MEET`, so it would have to change.
- **ACLs.** `nodes.conf` is created with mode 0644, and rejected proposals are logged in full. Both need attention before the store holds password hashes.

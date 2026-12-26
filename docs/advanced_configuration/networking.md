This document describes the advanced network options that you can configure
by modifying the "network" section of your "config.json" file:

```
{
  // ...
  "network": {
    // ...
    "public_addrs": [],
    "allow_private_ip_in_public_addrs": false,
    "tier1": {
      "enable_inbound": true,
      "enable_outbound": true,
      "connect_interval": {
        "secs": 60,
        "nanos": 0
      },
      "new_connections_per_attempt": 50,
      "advertise_proxies_interval": {
        "secs": 900,
        "nanos": 0
      }
    },
    "experimental": {
      "inbound_disabled": false,
      "connect_only_to_boot_nodes": false,
      "skip_sending_tombstones_seconds": 0
    }
  },
  // ...
}
```

### TIER1 network

Participants of the BFT consensus (block & chunk producers) now can establish
direct (aka TIER1) connections between each other, which will optimize the
communication latency and minimize the number of dropped chunks. If you are a
validator, you can enable TIER1 connections by setting the following fields in the config:

* `public_addrs`
  * this is a list of the public addresses (in the format `"<node public key>@<IP>:<port>"`)
    of trusted nodes, which are willing to route messages to your node
  * this list will be broadcasted to the network so that other validator nodes can connect
    to your node.
  * if your node has a static public IP, set `public_addrs` to a list with a single entry
    with the public key and address of your node, for example:
    `"public_addrs": ["ed25519:86EtEy7epneKyrcJwSWP7zsisTkfDRH5CFVszt4qiQYw@31.192.22.209:24567"]`.
  * if your node doesn't have a public IP (for example, it is hidden behind a NAT), set
    `public_addrs` to a list (<=10 entries) of proxy nodes that you trust (arbitrary nodes
    with static public IPs).
  * support for nodes with dynamic public IPs is not implemented yet.
* `tier1.enable_outbound`
  * makes your node actively try to establish outbound TIER1 connections (recommended)
    once it learns about the public addresses of other validator nodes. If disabled, your
    node won't try to establish outbound TIER1 connections, but it still may accept
    incoming TIER1 connections from other nodes.
  * `true` by default
* `tier1.enable_inbound`
  * makes your node accept inbound TIER1 connections from other validator nodes.
  * disable both `tier1.enable_inbound` and `tier1.enable_outbound` if you want to opt-out
    from the TIER1 communication entirely
  * disable `tier1.enable_inbound` if you are not a validator AND you don't want your
    node to act as a proxy for validators.
  * `true` by default

These options used to be `experimental.tier1_enable_inbound`,
`experimental.tier1_enable_outbound`, `experimental.tier1_connect_interval` and
`experimental.tier1_new_connections_per_attempt`. The node ignores those names
and logs a warning about unrecognized fields, so move them to the `tier1`
section.

### Decode memory limits

`network.decode_memory_limits` in `config.json` sets how much memory a
received borsh message may take up once decoded. Each message kind uses one
of three limits. The node drops a message that goes over its limit. Omitted
fields use these defaults.

| Field | Default | Message kinds |
| --- | --- | --- |
| `low_bytes` | 4 MiB | Small, including handshakes and pings |
| `medium_bytes` | 256 MiB | Medium, including blocks and transactions |
| `high_bytes` | 1 GiB | Large and huge, including state witnesses, state responses and epoch sync responses |

```json
{
  "network": {
    "decode_memory_limits": {
      "low_bytes": 4194304,
      "medium_bytes": 268435456,
      "high_bytes": 1073741824
    }
  }
}
```

Startup requires `low_bytes <= medium_bytes <= high_bytes` and enough
`low_bytes` for the in-memory size of `PeerMessage`. Handshakes need extra
space for fields such as the chain ID. Setting `low_bytes` to the minimum
can prevent connections.

Before the handshake completes, all borsh messages use `low_bytes`. After
that, the header selects the limit. The header is checked against the body
only after decoding, so any message can take up to `high_bytes` whatever its
kind. The limit covers the decoded message and the memory it holds on to.
Concurrent decodes and temporary allocations can raise peak memory above a
single limit. Protobuf is unaffected.

Dropping a message keeps the connection open.
`near_dropped_message_by_type_and_reason_count` reports these drops by header
kind with reason `DecodeMemoryLimitExceeded`, even for a truncated body whose
declared lengths exceed the limit. `near_peer_message_decode_charged_bytes`
shows how much memory successfully decoded messages take up, by size class.

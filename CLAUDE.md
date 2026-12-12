# CLAUDE.md

Guidance for Claude Code working in this fork of jrouter.

## What this is

`jrouter` is a ground-up reimplementation of Apple Internet Router 3.0 in Go. It routes AppleTalk
on local EtherTalk (Ethernet) interfaces and tunnels to remote AppleTalk networks over AURP
(RFC 1504) in UDP, which is how GlobalTalk works.

- Go module path is `drjosh.dev/jrouter` regardless of checkout location.
- `origin` is this fork on GitHub. `upstream` is `https://gitea.drjosh.dev/josh/jrouter.git`
  (Gitea, so `gh` doesn't apply; plain `git fetch upstream --tags` works).
- Upstream's README ("Non-acknowledgements") says the author won't accept LLM/AI-generated
  contributions. Nothing in this fork is meant to go upstream.

## Branches

| Branch | What it is |
|---|---|
| `soft-seed-v0.0.29` | **Deployed.** Upstream tag `v0.0.29` plus the fork changes below |
| `feature/soft-seed-mode` | Old soft-seed work on v0.0.25-era code. History only; don't build from it |
| `main` | Tracks upstream |

Upstream has its own unmerged `more-router-modes` branch with soft-seed. It's written against
the pre-0.0.26 architecture, and its GetNetInfo-Reply check
(`DstNode != 0 || DstNode != 0xFF`) is always true, so replies are never handled. If upstream
ever merges router modes, switch to that and drop the fork's version.

### Fork changes on top of upstream

| Files | Change |
|---|---|
| `router/soft_seed.go`, `etalk_port.go`, `config.go`, `zip.go`, `main.go` | `router_mode: seed / soft-seed / non-seed` per EtherTalk port (see below) |
| `router/aurp.go` (`isSelfDI`) | Drop inbound AURP packets whose source domain identifier equals ours. A peer list that contains our own public name reaches us through hairpin NAT, and self-peering loops routes |
| `router/rtmp.go` | Skip RTMP tuples at or beyond max distance (e.g. distance 31 "notify neighbor", which atalkd sends to poison routes it learned from us). Without this, `UpsertRoute` rejects the tuple and the rest of the packet is dropped |
| `jrouter.yaml` | Documents `router_mode` |

Fixes the old branch carried that upstream now has, so they were dropped: the zone-name
checksum rotation (`atalk.Checksum`, wrong zone multicast addresses), and the AEP Echo Reply
hop count / checksum (`ddp.ExtPacket.Marshal` recomputes a non-zero checksum).

## How it's deployed

jrouter runs as a **soft-seed** router on the same Ethernet segment as netatalk's `atalkd`,
which is the seed router. jrouter bridges that segment to GlobalTalk.

- Both daemons sit on sibling **macvlan** interfaces (bridge mode) on one physical NIC: one for
  atalkd/afpd, one for jrouter's pcap. Frames jrouter injects with pcap don't reach the local
  kernel stack on the same interface, and a macvlan can't talk to its parent, so both need
  their own macvlan. jrouter's `ethernet_addr` must equal its macvlan's MAC.
- jrouter runs natively as a systemd service (not in a container), with host networking. AURP
  is UDP 387 on the LAN-side IP, port-forwarded from the WAN. `local_ip` is set to that LAN IP
  and is used only as our AURP domain identifier.
- `router_mode: soft-seed` with `net_start`/`net_end`/`zone_name` matching atalkd's config.
  The config values are only used if atalkd doesn't answer.
- The host's deployment config (yaml, unit files, network setup) lives in a separate private
  config repo, not here.

### Soft-seed behaviour

`InitializeSoftSeed` runs in `main.go` before a port's `ReadPackets`/`ProcessPackets`/
`SendPackets` goroutines and AARP start (AARP needs the network range). It broadcasts a ZIP
GetNetInfo (source 0.0) via `port.send`, reads the pcap handle directly for the reply (3 tries,
10 s each), then sets `netStart`/`netEnd`/zone and adds the port to the route table. With no
reply, soft-seed seeds with the configured values; non-seed exits. `IsSeedRouter()` gates
`handleZIPGetNetInfo`, so a port that learned its network never answers GetNetInfo itself.
Seed-mode ports still add their route in `NewEtherTalkPort`, as upstream does.

Healthy startup: the journal shows `Soft-seed: Received network configuration ... net-start=<n>`
within a second, and `/status` shows `Router mode: soft-seed (network learned from seed router)`
with no network-conflict warnings. The same network from atalkd's RTMP doesn't conflict: same
range, different route target.

## Build, test, install

Requires CGo (`github.com/google/gopacket` links libpcap); `libpcap-dev` is needed for
`go test ./...` too, because `router` imports pcap.

```sh
go build . && go test ./... && go vet ./...
```

**Production build: static, via upstream's Alpine builder.** The host's own
`go tool mage binary` fails at the static link (Ubuntu's libpcap pulls in libibverbs/dbus), so
use the container. It only builds; nothing runs in Docker afterwards.

```sh
docker compose -f docker-compose-build.yml build build-amd64
docker compose -f docker-compose-build.yml run --rm build-amd64   # -> dist/jrouter_<ver>_linux_amd64
rm -f mage_output_file.go
sudo rm -rf ~/Library   # compose mounts a macOS go-build cache path; on Linux Docker creates it root-owned
```

Install, keeping the previous binary for rollback:

```sh
sudo cp -p /usr/local/bin/jrouter /usr/local/bin/jrouter.v<old>
sudo install -m755 dist/jrouter_<ver>_linux_amd64 /usr/local/bin/jrouter
sudo systemctl restart jrouter
```

Check `jrouter -version`, the journal, `/status`, and `getzones` (netatalk) for clean zone
names. `meta/VERSION` is embedded and shows in the router's NBP `AppleRouter` name, so
GlobalTalk sees the version; leave it at upstream's value.

## Updating to a new upstream release

Upstream refactors heavily between releases; v0.0.26-0.0.29 replaced the DDP types, the
route table and the AURP peer code. Expect to re-apply the fork changes by hand rather than
rebase:

1. `git fetch upstream --tags`, read `git log v<current>..v<new>`.
2. `git switch -c soft-seed-v<new> v<new>`, re-apply the changes in the table above, and add
   tests for anything that changed shape.
3. Build, test, install as above. Push the new branch to `origin`; keep old branches.
4. Update the Branches table here.

## Architecture (v0.0.29)

`main.go` wires it up: load `Config`, open the AURP UDP socket, build the `Router` (route table,
AURP peer table, identity), start the monitoring HTTP server (`/status`, `/metrics`,
`/chatlog/{ip}`), open one pcap handle per EtherTalk port (BPF
`(atalk or aarp) and (ether multicast or ether dst <hwaddr>)`), fetch and resolve peers, then
per port: soft-seed init, `RunAARP`, `RunRTMP`, `ReadPackets`, `ProcessPackets`,
`SendPackets`. Then `AURPInput` and `PeriodicallyAttemptConnections`. Shutdown is context
cancellation on SIGINT/SIGTERM.

- **`atalk/`**: protocol primitives with no router dependency. `atalk/ddp` is upstream's own DDP
  package (`ExtPacket` with `HopCount`, `DatagramLength`, `Checksum`, embedded `ExtHeaderPart`;
  constants like `SocketZIP`, `ProtoZIP`, `NodeBroadcast`, `MaxRouteDistance`). Sub-packages
  `aep`, `atp`, `nbp`, `rtmp`, `zip` marshal and unmarshal their packets. ZIP GetNetInfo-Reply
  unmarshalling isn't implemented upstream; `soft_seed.go` has its own parser. Ethernet/AARP
  framing still comes from `github.com/sfiera/multitalk`.
- **`aurp/`**: AURP encode/decode. `ParsePacket` is the fuzz target.
- **`router/`**: `Router` (`Output`, `Forward`), `EtherTalkPort` (`etalk_port.go`: read loop,
  `ProcessPackets` dispatches to RTMP/NBP/AEP/ZIP by socket, outbox parked on AARP
  resolution; `readyCh` closes once AARP settles an address), `AARPMachine`, RTMP/ZIP/NBP
  responders, and `EtherTalkPeer` for routers seen on the segment.
- **`router/rtab/`**: the route table, a single goroutine fed by command structs. Routes per
  network, best-route selection, zones, observers. Overlapping ranges are rejected and shown as
  a `/status` warning.
- **`router/aurppeer/`**, **`router/aurptab/`**: per-peer AURP state machine (data sender and
  receiver) and the peer table (also the `/chatlog` handler).
- **`status/`**: the `/status` page; components register panels with `status.AddItem` /
  `AddSimpleItem` on a derived context.

## Conventions

- `log/slog` with the `tint` handler; pass `*slog.Logger` down and add context with `With`.
- Packet types use `Marshal() ([]byte, error)` / `Unmarshal...([]byte)`; validate lengths on
  unmarshal and wrap errors.
- Every source file carries the Apache 2.0 licence header.
- Run `gofmt` before committing.

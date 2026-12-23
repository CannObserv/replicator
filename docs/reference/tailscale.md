# Tailscale — the `co-replicator` node

What is specific to **this** node. The general primer — what a tailnet is, tags,
ACL shape, key hygiene — lives in CannObserv/observo's `docs/reference/tailscale.md`,
and archiver's and notifier's copies describe their own nodes. Provisioned for #88
on 2026-09-11; the move's design is
[`docs/plans/2026-09-11-co-replicator-vm-migration-design.md`](../plans/2026-09-11-co-replicator-vm-migration-design.md).

## The node

| | |
|---|---|
| exe.dev VM | `co-replicator` / `co-replicator.exe.xyz`, region `sjc` (`pdx` until the 2026-12-18 restart), 2 vCPU / 8 GiB / 60 GiB (20 until #204, 30 until #372), proxy `private` (port 8000) |
| Tailnet | `cannobserv.org.github`, hostname **`replicator`** |
| Addresses | `100.114.136.20`, `fd7a:115c:a1e0::d430:8815` |
| Node ID | `ndzdyptvG421CNTRL` |
| Tags | `tag:replicator` — single tag, `KeyExpiry: null` (tagged nodes do not expire) |
| Prefs | `CorpDNS: true`, `RunSSH: true`, `AutoUpdate.Apply: false` — off since #131, so the client updates only in a `patching-hosts` maintenance-lane step; `tailscale debug prefs` reads it |

The exe.dev name has the cohort's `co-` prefix (`co-broker`, `co-registrar`); the
tailnet name stays bare, so every broker URL and ACL rule reads naturally.

## What the ACL allows

Replicator is a broker client, a notifier client, an index client, a status client and a provisioner client, plus internet egress. **No rule lists
`tag:replicator` as a `dst` for any port the worker serves** — it binds nothing. Inbound
is the patch cycle's Tailscale SSH alone, below. Admin reach is exe.dev's own SSH to
`co-replicator.exe.xyz` ([ssh destination](https://exe.dev/docs/faq/ssh-destination.md)),
which doesn't depend on the tailnet.

| Rule | Why |
|---|---|
| `tag:replicator → tag:broker:6379` | The bus |
| `tag:replicator → tag:notifier:9000` | The `OnFailure=` handler's alerts, and nothing else (#108, notifier#70). `:9000` only: replicator has no dev process to point at notifier's `:9001` |
| `tag:replicator → tag:index:6333,11434,4318` | SocratiCode's store — Qdrant and Ollama on `co-index` (notifier#57, [INFRASTRUCTURE.md](../INFRASTRUCTURE.md#the-semantic-index-is-co-index--a-store-this-repo-is-a-client-of)) — and, on `4318`, its OTLP collector: this VM's Claude Code sessions export usage telemetry there from the `OTEL_*` block in `~/.claude/settings.json` (#281, CannObserv/index#32). The grant is node-wide, and Ollama and the collector unauthenticated; what keeps a command from aiming the worker at any of the three ports is the fetch destination guard, which refuses the tailnet's `100.64.0.0/10` on every hop (#95) |
| `tag:replicator → tag:status:9000` | Three host units check in with co-status, never the worker: the disk-headroom sensor (#148, status#67, [INFRASTRUCTURE.md](../INFRASTRUCTURE.md#the-hosts-disk-gc-is-the-cohorts-148)), the hourly drift check ([#288](../DEPLOYMENT.md#the-drift-check-288)) and the hourly patch-due check ([below](#the-hourly-patch-due-check-339)) |
| `tag:replicator → tag:provisioner:9000` | The host's daily inventory reading to Provisioner's service (#267, [skills#486](https://github.com/gregoryfoster/skills/issues/486)). A host unit, not the worker: [below](#the-daily-inventory-report-267) |
| The tailnet's `autogroup:member → *:*` | Network reach from members' own devices (watcher#296 D3). Its `ssh` half, admitting `autogroup:member` as `exedev` or `root`, was removed by the owner on 2026-12-04 [stated by the owner] (#284): a member device gets no Tailscale SSH here |
| `tag:co-fleet-operator → tag:replicator:22`, plus an `ssh` accept as `exedev` | The cohort's Tuesday and Friday patch cycles (#271, #367), the one tag that reaches this node. Its operator VM is ephemeral: it joins at launch, once the owner approves it, runs each step as `tailscale ssh exedev@replicator.taild0fb76.ts.net` with `sudo -n`, and is deleted after. Applied 2026-12-01; read from the live policy by Provisioner 2026-12-03, and in this node's netmap 2026-12-15 while the operator VM was joined: one `tcp:22` filter rule and one `ssh` rule accepting `exedev`, both from that VM's addresses alone [measured] (#277). Nothing listens on `tcp:22` here (sshd inactive), so Tailscale SSH is the only way in |

Tailscale SSH needs **both** halves. Peer visibility follows `acls` rules, not
`ssh` rules: without the network rule the node is absent from the peer's netmap,
MagicDNS will not resolve it, and the `ssh` rule is never consulted (archiver#193).

The build phase's `tag:watcher → tag:replicator:22` edge, and `tag:watcher` in the
`ssh` block, came out at #88's decommission (2026-09-12). What this node enforces
is in its netmap, which needs root here: `sudo tailscale debug netmap` (1.104's
`debug watch-ipn` has no netmap flag). **A rule reaches the netmap only while a
device carries its source tag.** Between cycles no `tag:co-fleet-operator` node
exists, and no `autogroup:member` device is a peer — neither rule has a source
device — so `PacketFilter` is `[]`, `SSHPolicy.rules` is `[]` and `tailscale status`
warns that access controls let nobody in (measured 2026-12-03, #271). That is
expected, not a lost grant. While an
operator VM is joined (a cycle Tuesday or Friday, from the owner-approved 12:00 UTC
launch until the run ends), expect a `tcp:22` entry and one SSH rule, sourced only from
`tag:co-fleet-operator`, accepting `exedev`: since #284 it is the only SSH rule this
node can receive. **After a policy edit that touches `ssh`, read
`SSHPolicy.rules` with a source device joined:** the first edit here left it empty,
so nobody had Tailscale SSH, while `tailscale status` looked no different.

Verified 2026-09-11 in both directions: from here, `broker:6379` answers
`-NOAUTH`, while `watcher:22/8000/8001/5432` and `broker:22/9000` are filtered;
from `broker`, `replicator:22/8000/8001` are filtered. Verified 2026-09-23 for the
notifier rule: `notifier:9000/health` answers `"environment":"production"` and
`notifier:9001` times out, which is a filtered port, not a refusal. Verified
2026-09-24 for the index rule: `index:6333` and `index:11434` accept a TCP
connection, and `index:22` is filtered — notifier#57 D13's edge is gone. Verified
2026-10-27 for the status rule: `status:9000/health` answers `"environment":"production"`,
and `status:9001` and `status:22` time out (filtered). Measured 2026-12-02 for the
provisioner rule: `provisioner:9000` accepts a TCP connection and `/health` answers
`"status":"ok"`. No ACL source is readable from here, so the row is from the connect.
Measured 2026-12-03 for the collector port: an empty JSON export to
`http://index:4318/v1/logs`, with no credential, answers `200` [measured].

## The daily inventory report (#267)

Provisioner's executor plans no host whose newest reading is over 36 h old, so
`patching-hosts-report.timer` (11:40 UTC daily, up to 5 min late at a fixed offset,
`Persistent=true`) starts a root oneshot that sends one to `http://provisioner:9000`.
The knob's `report` line names it, and its `at 11:40` sets the time (#322, skills#753):
20 min before the cycle's 12:00Z launch, so its plan reads a report minutes old, not
up to a day. `install-report.sh` renders the units
([report.md](../../skills/patching-hosts/references/report.md)). Its key is
`/etc/patching-hosts/inventory-key`, root's, `0600`, handed over by `LoadCredential=`.

**It runs the main checkout's `skills-vendor/` copy of `report.sh` as root.** No
release can stand in, since `git archive` drops submodules. `exedev` already has
`sudo`, but auto mode declines an agent's `sudo` writes. An edit to that copy would
bypass the refusal, so the main checkout changes only by
`git pull --ff-only && git submodule update`, which is also how a merged bump
reaches the unit: `pull` alone keeps the old copy. Then check the units, always with
the main checkout's copy and knob, from any directory:

```bash
P=/home/exedev/replicator
sudo bash $P/skills-vendor/gregoryfoster-skills/skills/patching-hosts/scripts/install-report.sh \
  --host co-replicator --config $P/.skills/patching-hosts --check
```

Exit 1 is a changed template, `report` line or path: re-run that command without
`--check`. **Never re-run a worktree's copy:** `ExecStart=` pins whichever copy ran, so
root's daily unit would follow a worktree that is later deleted.

## The hourly patch-due check (#339)

`patching-hosts-due.timer` (hourly at `:00:30`, enabled 2026-12-16) starts a root
oneshot that checks in to co-status monitor `co-replicator-patch-due`. It reports
`ok`/`due`, or an alert when a window closed with no run since
([due.md](../../skills/patching-hosts/references/due.md)). The id is the knob's
`patch-due` line. It never starts a run. Its key is
`/etc/patching-hosts/status-checkin.key`, a `root:root 0600` copy of the tenant key
the drift check sends, handed over by `LoadCredential=`. Like the report, it runs
**the main checkout's** `patch-due.sh`, so the same pull-only rule holds;
`install-due.sh --check`, with the main checkout's copy and knob, says whether the
units are current.

**Enabling the timer runs it at once.** `OnBootSec=5min` has long passed on a running
host, so `enable --now` checks in a second time, straight after the hand start
(skills#783). Harmless, since check-ins are idempotent.

## The path to the broker, measured

**Relayed through DERP(sfo), and accepted as the steady state** (#416, operator,
2026-12-23). `tailscale status` names the path: `relay` means DERP, `direct` that no
relay is in the way.

```
100.97.91.19  broker  tagged-devices  linux  active; relay "sfo"
```

- **Why:** since the 2026-12-18 restart, which probably moved these VMs [derived], `co-broker`, this node and
  `co-processor` share one public address
  ([broker#219](https://github.com/CannObserv/broker/issues/219)), and the NAT there
  doesn't hairpin: two UDP sockets on this host couldn't reach each other's public
  mapping (measured 2026-12-23; one VM, so a NAT could still treat two differently).
  The old site's shared address did hairpin, which is
  what `direct` was until then. No Tailscale setting on this node brings it back.
- **UDP isn't blocked.** `status`, behind another address, went direct on 2026-12-23.
  A first `tailscale ping` can still answer over DERP before the direct path forms.
- **The risk is a stall, not the latency.** `tailscale ping` reads 1–2 ms through
  DERP(sfo). At the old site it read 17–18 ms through DERP(sea), then 1 ms direct. On 2026-12-22 the worker lost the
  broker for about a minute: first failure 12:43:48Z, every loop recovered by 12:44:48Z,
  through its own backoff and with no restart.
- **No alert on a relayed path:** it would fire permanently. A second stall traced to
  the relay reopens the question; a
  [Tailscale peer relay](https://tailscale.com/docs/features/peer-relay) is the option
  held in reserve, untested here.

Measured from this node with the service live, as the `replicator` ACL user:

| Date, path | Client | | n | min | p50 | max |
|---|---|---|---|---|---|---|
| 2026-12-23, DERP(sfo) | raw socket | Cold: fresh TCP + `AUTH` + `PING` | 30 | 3.16 | **4.26** | 12.38 ms |
| | | Warm `PING` | 100 | 0.93 | **1.41** | 4.08 ms |
| | redis-py | Cold, name lookup included | 30 | 5.40 | **7.50** | 19.09 ms |
| | | Warm `PING` | 100 | 0.99 | **2.01** | 9.78 ms |
| 2026-09-11, direct | not recorded | Cold: fresh TCP + `AUTH` + `PING` | 6 | 3.96 | **4.05** | 10.48 ms |
| | | Warm `PING` | 30 | 0.44 | **0.47** | 0.56 ms |

Warm, the relay costs 3 to 4 times the direct figure, whichever client the 2026-09-11 run
used. The cold rows depend too much on the client to compare.

The worker's own boot line shows the same difference. The `content.fetch-policy` replay,
for 500 to 512 messages, took a median **46 ms** over 97 direct starts (2026-09-11 to
2026-12-18) and **70 ms** over the 21 relayed ones since. From the old watcher VM
(`lax`), over DERP(sea) at 36–40 ms, it took 333 ms.

## Identity survives a reboot — and what the boot taught the floor check

Rebooted four times on 2026-09-11, once before any traffic and three times with
the service enabled. Every time: the same node ID, addresses and tag;
`replicator` back and active with `NRestarts=0` within ~4 s; the path to
`broker` direct again. The path held through every boot up to 2026-12-15; since the
2026-12-18 restart it comes back [relayed](#the-path-to-the-broker-measured).

The three service boots measured what `After=tailscaled.service` does and does
not buy the floor check. Offsets are from tailscaled starting:

| Boot | tailscaled Running | `check_redis_floor.sh` | Result |
|---|---|---|---|
| `After=` only | +1.65 s | +0.73 s | `UNVERIFIED` — `No address associated with hostname` |
| + a wait for the tailnet address | +0.61 s | +0.80 s, address already local | `UNVERIFIED` — same error |
| + the floor check retrying (#88) | +1.65 s | retried, +1.76 s | `broker reachable after 1s`, 7.0.15 meets the floor (Redis, before broker#85) |

`No address associated with hostname` is `EAI_NODATA` — the cohort's `Error -5`
— and it is an *answer*: MagicDNS is up but does not yet return `broker`.
`After=` orders only against tailscaled starting, and the second boot proved an
address wait guards the wrong thing, since the address was local while the name
still failed. So the check retries the dependency itself, for
`REPLICATOR_REDIS_FLOOR_WAIT` ([DEPLOYMENT.md](../DEPLOYMENT.md#environment-variables)). It is
notifier#43's R1 on the name side: that reboot measured a 2.4 s margin for a
bind and warned it could invert; this one was ~0.2 s for a lookup, and did. The
worker itself was never affected — its backoff absorbs a slow tailnet.

## DNS: two names, two resolvers

exeuntu ships no system resolver here — `systemd-resolved` is `not-found`, and
masked on `co-broker` and `co-registrar` — so tailscaled runs in direct mode:
`tailscale up` rewrote `/etc/resolv.conf` to MagicDNS (the original,
`nameserver 1.1.1.1`, is at `/etc/resolv.pre-tailscale-backup.conf`), and that
survives reboots. **Every** lookup on this host goes through tailscaled, public
names included — the cost notifier#43 D8 accepted. exe.dev writes the VM's own
names into `/etc/hosts`:

```
replicator     -> 100.114.136.20   (MagicDNS)
co-replicator  -> 10.42.0.42       (/etc/hosts)
broker         -> 100.97.91.19     (MagicDNS)
```

A check that reaches this host by one name says nothing about the other. For
the tailnet, the honest check is `tailscale ping` or a name lookup from the peer.

**`CorpDNS` must be true.** It can be false while `tailscale status` looks
healthy — every name lookup then fails with `Error -5`, which is how archiver#193's
cutover took down three services at once:

```bash
tailscale debug prefs | grep CorpDNS     # must be true
sudo tailscale set --accept-dns=true     # if it is not
```

## Joining — the setup script as it ran

`new --setup-script` cannot be re-run on demand, and it runs before any admin
path exists. It is **not** first-boot-only, whatever `exe-setup.service`'s
description says: the unit is gated on `ConditionPathExists=/exe.dev/setup`, and
on this node the script ran on all six boots through 2026-09-28 (its `tailscale
up` and both `shred`s are in each boot's `journalctl -u exe-setup`), although the
trap below shreds the file and the unit's `ExecStartPost=` removes it. exe.dev
puts it back before each boot (#122, CannObserv/notifier#93). This is what created this node (key redacted),
passed inline over `POST https://exe.dev/exec` with `\n` escapes:

```bash
#!/bin/bash
set -euo pipefail
trap 'sudo shred -u /run/ts.key 2>/dev/null; sudo shred -u /exe.dev/setup 2>/dev/null; true' EXIT
exec >>/home/exedev/setup.log 2>&1 || exec >>/tmp/setup.log 2>&1
date -u
sudo install -m 600 /dev/null /run/ts.key
echo -n <tskey-auth-…> | sudo tee /run/ts.key >/dev/null
sudo systemctl enable --now tailscaled
sudo tailscale up --auth-key=file:/run/ts.key --hostname=replicator --ssh --accept-dns=true
echo setup-done
```

- **The trap comes first.** Under `set -e` a failing `tailscale up` aborts the
  script; archiver#193's did, and its key survived in `/exe.dev/setup` and the
  journal because the shred came after. Here the shred is unconditional, and it
  covers `/exe.dev/setup`, which holds the script — key included.
- **The key never touches an argv.** `echo` is a builtin; `sudo tee` sees only
  the path. The request body was built in a `0600` file and shredded after the
  POST.
- **A single-tag, pre-approved, non-ephemeral key, minted before the first join.**
  A tagged key applies its whole tag set, and tags bind at device registration:
  re-tagging later takes `tailscale logout` and a fresh `up`.

## Tailscale SSH journals your command line

Every command run over `tailscale ssh` is logged into **this node's** journal,
argv and all (`tailscaled: ssh-session(…): starting non-pty command: … --cmd=…`).
Since #284 the only such commands are the patch cycle's, from its operator VM.
**Never put a secret in a `tailscale ssh` command line** — send it on stdin:

```bash
# from the operator VM: no member device has Tailscale SSH here
tar -cf - <files> | tailscale ssh exedev@replicator 'tar -C <dest> -xf -'
```

#88's residue audit found its own `grep` pattern in the journal that way; the
build that followed moved every key and env file over stdin for this reason.

## What this host does not run

- **A broker.** `valkey-server` is installed for the integration tests that spawn
  their own, with its service **masked**; the bus is `co-broker`. `valkey-tools`
  stays manually installed (`apt-mark manual`): it carries `valkey-cli`, the floor
  check's client, and a check with no client skips (#256). `valkey-redis-compat`
  stays uninstalled: it replaces `redis-server` and `redis-tools`, and the broker
  refuses it. Those two were purged 2026-11-28 (#256): one engine on the host.
- **A SocratiCode store.** No Qdrant, Ollama or Docker here — `docker.service`
  is disabled; the index is `co-index`'s shared Qdrant (notifier#57). What runs
  here is the client: the plugin's MCP server under a user-installed Node, and
  the capped driver ([COMMANDS.md](../COMMANDS.md#socraticode--the-shared-index-on-co-index)).
- **Anything listening on the tailnet.** Loopback carries exe.dev's own
  `shelley.socket` (`127.0.0.1:9999`) — relevant to the fetch trust question in #89.

## Token vocabulary

| Token | Direction | Where |
|---|---|---|
| Tailscale **auth key** (`tskey-auth-…`) | this VM → joins the tailnet | spent at join, never copied here; its copy in the old host's repo `.env` (`TAILSCALE_KEY_REPLICATOR`) went with that checkout at #88's decommission |
| exe.dev **API token** (`exe1.…`) | agent → `POST https://exe.dev/exec` | repo `.env` as `EXE_API_TOKEN`; scope `new`/`ls`/`whoami`, no `rm` |
| Redis password (inside `REPLICATOR_REDIS_URL`) | worker → broker, as the `replicator` ACL user | `/etc/replicator/.env`, unit-scoped |
| Notifier tenant key (`nk_…`) | `OnFailure=` handler → `notifier:9000/api/v1/dispatch`, as `X-API-Key` for tenant `replicator` | `/etc/replicator/.env` as `REPLICATOR_NOTIFY_TOKEN`. Minted by notifier's operator, never handled by an agent (#108) |
| Inventory key | `patching-hosts-report.service` → `provisioner:9000`, for `vm` `co-replicator` | `/etc/patching-hosts/inventory-key`, root `0600`. Minted by Provisioner's service, installed by the owner, never created, read or printed by an agent (#267) |
| GCS service-account keys | worker, the deploy's `scripts/co-pypi.sh`, `gcs`-marked tests | `/etc/replicator/*.json`, `root:replicator 0640` (since #202; `exedev` reads them as a member) |

Independent secrets for independent hops: a tailnet key never authenticates a
Redis connection, and the Redis password is not what gets a host onto the tailnet.

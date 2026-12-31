---
title: Fetch through a proxy service — a second route out, chosen by Archiver
date: 2026-12-31
status: approved by the operator 2026-12-31, with the seven decisions marked (operator); not built
issue: "#451 (follows #385, #384, #390, #446, #138, #95; epic #154; charter change CannObserv/cannobserv#954)"
---

# Fetch through a proxy service

## Intent

Some sites refuse this host's address. YouTube does (#385), and others may. The cohort will run a
**proxy service** on its own VM, holding connections to proxy providers. This is Replicator's half:
how a request for such a site leaves through that service, and what the service has to do for it.

**The rule the rest serves:** when Archiver says a host needs a route, a command for that host goes by
that route, or fails. It never falls back to a direct request.

Inputs: the brief (issuecomment-8237015831), its corrections (issuecomment-8240166203), and the
cohort charter, CannObserv/cannobserv
[`docs/BOUNDARIES.md`](https://github.com/CannObserv/cannobserv/blob/main/docs/BOUNDARIES.md).

### Goals

- Fetch, browser fetch, capture and media can each use a named route.
- The destination guard still checks every address before anything is sent (#89, #95).
- A refusal by the proxy can't be mistaken for a refusal by the site.
- The worker holds no provider's credentials and knows no provider's name.

### Non-goals

- Choosing a provider, or its cost. That is the new service's design.
- Rights and platform terms (CannObserv/archiver#410, question 8). They come before any large batch.
- Making YouTube work. It also needs a JavaScript runtime and the `yt-dlp-ejs` scripts (#385).
- Changing how a direct request is made.

### What would make this a failure

- A command for a routed host reaches it from this VM's own address, silently.
- The worker changes routes on its own to get past a refusal.
- A provider's exit alters bytes and we file them as the site's.

## Today

| Path | Opens its connections in | Dials the address it checked? |
|---|---|---|
| Plain fetch | httpx, `fetch_wiring.py` | No: httpx looks the name up again |
| Media download | httpx, `media_wiring.py` | No, the same |
| Browser fetch and capture | `SocksGuard`, `browser_egress.py` | Yes |
| yt-dlp | `SocksGuard`, from `media_youtube.py` | Yes |
| Certificate repair, plain fetch only | `ChainCompleter`, `tls.py` | Yes for the site's certificate; no for the issuer's |

[read at `59c7e55`; a search for every client and socket opened in `src/` found no sixth]

## Evidence

Measured on loopback with httpx 0.29.0 and httpcore 1.0.9. Nothing left the host.

| Probe | Result |
|---|---|
| httpx's `proxy=` with an `https` URL | Sends `CONNECT site.test:443`: the name, never an address |
| httpx's `proxy=` with an `http` URL | Sends the proxy `GET http://site.test/path?token=1`: the whole URL, in the clear |
| httpcore with our own code opening the connection | `CONNECT 203.0.113.9:443`, and TLS still verified against `site.test`; a wrong name was refused |
| Two requests on one client | One tunnel: the second reused the first's |
| The proxy answers 503 to `CONNECT` | `httpx.ProxyError`, a `TransportError` |

Read on the providers' own pages, with the operator's go (2026-12-31):

- **Bright Data, SOCKS5:** ["Requests sent with explicit IPs or local IP resolution, are blocked"](https://docs.brightdata.com/proxy-networks/socks5).
- **Oxylabs, SOCKS5:** [`socks5` "passes an IP address already resolved on your side"](https://developers.oxylabs.io/products/proxies/residential-proxies/protocols).
- Neither page says how plain `CONNECT` treats a bare address, or how long one exit lasts. Both
  limit target ports.

## Approaches

**Which channel carries the route's name**

| | Policy stream **(chosen)** | Each command |
|---|---|---|
| Fields | One, on `FetchPolicyState`. Archiver alone sends it | One on each of three commands. Watcher has to carry it for `content.fetch` |
| Suits | A standing choice for a host. The charter puts those on a config/state stream | A one-off |
| Weak point | A policy missed at boot reads as "no route" until Archiver's next republish, at most 5 minutes | Every sender has to get it right |

**Which protocol**

| | HTTP `CONNECT` **(chosen)** | SOCKS5 |
|---|---|---|
| Carries the route, the exit, the token and the site's name | A header each | All packed into one username of up to 255 bytes |
| Says why it refused | A status and a header | One byte |
| New dependency | None | `socksio`, for httpx |

**What the worker asks the proxy to dial**

| | Trade-off |
|---|---|
| The checked address only | Our check always covers what is dialled. Rules out a provider that takes names only |
| The name only | Works everywhere, but the far end looks it up again |
| **Both (chosen)** | The address is the target and the name rides in a header. The service uses the address wherever the provider takes one |

## Decisions

### 1. Archiver names the route on the policy stream (operator)

`FetchPolicyState` gains `route`, optional. No route means a direct request, as today.

- **A tombstone may carry a route.** Archiver publishes a suspended host as `revoked` [read]. If that
  dropped the route, commands already queued would go direct. `revoked` keeps its meaning, "no
  explicit spacing". Only a frame without a `route` clears it.
- **A malformed name must still decode.** If co-core rejected the frame, the worker would skip it and
  go direct. The canonical class takes any string, the `Emit` class enforces the form, and the worker
  answers a name it can't use with `route_unknown`.
- **The form:** 1 to 63 of `a-z`, `0-9` and `-`, starting with a letter or digit. It names a purpose,
  such as `video-us`, never a provider.
- **Archiver bumps `generation` when the route changes.** Without that, every worker skips the frame.

### 2. The route is chosen once per delivery, and covers everything it opens

googlevideo's many hostnames can't each have a policy, and its URLs are commonly tied to the address
that asked for them [not verified]. So the route comes from one host per command:

| Command | The route is looked up under |
|---|---|
| A YouTube name `hold_key` knows | `www.youtube.com`, as holds are (`hold_key`) |
| A TVW or Invintus recording | `api.v3.invintus.com`, the first host it asks. `tvw.org` itself is never contacted |
| Anything else | the host in its URL |

- **Names outside those rows need a route of their own.** `music.youtube.com` and `youtube-nocookie.com`
  aren't among `hold_key`'s YouTube names, and a command naming a file on `m-download.invintus.com` is
  looked up under that host.
- **Fetch and media check every request they make,** redirects included. A host with no route of its
  own is reached by the command's route. A host whose route differs is refused, `route_refused`. So a
  direct command redirected onto YouTube stops there.
- **A render** uses its page's route for everything the page loads. If a direct render ends on a routed
  host, nothing is stored and it closes `route_refused`, though that one request has gone out.
- **A direct page's own parts stay direct (operator),** such as an embedded YouTube player. Leaving it
  out would change captures, and could report watched pages as changed on the day a route is set.

### 3. One exit at a time

The worker makes a random 32-character token and sends it on every connection of a delivery. The
service keeps one token on one exit, and each reply names that exit by an opaque id.

- **The worker compares the ids.** If one changes under the same token, it treats that as a lost exit.
  So a service that forgets a token, after a restart for example, can't swap exits unnoticed.
- **A routed delivery gets its own httpx client,** closed when it ends. A shared pool would hand its
  tunnel to the next command.
- **Within a delivery, a new token only follows a failed way out** (decision 7). A retry after the
  site's own error keeps the token.
- **Every redelivery makes a new one,** because the worker keeps nothing between deliveries. So a fetch
  or capture the site answered 429 or 503 may come back from another exit. Its spacing, escalation and
  `Retry-After` still apply, since they are per host.
- **In media, an in-handler retry after a failed way out makes a new token.** A plain download then
  resumes what it has. A YouTube command starts again from its lookup, since the old URLs may be tied
  to the old exit, and continues a matching partial file as a redelivery does. Today yt-dlp gets no
  in-handler retry, so that is new. Without it, one blip would delete the scratch and wait 4 h 10 m.

### 4. The worker sends the checked address, and the name beside it (operator)

```
CONNECT 142.250.72.14:443 HTTP/1.1
Host: 142.250.72.14:443
Proxy-Authorization: Bearer <token>
Proxy-Route: video-us
Proxy-Exit: 5f2c9a…
Proxy-Target-Name: www.youtube.com
```

- **The address is the target, not the name,** so a service that ignores the extra header still dials
  what was checked.
- **All of a name's addresses are checked, and at most three are tried,** IPv4 first.
- **What remains:** where a provider takes only names, its exit looks the name up again. A hostile
  site could then point it at the exit's own network. It can't reach ours, but only because the
  service always goes through a provider. That is requirement 5 below.

### 5. A route carries https on port 443 only (operator)

On plain `http`, an exit can read and change the bytes, and we would file them as the site's. A
routed command whose URL isn't `https` on 443 closes `route_refused` before anything is sent, and so
does a redirect to one. Allowing `http` later is compatible; withdrawing it wouldn't be.

### 6. One dialler, used by every routed path

A new module checks the destination, opens the tunnel, and returns a stream or a typed failure.
httpx, `SocksGuard` and `ChainCompleter` use it for routed deliveries. Direct ones keep today's code.

- **It is the only code that connects to the proxy.** The guard needs no exemption: it checks the
  site's address, never the hop's. A command that names the proxy's own address is still refused as
  a tailnet address.
- **Certificate repair:** the site's certificate is read through the route. The issuer's is fetched
  directly, because it comes from a certificate authority, usually over `http`, and is checked by
  signature. That fetch is refused if the authority's host has a route itself. Chromium does its own
  repair through `SocksGuard`, where the `http` half is refused, so a routed site with an incomplete
  chain works on plain fetch and fails in the browser.
- **Name lookups still happen here,** before the tunnel opens.

### 7. Refusals

**The site answers inside the tunnel. Anything before the tunnel opens is the proxy's.** Because every
route is `https`, nothing between can forge the site's answer. The worker decides on the
status and the exit id, never on text.

| The proxy answers | Means | The command |
|---|---|---|
| `200` | The tunnel is open | goes on |
| `403` | This route won't carry this host | closes, `route_refused` |
| `404` | No such route | closes, `route_unknown` |
| `407` | Our token is wrong | waits; logged at ERROR |
| `410`, or a changed exit id | This exit is gone | waits; the next try gets a new one |
| `502` | The provider couldn't reach the site | tries the next address, then waits |
| `503`, `504`, anything else, or no answer | The way out is down | waits |

"Waits" is a transient failure: no fact, no dead letter, no direct request. Fetch comes back at the
reclaim (60 s by default). Media tries again after 30 s and 120 s, then after 4 h 10 m.

The reply also carries `Proxy-Dialed` (`address` or `name`), `Proxy-Exit-Id`, and on a failure
`Proxy-Reason`, one short line. The worker logs all three.

**Two new tokens,** both terminal, on `fetch_failed`, `capture_failed`, `media_failed` and a media
output:

- **`route_unknown`:** the route doesn't exist, its name is malformed, or this worker has no proxy
  configured. Fix the route or the host, then send a new command. Same shape as `credential_unknown`.
- **`route_refused`:** the route exists but can't carry this request: the provider won't take the
  host, the URL isn't `https` on 443, or a redirect needs another route.

**In the browser and yt-dlp,** a dead proxy looks like an unreachable site. `SocksGuard` therefore
remembers a route failure, as it remembers a refused destination.

- **A render whose way out failed** (`407`, `410`, `503`, `504`, no answer) fails whole and waits. A
  page that lost its proxy halfway must not be stored as the page.
- **A render where one address failed** (`403`, `502`, or a port other than 443) goes on without that
  part, as it does today. If it was the page itself, the table decides.
- **A refused destination fails a yt-dlp run first,** even one that exits 0, as it does today.
- **Otherwise a run that exits 0** stands, whatever route failure it recovered from.
- **A run that fails** is then read in this order: a refusal by YouTube, which sets the hold; a way out
  that failed or a `502`, which waits; a `403`, which closes `route_refused`; then today's rules.

**After the `200`,** a cut tunnel looks like the site closing, and the worker treats it as one. If the
exit has died, the next connection says so. A certificate that fails verification closes as it does
today, and its `detail` names the route.

### 8. Spacing per host, holds per host and route (operator)

- **Spacing, escalation and `Retry-After` stay per host,** across routes: the site sees the total.
  Invintus's floor and download slot don't change.
- **A hold covers one host on one route.** The direct hold keeps its file, `<host>`. A routed one is
  `<host>@<route>`, and `@` can't appear in a hostname. How holds end doesn't change (#446).
- **A hold covers the whole route,** not one exit. Otherwise a new exit would be a way round it.
- **Only Archiver changes a route.** A refusal closes media with `origin_refused` and a hold on that
  route. Fetch and capture still set no holds (#390): a 403 closes `http_status`, and a 429 or 503
  waits. Every fact names the route, but a waiting command publishes none, as today.

### 9. A standing hold closes the gap at boot

A worker that missed the policy would think a routed host is direct. So when a host gets a route, the
operator also holds its **direct** route, with a file that never expires:

- **A missed policy** then closes the command `origin_refused`, with nothing sent.
- **A rollback** to a worker that doesn't know routes also refuses. It ignores the new field but reads
  the same file.
- **It needs no code:** a hand-written file already holds a host until it is removed [read,
  `holds.py`].
- **The file is named as the hold is keyed:** `www.youtube.com` for YouTube, `api.v3.invintus.com` for a
  TVW recording. One named `youtu.be` is never read.
- **It doesn't cover redirects on a fetch,** because holds check only the host the command names
  (#390). During the gap, or after a rollback, a fetch redirected onto a routed host goes direct. Media
  checks every hop.

The cost is that commands arriving in those few minutes close, and have to be sent again. Turning a
missed policy into a wait would mean telling "no route" from "not heard yet", which the stream can't.

### 10. The facts name the route (operator)

`blob_available`, `fetch_failed`, `capture_stored`, `capture_failed`, `media_stored` and
`media_failed` gain `route`, optional. It is the route used or refused, and empty for a direct
request. It can't be worked out later, and it tells Archiver which route a site refused. The exit
token goes to the journal, not to the fact.

### 11. How the worker reaches the proxy (operator)

| Setting | Holds |
|---|---|
| `REPLICATOR_PROXY_URL` | `http://<host>:<port>`, nothing else |
| `REPLICATOR_PROXY_TOKEN_FILE` | The path of the shared token: `/etc/replicator/proxy-token`, owned by `replicator`, mode `0400` |

- Both or neither. One alone fails the boot, and so does a malformed URL or an unreadable token. A
  proxy that is down doesn't.
- **The token gets its own file, not a line in `/etc/replicator/.env`.** A tailnet grant lets this VM
  connect, but the VM is also the development workspace, and a session there shouldn't spend on paid
  connections. `scripts/load_env.sh` loads that `.env` into every session, and `exedev` is in the
  `replicator` group. This stops accidents, not someone using `sudo`.
- **The worker reads the token as it starts, not in `Settings`,** so loading the settings never needs the
  file. A dev session gets both settings from that `.env` and can't read the token, so a local worker
  has to unset both.
- The hop is plain HTTP, because the tailnet encrypts it.
- `worker ready` reports `proxy: configured` or `disabled`.

## The charter's three tests

| Test | Answer |
|---|---|
| 1. Durable history per resource? | **No.** The route is held in memory and rebuilt by replay. The exit token lives for one delivery. Hold files exist already; one gains a route in its name |
| 2. Coordination only the fetcher can see? | **Partly.** Spacing and holds are, so they stay here. Which route a host needs isn't, so Archiver decides it |
| 3. Sayable without domain words? | **Yes.** A route is a network fact. Replicator compares its name and passes it on, and reads no meaning into it |

It also opens no way in. The worker still listens on no port but loopback, and the new connection is
the one the cohort charter allows by name. The annex, `docs/contracts/replicator-boundaries.md`, is
updated with this doc.

## Order of work

An older worker ignores the new field and goes direct, so the worker ships before Archiver sends one.

1. **co-core:** `route` on `FetchPolicyState` and on the six facts (CannObserv/cannobserv).
2. **Replicator, the shared half:** the dialler, plain fetch, certificate repair, the policy map,
   holds, tokens, facts and settings. It ships switched off, since nothing names a route.
3. **Replicator, the browser and media,** `SocksGuard` and yt-dlp included.
4. **The proxy service** (CannObserv/proxy) exists, with the tailnet grant and the token installed.
5. **Archiver:** a route per host, and `generation` bumped when it changes.
6. **Per host, by the operator:** the standing hold, then the route, then one approved request.
7. **YouTube:** the JavaScript runtime, `yt-dlp-ejs`, and the media contract's YouTube section.

Steps 2 and 3 are one issue each here. Steps 1, 4 and 5 belong to other repos and are filed on the
operator's word.

### Contract changes, made with the builds

| Document (tokens of 10,000) | Change |
|---|---|
| `content-fetch-outcome-reference.md` (9,895) | Two tokens, `route` on both facts. Trim first |
| `content-fetch-issuer-reference.md` (9,466) | What a routed host refuses |
| `content-capture-issuer-contract.md` | Two tokens, `route` |
| `content-media-issuer-contract.md` (9,970) | Two tokens, `route`; at step 7 the YouTube section, its MUST NOT line and the "not today" note. Trim first |
| `content-media-issuer-reference.md` | Which hold a YouTube refusal sets |
| `POLITENESS.md`, `ENVIRONMENT.md`, `INFRASTRUCTURE.md`, `tailscale.md` | Holds by route, the settings, the hop, the grant |
| `STREAMS.md`, `ARCHITECTURE.md` | `route` on the policy stream and the facts; the new module |
| `DEPLOYMENT.md`, `COMMANDS.md` | The token file, a rollback with routes set; unsetting the proxy for a dev worker |
| `replicator-boundaries.md` (9,879) | "Designed" becomes built |

New tokens and guidance have to be announced on the issuers' trackers. That needs the operator's word.

## Left to the builder

- **How httpx is given the dialler.** Its transport has no public setting for it. The probe replaced
  the private `_pool`; writing a small transport over httpcore avoids that. Pin whichever with a test.
- **The hold's file name.** `HoldBook` refuses `@` in a name today, and `held()` reads a refused name as
  "not held". Widen the pattern with the route, keep the whole name within 255 bytes, and test that a
  routed hold is read back.
- **Two kinds of stream.** httpcore wants its own type and `SocksGuard` uses asyncio's. Share the
  request and reply code, and keep the two adapters thin.
- **The time allowed to open a tunnel.** Start at 20 s, inside the command's deadline, and check it
  against Chromium's and yt-dlp's own limits.
- **The one `get_secret_value()` call** that `tests/test_boundaries.py` allows (#216) has to admit the
  proxy token, by name.

**Tests that matter most:** a routed host is never dialled directly, on each path and when the proxy
fails each way in decision 7; a tombstone keeps its route; two deliveries never share a tunnel; the
token appears in no log line, fact or error.

## Known limits

- An embedded player on a direct page still loads directly, even from a routed host (decision 2).
- A render redirected onto a routed host is discarded, but the request has already gone out.
- A fetch or capture redelivered after the site's 429 or 503 may use another exit (decision 3).
- A tunnel cut after it opened can't be told from the site closing, so a page could lose one part to it.
- A routed site with an incomplete certificate chain fails in the browser.
- A page fetched through a route sends its pictures and scripts through it too, at the provider's
  price.
- A provider sees which hosts we ask for, when, and how much. It doesn't see URLs or content.
- Addresses are looked up here, so a site may give us servers near this VM and not near the exit.

## Not verified

- That any provider's exits get past YouTube's challenge. Only downloads from an ordinary connection
  are known to have worked [stated, CannObserv/archiver#410].
- That googlevideo URLs are tied to the address that asked for them.
- How long a provider keeps one exit, whether any keeps it for 4 hours, and whether each tells its
  client which exit it used. Requirements 8 and 9 depend on that.
- How any provider treats a bare address over `CONNECT`, or whether it accepts YouTube as a target.
- Whether Playwright's bundled Node can serve yt-dlp.
- A `CONNECT` over the tailnet, or through any real proxy: every probe here was loopback.
- Chromium's and yt-dlp's behaviour when `SocksGuard` waits on a slow tunnel.

## Notes for later issues

**For #369** (Drive sources): it will add another way out. Either give that client the dialler, or say
that a Drive source never takes a route.

**For #64** (WACZ): a WACZ capture runs in the same browser, so a route covers it. The archive should
record the route as the facts do.

**For #154:** two build issues are owed here, and one each in CannObserv/cannobserv,
CannObserv/archiver and CannObserv/proxy. `REPLICATOR_PROXY_*` and the grant are the operator's.

**For #385** (closed), carried to step 7: a YouTube `full` needs about twice its largest file in
scratch space, and the boot check sizes for TVW.

---

## Requirements on the proxy service

The design of [CannObserv/proxy](https://github.com/CannObserv/proxy) starts here. **MUST** is what Replicator's half depends on.

**The connection**

1. It **MUST** speak HTTP/1.1 `CONNECT`, over plain HTTP, on one tailnet port, and open nothing else
   but a health check. It **MUST** refuse every other method: no request is ever forwarded in the clear.
2. It **MUST** require the shared token in `Proxy-Authorization: Bearer`, and answer `407` without it.
   Replicator is the only caller, and the tailnet grant admits only its VM.
3. It **MUST** accept port 443 and **MAY** refuse all others.

**The route**

4. `Proxy-Route` names the route. The service resolves it from its own config to one provider
   connection, and holds that provider's credentials. An unknown name is `404`. It **MUST NOT** pick
   another route instead, for any reason.
5. **It MUST always go out through a provider, and never dial a site itself.** Replicator's
   destination check relies on this. A route with no provider behind it is `503`.
6. The target is an address Replicator has already checked. The service **MUST** dial that address
   where the provider accepts one. Only where it doesn't may it send `Proxy-Target-Name`. Which of the
   two is set per route, and `Proxy-Dialed` says which was used.
7. It **MUST NOT** look the name up itself.

**The exit**

8. Every connection with the same `Proxy-Exit` **MUST** leave by the same exit address for 4 hours
   from the first one, however long the gaps between them.
9. Every `200` **MUST** carry `Proxy-Exit-Id`, an opaque id that changes if the exit does. If the exit
   is lost, new connections for that token **MUST** get `410`, never another exit.
10. Different tokens **SHOULD** get different exits, but needn't.

**Failures**

11. It **MUST** answer `200` only once the provider has reached the site.
12. It **MUST** use the statuses in decision 7. `403` and `404` close commands for good, so it
    **MUST NOT** use them for anything that might pass: a provider that is down, out of credit or
    over its quota is `503`.
13. It **SHOULD** explain a failure in `Proxy-Reason`, one short line for Replicator's log. It **MUST
    NOT** contain a credential.
14. It **MUST NOT** retry a site on its own, or space requests. Politeness is Replicator's.

**The traffic**

15. It carries bytes without reading, changing or keeping them. It **MUST NOT** intercept TLS.
16. It **MUST** hold a tunnel open for 4 hours and 12 GiB, and **MUST NOT** cut one that is idle for
    less than 5 minutes.
17. It **MUST** serve several tunnels at once for one token: yt-dlp and a rendered page both open many.

**What it logs**

18. For each connection: the time, the route, the exit token, the host name, the port, the bytes each
    way, how long it lasted and how it ended. The exit token matches Replicator's log line.
19. It **MUST NOT** log a full URL, the shared token, or a provider's credential. It should never see a
    URL at all.

**Its own to decide:** its name, VM and port; the providers, their cost and any spending limit; how
routes are configured; what its health check reports; and how it alerts.

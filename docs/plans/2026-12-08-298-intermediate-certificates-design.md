---
title: Supplying a missing intermediate certificate — a shipped bundle, then AIA
date: 2026-12-08
status: approved 2026-12-08 (both approaches; decisions 1-5 as written)
issue: "#298 (follows #296; epic #154)"
---

# Supplying a missing intermediate certificate

## Intent

An origin that leaves an intermediate certificate out of the chain it serves fails verification on
every fetch, even though a browser loads it.

- **The live case:** since 2026-12-08, `leg.wa.gov` serves `*.leg.wa.gov` without
  `GlobalSign GCC R46 OV TLS CA 2025`.
- **What #296 did:** it bounded that failure, closing it as `handler_error` after about 4 min. This
  issue recovers it, by doing what browsers do:
  - **A. A shipped intermediate bundle** (as Firefox does): Mozilla's CCADB list of disclosed
    intermediates, loaded into the fetch client's verify store.
  - **B. AIA chasing** (as Chrome does): on an incomplete chain, follow the leaf's
    `CA Issuers` URL and retry once.
- **The operator chose both** (2026-12-08). The bundle covers the common case with no new egress.
  AIA covers what the bundle doesn't yet hold.

### Goals

- An origin missing a public intermediate is fetched over HTTP.
- An expired, self-signed, wrong-host or untrusted-root certificate still fails, and goes through
  #296's ceiling.
- The trust anchors stay certifi's roots, and nothing else.

### Non-goals

- **The browser path.** It already recovers: Chromium chases AIA, and through the guard [measured
  2026-12-08, the production renderer and `DestinationGuard`, no cgroup].
  - leg.wa.gov returned 200 (456 KB), with the guard vetting `secure.globalsign.com:80`.
  - `incomplete-chain.badssl.com` returned 200 at depth 2, with the guard vetting
    `yr2.i.lencr.org:80` and `yr.i.lencr.org:80`.
  - `expired.badssl.com` still fails, with `ERR_CERT_DATE_INVALID`.
  - So decision 3's egress is the posture the browser path already has, and this brings the HTTP
    path into line with it. Until this ships, `render="browser"` is an issuer-side workaround.
- **Revocation** (OCSP, CRL, OneCRL). There's none on the HTTP path today, and this changes nothing.
- **Plain handshake failures**, which #296 left transient.

## What was measured (2026-12-08, scratch, `httpx` 0.29.0, OpenSSL 3.0.13, `cryptography` 50.0.0)

**The source.** `https://ccadb.my.salesforce-sites.com/mozilla/MozillaIntermediateCertsCSVReport`
returned 200 and 4.5 MB.
- It has 1712 rows, with the columns `Subject`, `Issuer`, `SHA256`, `Full CRL Issued By This CA`,
  `PEM` and `JSON Array of Partitioned CRLs`.
- All 1712 parse, all match their `SHA256` column, all are `CA:TRUE`, none have expired, and all
  can serve TLS (no EKU, or `serverAuth`).
- **It includes `GlobalSign GCC R46 OV TLS CA 2025`**, the leg.wa.gov case.

**The bundle's cost.**
- The PEM bundle is **3.1 MB**.
- Loading it on top of certifi takes about **0.64 s**, once, and adds about **12 MiB** RSS. The store
  then holds 1832 CA certificates.

**Trust is unchanged.**
- An intermediate alone in an empty store fails with **code 2** ("unable to get issuer
  certificate"). `VERIFY_X509_PARTIAL_CHAIN` is off by default, so an added certificate only helps
  build the chain, and the chain still has to end at a certifi root.
- With the one intermediate added, leg.wa.gov returns **200**. `expired` and `self-signed` still
  fail.

**AIA works against a live client.** I added the certificate to the shared `SSLContext` with
`load_verify_locations(cadata=…)`, after a failure, on the same `AsyncClient` and transport.
- **leg.wa.gov:**
  - A verification-free handshake read the leaf in 61 ms.
  - Its AIA URL is `http://secure.globalsign.com/cacert/gsgccr46ovtlsca2025.crt`, which returned
    1408 bytes of DER.
  - The retry returned **200**.
- **`incomplete-chain.badssl.com` needs depth 2:**
  - `YR2` came from `http://yr2.i.lencr.org/`. With only that, verification fails with code 2.
  - `Root YR`, cross-signed by `ISRG Root X1`, came from `http://yr.i.lencr.org/`. ISRG Root X1 is
    a certifi root.
  - The retry returned **200**.
  - **The bundle has `Root YR` but not `YR2`.** So here, AIA rescues what the bundle can't. That's
    the case for doing both.

## The decisions

### 1. The bundle: vendored, refreshed by a script, loaded at boot

- **The file:** `src/worker/certs/mozilla-intermediates.pem`.
  - Sorted by SHA-256, so a refresh diffs by certificate.
  - A `#` header carries the source URL, the retrieval time (UTC), the count and the CSV's SHA-256.
    OpenSSL's PEM reader skips text outside the BEGIN and END lines, and a test pins that.
- **The refresh:** `scripts/refresh_intermediates.py` downloads the report and refuses the whole
  file if any row fails: the PEM must parse, the `SHA256` column must match, `CA:TRUE` must be set,
  the certificate must be unexpired, and there must be at least one row. It writes the file
  deterministically.
  - It's run by hand and reviewed as a PR. There's no schedule: AIA covers staleness, and a bot PR
    that rewrites 3 MB is noise.
  - Its age is logged at boot.
- **Loaded in `build_fetch_client`**, through one `SSLContext`: `ssl.create_default_context(
  cafile=certifi.where())`, then the bundle, passed as `AsyncHTTPTransport(verify=ctx)`.
  - It's the same trust store as today. httpx's default is certifi as well, and nothing on this
    host sets `SSL_CERT_FILE`.
  - **A missing or unloadable bundle stops the worker at boot.** That's the CIDR table's rule (a
    malformed setting is a worker that doesn't start), not a silent fallback to certifi alone.

### 2. AIA: a `ChainCompleter`, only for the incomplete-chain codes

- **Trigger:** `CertificateVerifyError` (#296) with `verify_code` **20** (unable to get local issuer)
  or **2** (unable to get issuer). Expired (10), self-signed (18), untrusted root (19) and a
  hostname mismatch (62) are never chased, because no intermediate fixes them.
- **The leaf:**
  - `DestinationGuard.vet(host, port)`, then one verification-free TLS handshake to **the vetted
    address**, with SNI set to the host. That's the SOCKS guard's pattern, so there's no rebinding
    window.
  - It reads the peer certificate's DER and closes. No HTTP request reaches the origin.
- **The walk:**
  - From the leaf, follow `CA Issuers` URIs (`http` and `https` only) to a depth of **3**. The
    measured need is 2.
  - It stops at a certificate whose issuer is a certifi root's subject, at a self-signed
    certificate, or at one it already holds.
  - Each fetched body may be DER, PEM, or a PKCS#7 bag in either encoding.
  - **A certificate is accepted only if all three hold:**
    - its subject equals the child's issuer;
    - it's `CA:TRUE`;
    - it's currently valid.
  - Anything else ends the walk.
- **The issuer GET** runs on its own small client: `GuardedTransport` → `BodyCeilingTransport`
  (**64 KiB**) → `AsyncHTTPTransport(verify=ctx)`.
  - It never stores cookies and carries no credentials.
  - Redirects are followed, with the guard checked on every hop.
  - It's separate from the fetch client because it must never carry a command's credentials, so it
    has no command scope to borrow.
- **Then retry once,** inside the same `REPLICATOR_MAX_FETCH_SECONDS` deadline, and only if the walk
  learned a certificate. Otherwise `CertificateVerifyError` stands, and #296's ceiling applies.
  - The failed attempt never got past its handshake, so the origin has seen no HTTP request yet.
    The retry is its first.
  - The issuer GET skips the host pacer. CA issuer hosts are CDNs, and each URL is fetched once per
    process.
- **Memory only** (the charter's "in-memory derived"):
  - Learned certificates live in the shared context until the process restarts. They're capped at
    **256**; beyond that, nothing more is learned and a WARNING says so.
  - A **1 h negative cache** per AIA URL stops a broken CA URL from being fetched on every reclaim.
  - A restart learns them again on first need.
- **The journal:**
  - INFO `learned an intermediate certificate` (subject, issuer, AIA URL, the origin's host).
  - WARNING `could not complete the certificate chain` (host, why). The `CertificateVerifyError`
    that follows is #296's.

### 3. Why AIA doesn't widen trust, and how far it widens egress

- **Trust:** what the walk adds is exactly what the origin could have sent in its own handshake.
  Today, any intermediate a server sends is used to build the chain, and the chain must still end
  at a certifi root. AIA fetches the same kind of certificate from a URL the leaf names, so no
  certificate becomes trusted that a server couldn't already make trusted. A test pins that
  `VERIFY_X509_PARTIAL_CHAIN` stays off.
- **Egress:** this is new. An origin's certificate names a URL, and Replicator GETs it.
  - It's the same class as a redirect, which an origin also chooses.
  - The same guard applies on every hop.
  - It's limited to GET, 64 KiB, no credentials, no cookies, nothing stored.
  - It happens only after a chain failure.
  - The issuer reference's trust posture should say so (decision 5).

### 4. Placement

- **New module `src/worker/tls.py`:** `build_verify_context()` (decision 1), `ChainCompleter`
  (decision 2), and the parsers.
- **`src/worker/main.py`:** wires one context into the fetch transport and the completer. The guard
  is the one the browser already shares.
- **`src/worker/handler.py`:** `_fetch` calls the completer and retries once.
- **The dependency:** `cryptography` becomes a direct dependency at `>=50,<51`. It's already in the
  runtime closure (50.0.0, through google-auth), so the lock changes metadata only. The worktree
  gets its own venv (#114).

### 5. Docs (budgets: issuer reference 10447/10000 over, #294; outcome reference 9986/10000; COMMANDS 9992; ENVIRONMENT 9991)

- **`docs/ARCHITECTURE.md`'s fetch section:** the bundle, the completer, the trust and egress
  argument, and the refresh command.
- **The outcome reference's row `:161`:** the certificate cell becomes "a TLS certificate failing
  verification once the chain can't be completed (#296, #298)". That's within its headroom, or a
  tightening elsewhere in the same doc pays for it.
- **The issuer reference's trust posture:** one sentence on AIA egress. It's over budget already,
  so a matching cut goes in the same commit, or I'll ask about #294 first.
- **No new setting.** Rolling back the deploy is the off switch.

### Charter check (`replicator-boundaries.md`)

- **Test 1:** no durable per-resource history. The learned certificates are in memory and
  rebuildable.
- **Test 2:** the trust store is a resource only the fetcher sees, so this is Replicator's.
- **Test 3:** no domain vocabulary, and no payload field changes.

## Tests (TDD, each red first; nothing reaches the internet)

Certificates are generated at test time with `cryptography`: a root, an intermediate and a leaf.
`trustme` isn't needed.

- **`tests/worker/test_tls.py`, the bundle:**
  - The vendored file loads with its header.
  - Its count matches the header.
  - Every certificate is a CA.
  - It contains `GlobalSign GCC R46 OV TLS CA 2025`, the leg.wa.gov regression.
  - `build_verify_context()` holds certifi plus the bundle, with `VERIFY_X509_PARTIAL_CHAIN` off.
  - An intermediate alone, in an otherwise empty store, doesn't verify a leaf: the code-2 case,
    measured in-process.
- **`tests/test_refresh_intermediates.py`:**
  - A fixture CSV is refused for a SHA mismatch, a non-CA row, an expired row, or no rows.
  - A good CSV writes sorted, deterministic output with the header.
- **The completer, unit tests** with a fake leaf reader and `MockTransport`:
  - It learns at depth 1 and depth 2, and stops at a root's subject.
  - It refuses a subject mismatch, a non-CA certificate, an expired certificate, and a body over
    64 KiB.
  - It parses DER, PEM and PKCS#7.
  - The negative cache holds for a failing URL.
  - The cap stops learning.
  - It never chases codes 10, 18, 19 or 62.
- **The completer, end to end on a real socket.**
  - A local TLS server serves a leaf with no intermediate, and a local HTTP server serves the
    intermediate's DER at the leaf's AIA URL. The guard is built with `blocked=()`, so loopback is
    allowed in this test only.
  - The first fetch fails with code 20, the completer learns, and the retry returns 200 on the same
    client. Real OpenSSL, without the internet.
- **The handler:**
  - A code-20 failure plus a completer that learns → retried once, and stored.
  - A completer that learns nothing → `CertificateVerifyError` (#296).
  - Code 10 → no chase.
  - The retry stays inside the deadline.
- **Wiring (`test_main.py`):** the fetch client's transport uses the verify context, and the
  completer shares it.

## Commits (one branch, `298-intermediates`; one PR, `Refs #298`)

1. `#298 docs: add design doc for supplying missing intermediate certificates`
2. `#298 chore: cryptography as a direct dependency`
3. `#298 feat: the Mozilla intermediate bundle and its refresh script`
4. `#298 feat: complete an incomplete chain from its AIA URL, then retry once`
5. `#298 docs: the bundle and AIA in ARCHITECTURE and the fetch references`

Merge, with a pause first. Then pull, deploy, and read back. If leg.wa.gov is still broken, a fresh
command for it should store a blob. The journal should show `learned an intermediate certificate`
only if the bundle missed, so it shouldn't appear for leg.wa.gov.

## Accepted limits

- **The bundle goes stale** between hand refreshes. AIA covers new intermediates, but only for
  origins whose leaf has an AIA URL; almost all public leaves do.
- **3.1 MB in the repo, and each refresh is a large diff.** It's reviewed by certificate count and
  the header, not line by line.
- **About 0.64 s more at boot, and about 12 MiB more resident.**
- **A new egress class:** the issuer GET goes to a URL the origin's certificate names (decision 3).
- **Learned certificates don't survive a restart.** The first failing fetch after a restart pays
  for one walk.

## Verification debt (expected)

- A production AIA walk happens only when an origin's intermediate isn't in the bundle. leg.wa.gov's
  is, so the bundle path is what the readback can prove live.

## Found during implementation (changes to the approved decisions)

- **Mozilla's intermediate report holds self-signed roots.** On 2026-12-08 it had four: Microsec
  e-Szigno Root CA 2009 (twice), SSL.com EV Root Certification Authority RSA R2, and TunTrust Root
  CA. Each one's own key verifies its signature, and **none is in certifi**.
  - In a verify store, a self-signed certificate is a trust anchor (pinned in
    `test_a_self_signed_certificate_in_the_store_is_an_anchor`). So loading the report as-is
    would have quietly added four roots, which breaks this doc's first goal.
  - The refresh script now **drops** these rows and names each one: they're legitimately in the
    report, so it doesn't refuse it. `build_verify_context` refuses any bundle that holds one. The
    bundle is **1708** certificates, not 1712.
  - The same rule is in the completer: a certificate served at an AIA URL is never added if it's
    self-signed.
- **The completer also checks the signature.** A candidate must have signed its child
  (`verify_directly_issued_by`), not merely carry the matching name. Together with "not
  self-signed", that's what keeps a hostile origin from planting an anchor: a self-signed
  certificate that really did sign the leaf passes every other check. A test covers it.
- **`certifi` became a direct dependency too**, since `tls.py` imports it. With two new runtime
  dependencies, Dependabot's uv `open-pull-requests-limit` went from 10 to 12, the bound
  `tests/ci/test_dependabot.py` derives.
- **`verify_context()` is cached per process.** That's the one-context design. It also keeps the 89
  `run()` tests from paying ~0.64 s each.
- **The handler's chase runs only under `render="http"`.** Chromium already does its own.
- **Measured live in scratch, after implementation,** with the production composition (`_fetch`,
  the guarded client, the shared context and the completer):
  - leg.wa.gov returned 200 from the bundle, with nothing learned.
  - `incomplete-chain.badssl.com` returned 200 after learning one certificate, `YR2`. `Root YR`
    was already in the bundle.
  - expired, self-signed, untrusted-root and wrong.host each gave `CertificateVerifyError`, with
    codes 10, 18, 19 and 62.

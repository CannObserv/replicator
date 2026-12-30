# The `content.fetch` issuer history

**Status:** normative, and an annex to
[`content-fetch-issuer-reference.md`](content-fetch-issuer-reference.md), moved out of it in #294 to
keep that file under its token budget. It binds as the reference does, and a change here is
announced on the issuer repos' trackers as a change there is. It carries what an issuer looks up only to learn *when* or *why*: which
co-core release carries what, and how the trust posture was chosen.
How the reference consumer met the contract's MUST-8 is here too, moved from the contract in #459.

---

## Version history

Contracts settled in cannobserv#266 (co-core v0.7.0); the failure fact added in cannobserv#270 and
the tz-aware `occurred_at` in cannobserv#273, both shipped in **co-core v0.7.2**; the enriched
`blob_available` metadata in cannobserv#271/#279 and the command's request options in
cannobserv#272, shipped in **v0.7.3** and **v0.7.5**. **v0.8.0** required `info_source_id` on all
three payloads and `command_id` on `blob_available`, re-keyed `blob_available` to
`content_fingerprint:command_id` (cannobserv#300), and added `blob_expires_at` (cannobserv#301).
**v0.40.1** added `render` (cannobserv#602), honoured since #63; a consumer older than that fetches
a `browser` command over HTTP and stores the empty shell, which is why co-core's MUST waited on
Replicator's announcement. **v0.51.1** added `credential_headers` (cannobserv#577), resolved since
#216; a consumer older than that decodes the field and ignores it, sending the fetch without the
credential. **v0.54.2** added `wait` (cannobserv#820), honoured since #285; an older consumer stores at `load`. Replicator requires **co-core ≥ 0.8.0** to decode a command at all.
Founding rationale:
[`docs/plans/2026-06-25-replicator-mvp-design.md`](../plans/2026-06-25-replicator-mvp-design.md).

---

## How the trust posture was chosen

The reasoning behind [Provenance and trust](content-fetch-issuer-reference.md#provenance-and-trust),
which states the posture itself.

The broker runs on its own node (`co-broker`, CannObserv/broker#1) and Replicator on another
(`co-replicator`, #88), so what holds the line is **per-service Redis ACL users** — who may `XADD`
to `content.fetch` is a broker grant (CannObserv/broker#2) — and the **Tailscale ACL**, which admits
only the bus participants to the broker at all. **Until 2026-09-18 that grant was wider than
declared** (#90): `replicator` could `XADD` the stream too, until CannObserv/broker#14's
per-service selectors. CannObserv/broker#43 closed the mirror image on 2026-10-06: no producer can take delivery
in, or `XACK` out of, its consumer's group. Once the bus spanned hosts, #89 weighed message
signing and a URL allowlist, and chose **neither**:

- **No message signing.** Nothing is added to the frame and there is still no issuer identity on
  it. The grant that is too wide is a *broker* grant, and CannObserv/broker#14's per-service
  selectors are where it narrows — the broker already knows which account wrote a frame, which is
  the fact signing would otherwise have to re-establish on the wire. Signing buys something only
  against a writer that *holds* a legitimate grant and is compromised, which is not a threat this
  contract claims today.
- **No URL allowlist.** Declined on the boundaries charter's first and third tests, and declined
  for the issuer's sake: deciding which URLs are fetched is Watcher's job across an open-ended
  corpus, and a list maintained here would be a second copy of that decision with no mechanism to
  stay in sync. The copy that drifts is the one that refuses a legitimate fetch.
- **A destination guard instead** (#95) — the `destination_refused` row of
  [the failure taxonomy](content-fetch-outcome-reference.md#failure-taxonomy-what-happens-and-what-the-issuer-sees). It bounds
  where a fetch may *point* rather than who may issue one, because those are different questions and
  only the second was ever answered by a grant.

**Why the guard, concretely.** The bytes a fetch returns are stored in `co-gcs-blobs` and announced
on `content.blobs`, where every consumer SA can read them — so an unbounded destination made this an
instrument for reading whatever Replicator's network position reaches and republishing it
cluster-wide. On these VMs that is not hypothetical: exeuntu's socket-activated Shelley agent UI
answers `GET http://127.0.0.1:9999/` with **200**, unauthenticated.

---

## How the reference consumer sequenced its validators

The history behind
[MUST-8](content-fetch-issuer-contract.md#8-do-not-send-a-validator-until-you-handle-not_modified),
which states the obligation itself.

The reference consumer built the branch first and the validators second, in that order and
deliberately: [CannObserv/watcher#249](https://github.com/CannObserv/watcher/issues/249) taught it
to close a command on `not_modified` as a successful check, and only then did
[CannObserv/watcher#269](https://github.com/CannObserv/watcher/issues/269) store each item's
`etag` / `last_modified` from the fact that closed its latest command and replay them verbatim on
the next one.

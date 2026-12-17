# Maintained engine patches

## Existing lab DLR response access correction

Base: eb75667381ba7f9859456717130c348a8dfbb653, Jasmin 0.11.1.
File: jasmin/managers/listeners.py, submit_sm response handling.
Use `r.response` instead of `_pdu.response` for response ID/status/message ID.
This mirrors the already deployed lab correction. It is an explicit source
change, not an installed-package mutation during image construction.
Reference: https://github.com/jookies/jasmin/commit/a3635cc.
Regression: `single-dlr` and correlated DLR scenarios in the isolated suite.
Retirement: remove this patch when equivalent upstream source is adopted and
the full qualification suite passes. The seven reliability failures remain.

## Bind password longer than the SMPP 3.4 field size

Base: Jasmin 0.11.1 with smpp.pdu3 0.6.
Files: jasmin/protocols/smpp/bind_password.py, applied from
jasmin/protocols/smpp/__init__.py.
The PDU library sizes the bind password at 8 characters and refuses longer
values before any PDU is sent. Some SMSCs issue longer passwords. This patch
widens the field to 64 characters for this process and keeps the value out of
the oversize error. It is an explicit source change, not an installed-package
mutation. Bind PDUs received from peers use the same field, so a longer
password from a peer is now parsed and then judged by authentication.
Regression: `python convergia/test_bind_password.py`, plus the isolated suite.
Retirement: remove when the PDU library accepts a configurable size and the
full qualification suite passes without this module.

## Widened Twisted requirement in txAMQP3 and smpp.twisted3

Base: txAMQP3 0.9.4 and smpp.twisted3 0.8, the latest published releases.
Both declare `Twisted~=23.10.0` in package metadata. The fork runs Twisted
26.10.0 to clear published advisories, three of which reach Jasmin: HTTP
pipelining order and CR/LF header handling in the HTTP API server, and the
telnet buffer used by jcli. The image build downloads both sdists with
`--require-hashes` (convergia/requirements-twisted-sdists.txt), changes that
one requirement to `Twisted>=23.10.0,<27` with convergia/relax_twisted_pin.py,
checks the built wheel metadata and reinstalls them before `pip check`.
No package code changes. Twisted names used by Jasmin and both packages were
checked statically against Twisted 26.10.0 with no removals found.
Regression: `python convergia/test_relax_twisted_pin.py`, image build with
`pip check`, plus the isolated suite.
Retirement: remove when releases of both packages accept Twisted 26 or later,
or when upstream Jasmin moves to such releases and the full suite passes.

## Plugin lookup without pkg_resources

Base: Jasmin 0.11.1. File: jasmin/managers/content.py.
setuptools 81 and later no longer ship pkg_resources, and JE-DT1 raises
setuptools to 84.2.1 to clear published advisories. The msgid plugin lookup
now uses `importlib.metadata.entry_points(group=..., name=...)`, as upstream
did in https://github.com/jookies/jasmin/commit/776df8e6 (only the lookup is
backported). Behavior is unchanged: the first registered `jasmin.content`
`msgid` entry point replaces the default UUID generator.
Regression: `python convergia/test_content_entry_points.py` inside the image,
plus the isolated suite.
Retirement: drop when equivalent upstream source is adopted.

## Accepted messages survive a broker crash or restart

Base: Jasmin 0.11.1 with txAMQP3 0.9.4. Files: jasmin/queues/factory.py and
configs.py, jasmin/managers/clients.py, dlr.py and listeners.py,
jasmin/routing/router.py and throwers.py, and the submit paths in
jasmin/protocols/http/endpoints/send.py and jasmin/protocols/smpp/factory.py.
Recovery-point objective zero (JE-DT2):
- Exchanges and queues are declared durable and every message is published
  persistent (delivery-mode 2), so queued messages survive a broker restart.
- The channel runs in publisher-confirm mode. A submit_sm counts as accepted,
  and the HTTP or SMPP client gets its message ID, only once the broker
  confirms it stored the message. A refusal, an unroutable message (published
  mandatory), a lost connection or no confirm within
  `[amqp-broker] publish_confirm_timeout` seconds (default 10) gives the client
  an error instead. The confirm class and basic.nack are RabbitMQ extensions
  missing from resource/amqp0-9-1.xml; configs.py adds them when the spec is
  loaded, so the file on disk is unchanged.
- After a reconnect, every queue declaration and consumer is restored on the
  new channel, and channelReady is renewed. Upstream issue 1162 (the
  AlreadyCalledError that left Jasmin publishing without consuming) is fixed.
  A channel the broker closes now triggers a reconnect.
- Acks and rejects for messages delivered on a channel that has since closed
  are not sent: the broker already returned those messages to their queue, and
  the stale delivery tag would close the new channel. Such a message is sent
  again, so delivery is at least once.
Upstream PR https://github.com/jookies/jasmin/pull/1259 was evaluated: it
makes queues durable and restores consumers, but registers a new consumer
setup on every connector start (duplicate consumer tags after a reconnect),
replaces channelReady while startup still waits on it, leaves DLR lookup on
its old queue and does not use persistent messages or confirms. This patch
takes its approach and fixes those points.
Deployment: brokers that already hold the non-durable exchanges and queues
refuse the durable declarations (PRECONDITION_FAILED). Drain and remove them,
or restart the broker after draining, before the first start of this build.
The broker data directory must survive a container re-create.
Regression: `python convergia/test_broker_recovery.py` inside the image, plus
the isolated suite (`queued-broker-crash` and `broker-reconnect`).
Retirement: drop when upstream releases equivalent durability, confirms and
reconnect handling and the full suite passes.

## Delivery receipt mapping survives a Redis crash

Base: Jasmin 0.11.1. Files: jasmin/managers/clients.py and configs.py.
Recovery-point objective zero (JE-DT3):
- A submit_sm that requests a receipt (HTTP dlr_url, or SMPP
  registered_delivery) stores its `dlr:<msgid>` mapping and expiry in Redis
  before the message is published, and waits for Redis to answer. Upstream
  wrote the mapping after publishing without waiting, so a receipt could
  arrive before its mapping, and the client got its message ID even when the
  write never happened.
- The submit_sm is refused, and the HTTP or SMPP client gets an error, when
  Redis is not connected, the write fails, or Redis does not answer within
  `[client-management] dlr_map_timeout` seconds (default 10). Without the
  timeout the Redis client waits for a reconnect with no limit.
- If the broker then refuses the message, the mapping is left to expire.
- A crash between the two writes leaves a mapping without an expiry: a stale
  key, never a missing one.
The engine change alone does not survive a Redis crash: Redis must write
every change to its append-only file before answering. The isolated suite
runs Redis with `appendonly yes` and `appendfsync always`.
Deployment (Convergia_SMPP JSM-DT4):
- Switch the running Redis with `redis-cli CONFIG SET appendonly yes`, wait
  until `INFO persistence` shows `aof_rewrite_in_progress:0`, then
  `CONFIG SET appendfsync always`, then make it permanent in redis.conf
  (`CONFIG REWRITE` or by hand). Setting `appendonly yes` in redis.conf and
  restarting instead starts Redis empty: on Redis 6.0.16 it loads the empty
  append-only file and ignores the snapshot, so every pending mapping is
  lost (checked 2026-12-17).
- The Redis data directory must survive a restart and a re-create.
Regression: `python convergia/test_dlr_mapping.py` inside the image, plus the
isolated suite (`redis-dlr-crash`).
Retirement: drop when upstream stores the mapping before publishing and
refuses the submit when it cannot, and the full suite passes.

## Inbound messages, receipts and internal hand-offs confirmed before acknowledging

Base: Jasmin 0.11.1 with the JE-DT2 patch. Files: jasmin/queues/factory.py
and configs.py, jasmin/managers/listeners.py and dlr.py,
jasmin/routing/router.py. Recovery-point objective zero (JE-DT4):
- From the SMSC: an inbound deliver_sm or data_sm (an MO, an MO part, a
  delivery receipt) is answered with success only once the broker confirms
  it stored what Jasmin publishes for it. Otherwise the SMSC gets
  ESME_RX_T_APPN (temporary application error) and sends it again.
  Upstream answered success even when the publish failed, and an
  unconfirmed publish on a lost connection was silently dropped.
- Inside Jasmin: a consumer acknowledges the message it consumed only once
  the broker confirms the message it forwards (`publish_before_ack`). Upstream
  acknowledged first or did not wait. This covers the router (routed MO to
  deliver_sm_thrower), the receipt lookup (receipt to dlr_thrower, before
  the receipt mapping is deleted) and submit_sm_resp handling (receipt
  matching data to dlr.submit_sm_resp and the bill request, before the
  submit_sm is acknowledged).
- A forward the broker does not confirm is retried every
  `[amqp-broker] publish_retry_delay` seconds (default 1) while the consumed
  message is still held on its channel. If that channel closes, the
  consumed message is not acknowledged and the broker delivers it again.
- Multipart MO: when the last part's assembled message is not stored, the
  stored parts are kept and the SMSC's resent last part assembles it again.
  Once the assembled message is stored, the parts are deleted, so a late
  duplicate of the last part cannot deliver it twice.
Delivery is at least once. Where duplicates can now reach customers: a
consumed message whose channel closes after its forward was stored but
before the acknowledgement is processed again (a second routed MO or
receipt; for submit_sm_resp, the submit_sm is sent to the SMSC again). The
SMSC may also resend a PDU whose refusal raced a late confirm.
Not changed: the optional submit.sm.resp tracking queue
(`publish_submit_sm_resp`, off by default, no consumer in Jasmin).
Regression: `python convergia/test_inbound_confirms.py` inside the image,
plus the isolated suite (`broker-outage-inbound`).
Retirement: drop when upstream confirms inbound and forwarded messages
before acknowledging them and the full suite passes.

## Receipts for a message the provider throttles

Base: Jasmin 0.11.1 with the JE-DT4 patch. File: jasmin/managers/listeners.py
(JE-02 JE-DT1). When the provider answers a submit_sm with an error listed
in `[sm-listener] submit_error_retrial` (by default ESME_RTHROTTLED,
ESME_RSYSERR, ESME_RMSGQFUL, ESME_RINVSCHED) and retries remain, the
gateway requeues the message and now publishes no dlr.submit_sm_resp for
that attempt. Only the final attempt (accepted, out of retries, or an
error that is not retried) publishes it.
Upstream published one for every attempt. For an HTTP send with receipt
level 1 or 3, the receipt lookup then sent the customer a failure receipt
(for example ESME_RTHROTTLED) and deleted the receipt mapping, so the
level 1 and level 2 receipts of the retry the provider accepted were lost.
An SMPP customer asking for failure-only receipts got a failure receipt
for a message that was delivered. Upstream report:
[jookies/jasmin#796](https://github.com/jookies/jasmin/issues/796), closed
in 2019 without a change; upstream HEAD still publishes for every attempt.
Customer-visible change: no receipt for an attempt that will be retried.
A message that runs out of retries gets one failure receipt, for the last
attempt.
Regression: `python convergia/test_throttled_receipts.py` inside the image,
plus the isolated suite (`throttle-receipt`).
Retirement: drop when upstream stops publishing a receipt for a retried
attempt and the full suite passes.

## Sending continues after a multipart response timeout

Base: Jasmin 0.11.1 with the JE-02 JE-DT1 patch. File:
jasmin/protocols/smpp/protocol.py (JE-02 JE-DT2). Backport of upstream
[jookies/jasmin db78dd64](https://github.com/jookies/jasmin/commit/db78dd64)
(PR #1263, merged 2026-04-15, after the 0.11.0 release), unchanged except
for a comment. A long (multipart) submit_sm runs as one long transaction
over its parts, with its own response timer. When that timer fires, the
long transaction now fails with SMPPRequestTimoutError. The submit_sm
listener already handles that error: it requeues the message after the
connector's `requeue_delay`, as for a single-part timeout. The parts' own
timers still unbind, and the connector binds again.
In 0.11.1 the long transaction's timer only timed out the first part's
own transaction, so the long transaction never ended: the message was
neither acknowledged nor requeued and, with the submit_sm consumer's
prefetch of 1, the connector sent nothing more until the gateway
restarted.
At least once: if the provider stored some parts but did not answer, the
whole message is sent again after `requeue_delay`, so those parts can be
delivered twice. While the message waits for `requeue_delay` (default
120 s) the connector sends nothing else, as for any requeued submit_sm.
The lab connector uses `requeue_delay 2`, next to its 2 s response timer.
Regression: `python convergia/test_multipart_timeout.py` inside the image
(upstream added no test), plus the isolated suite
(`multipart-response-timeout`, which now also requires the unanswered
message to be sent again with every part).
Retirement: drop when the engine moves to an upstream release containing
db78dd64 (see JE-P1) and the full suite passes.

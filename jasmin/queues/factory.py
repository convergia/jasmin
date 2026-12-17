# pylint: disable=E0203
import sys
import logging
from collections import OrderedDict
from logging.handlers import TimedRotatingFileHandler
from twisted.internet.protocol import ClientFactory
from twisted.internet import defer, reactor, task
from txamqp.client import TwistedDelegate
from jasmin.queues.protocol import AmqpProtocol

LOG_CATEGORY = "jasmin-amqp-factory"
PERSISTENT = 2  # AMQP delivery-mode: the broker writes the message to disk


class PublishNotConfirmed(Exception):
    """The broker did not confirm that it stored a published message."""


class PublishConfirms:
    """Publisher confirms for one channel in confirm mode (RabbitMQ extension).

    The broker numbers the publishes on a channel from 1 and answers each with
    basic.ack once the message is stored, or basic.nack, possibly covering
    several publishes at once. A mandatory message the broker cannot route to
    any queue is returned with basic.return before its basic.ack.
    """

    def __init__(self, channel):
        self.channel = channel
        self.next_tag = 1
        self.pending = OrderedDict()
        self.tag_by_msgid = {}
        self.returned = set()

    def expect(self, msgid=None):
        """Register the next publish; the Deferred fires when the broker settles it"""
        tag = self.next_tag
        self.next_tag += 1
        confirmed = defer.Deferred()
        self.pending[tag] = (confirmed, msgid)
        if msgid is not None:
            self.tag_by_msgid[msgid] = tag
        return tag, confirmed

    def mark_returned(self, msgid):
        tag = self.tag_by_msgid.get(msgid)
        if tag is not None:
            self.returned.add(tag)

    def settle(self, tag, multiple, stored):
        if multiple:
            tags = [t for t in self.pending if t <= tag]
        else:
            tags = [tag] if tag in self.pending else []
        for t in tags:
            confirmed, msgid = self.pending.pop(t)
            self.tag_by_msgid.pop(msgid, None)
            if t in self.returned:
                self.returned.discard(t)
                failure = 'no queue is bound for it'
            elif not stored:
                failure = 'the broker refused it (basic.nack)'
            else:
                failure = None
            if confirmed.called:
                continue
            if failure is None:
                confirmed.callback(t)
            else:
                confirmed.errback(PublishNotConfirmed(failure))

    def fail_all(self, reason):
        pending, self.pending = self.pending, OrderedDict()
        self.tag_by_msgid.clear()
        self.returned.clear()
        for confirmed, _ in pending.values():
            if not confirmed.called:
                confirmed.errback(PublishNotConfirmed(reason))


class JasminDelegate(TwistedDelegate):
    """Adds publisher confirms, returned messages and channel loss handling"""

    def __init__(self, factory):
        TwistedDelegate.__init__(self)
        self.factory = factory

    def basic_deliver(self, ch, msg):
        # Remember the channel: its delivery tags mean nothing on a later channel
        msg.__dict__['amqp_channel'] = ch
        return TwistedDelegate.basic_deliver(self, ch, msg)

    def basic_ack(self, ch, msg):
        self.factory.publish_settled(ch, msg.delivery_tag, msg.multiple, True)

    def basic_nack(self, ch, msg):
        self.factory.publish_settled(ch, msg.delivery_tag, msg.multiple, False)

    def basic_return_(self, ch, msg):
        self.factory.publish_returned(ch, msg)

    def channel_close(self, ch, msg):
        TwistedDelegate.channel_close(self, ch, msg)
        self.factory.channel_closed_by_broker(ch, msg)


class AmqpFactory(ClientFactory):
    protocol = AmqpProtocol

    def __init__(self, config):
        self.reconnectTimer = None
        self.connectionRetry = True
        self.connected = False
        self.config = config
        self.channelReady = None
        self.chan = None
        self.confirms = None
        # Queue declarations and consumers to restore on every new channel
        self.setups = OrderedDict()

        self.delegate = JasminDelegate(self)

        self.amqp = None  # The protocol instance.
        self.client = None  # Alias for protocol instance

        self.queues = []

        # Set up a dedicated logger
        self.log = logging.getLogger(LOG_CATEGORY)
        if len(self.log.handlers) != 1:
            self.log.setLevel(self.config.log_level)
            if 'stdout' in self.config.log_file:
                handler = logging.StreamHandler(sys.stdout)
            else:
                handler = TimedRotatingFileHandler(filename=self.config.log_file,
                                                   when=self.config.log_rotate)
            formatter = logging.Formatter(self.config.log_format, self.config.log_date_format)
            handler.setFormatter(formatter)
            self.log.addHandler(handler)
            self.log.propagate = False

    def preConnect(self):
        """Initiate deferreds before connecting
        these deferreds are initiated separately and not within self._connect()
        because this one is not called when jasmin is ran as a twistd plugin.
        """

        self.connectionRetry = True

        self.exitDeferred = defer.Deferred()
        # A fired channelReady cannot fire again for the next channel (upstream
        # issue 1162). One that has not fired yet still has waiters: keep it.
        if not self.channelReady or self.channelReady.called:
            self.channelReady = defer.Deferred()

        try:
            # Check if connectDeferred is already set
            self.connectDeferred

            # Reset deferred if it were called before
            if self.connectDeferred.called is True:
                self.connectDeferred = defer.Deferred()
                self.connectDeferred.addCallback(self.authenticate)
        except AttributeError:
            # Set connectDeferred
            self.connectDeferred = defer.Deferred()
            self.connectDeferred.addCallback(self.authenticate)

    def startedConnecting(self, connector):
        self.log.info("Connecting to %s ...", connector.getDestination())

    def getExitDeferred(self):
        """Get a Deferred so you can be notified on disconnect and exited
        This deferred is called once disconnection occurs without a further
        reconnection retrys
        """
        return self.exitDeferred

    def getChannelReadyDeferred(self):
        """Get a Deferred so you can be notified when channel is ready
        """
        return self.channelReady

    def clientConnectionFailed(self, connector, reason):
        """Connection failed
        """
        self.log.error("Connection failed. Reason: %s", str(reason))
        self.connected = False

        if self.config.reconnectOnConnectionFailure and self.connectionRetry:
            self.log.info("Reconnecting after %d seconds ...", self.config.reconnectOnConnectionFailureDelay)
            self.reconnectTimer = reactor.callLater(self.config.reconnectOnConnectionFailureDelay,
                                                    self.reConnect, connector)
        else:
            self.connectDeferred.errback(reason)
            self.exitDeferred.callback(self)
            self.log.info("Exiting.")

    def clientConnectionLost(self, connector, reason):
        """Connection lost
        """
        if not 'Connection was closed cleanly.' in str(reason):
            # dont log an error when the queue closed as expected
            self.log.error("Connection lost. Reason: %s", str(reason))
        else:
            self.log.info("Connection lost. Reason: %s", str(reason))
        self.connected = False
        self.fail_pending_confirms('the broker connection was lost')

        self.client = None

        if self.config.reconnectOnConnectionLoss and self.connectionRetry:
            self.log.info("Reconnecting after %d seconds ...", self.config.reconnectOnConnectionLossDelay)
            self.reconnectTimer = reactor.callLater(self.config.reconnectOnConnectionLossDelay,
                                                    self.reConnect, connector)
        else:
            self.exitDeferred.callback(self)
            self.log.info("Exiting.")

    def reConnect(self, connector=None):
        if connector is None:
            self.log.error("No connector to retry !")
        else:
            # And try to connect again
            self.preConnect()
            connector.connect()

    def _connect(self):
        self.log.info('Establishing TCP connection to %s:%d', self.config.host, self.config.port)
        reactor.connectTCP(self.config.host, self.config.port, self)

        self.preConnect()
        return self.connectDeferred

    def connect(self):
        self._connect()

        return self.connectDeferred

    def buildProtocol(self, addr):
        # If heartbeat is 0, it is disabled, otherwise heartbeat is the number
        # of seconds between each AMQP heartbeat. Defaults to 0
        p = self.protocol(self.delegate, self.config.vhost, self.config.getSpec(),
                          heartbeat=self.config.heartbeat)
        p.factory = self  # Tell the protocol about this factory.

        self.client = p  # Store the protocol.

        return p

    def authenticate(self, ignore):
        # Authenticate.
        deferred = self.client.start({"LOGIN": self.config.username, "PASSWORD": self.config.password})
        deferred.addCallback(self._authenticated)
        deferred.addErrback(self._authentication_failed)

    def _authenticated(self, ignore):
        """Called when the connection has been authenticated."""
        self.log.info("Successfull authentication")

        # Get a channel.
        d = self.client.channel(1)
        d.addCallback(self._got_channel)
        d.addErrback(self._got_channel_failed)

    def _got_channel(self, chan):
        self.log.info("Got channel")

        self.chan = chan
        self.queues = []

        d = self.chan.channel_open()
        d.addCallback(self._channel_open)
        d.addErrback(self._channel_open_failed)

    @defer.inlineCallbacks
    def _channel_open(self, arg):
        """Called when the channel is open."""
        self.log.info("The channel is open")
        chan = self.chan

        try:
            # A message counts as accepted only once the broker confirms it is stored
            yield chan.confirm_select()
        except Exception as e:
            self.log.error("Cannot enable publisher confirms, reconnecting: %s", e)
            if self.client is not None:
                self.client.transport.loseConnection()
            return
        self.confirms = PublishConfirms(chan)

        # Flag that the connection is open.
        self.connected = True

        # After a reconnect the new channel has no consumers: restore them
        for key, setup in list(self.setups.items()):
            try:
                yield setup()
                self.log.info("Restored %s on the new channel", key)
            except Exception as e:
                self.log.error("Cannot restore %s on the new channel: %s", key, e)

        if not self.channelReady.called:
            self.channelReady.callback(self)

    def register_setup(self, key, setup):
        """Run setup again on every new channel after a reconnect, in
        registration order. The caller has already run it on the current one."""
        self.setups[key] = setup

    def unregister_setup(self, key):
        self.setups.pop(key, None)

    def fail_pending_confirms(self, reason):
        if self.confirms is not None:
            self.confirms.fail_all(reason)
            self.confirms = None

    def publish_settled(self, chan, tag, multiple, stored):
        if self.confirms is not None and chan is self.confirms.channel:
            self.confirms.settle(tag, multiple, stored)

    def publish_returned(self, chan, msg):
        msgid = msg.content.properties.get('message-id') if msg.content is not None else None
        self.log.error("Broker returned unroutable message [msgid:%s] [routing_key:%s]: %s",
                       msgid, msg.routing_key, msg.reply_text)
        if self.confirms is not None and chan is self.confirms.channel:
            self.confirms.mark_returned(msgid)

    def channel_closed_by_broker(self, chan, msg):
        if chan is not self.chan:
            return
        self.log.error("Broker closed the channel (%s %s), reconnecting", msg.reply_code, msg.reply_text)
        self.connected = False
        self.fail_pending_confirms('the broker closed the channel')
        # Without a working channel nothing is consumed: start over on a new connection
        if self.client is not None and self.client.transport is not None:
            self.client.transport.loseConnection()

    def _channel_open_failed(self, error):
        self.log.error("Channel open failed: %s", error)

    def _got_channel_failed(self, error):
        self.log.error("Error getting channel: %s", error)

    def _authentication_failed(self, error):
        self.log.error("AMQP authentication failed: %s", error)

    def disconnect(self, reason=None):
        self.channelReady = False

        if self.client is not None:
            return self.client.close(reason)

        return None

    def named_queue_declare(self, *args, **keys):
        """This is a wrapper to channel's queue_declare method
        it is intended to avoid multiple declaration of the same queue
        using self.queues which holds all declared queues in the connection
        """

        if not self.connected:
            self.log.error("AMQP Client is not connected, cannot queue_declare")
            return None

        for q in self.queues:
            if q == keys['queue']:
                self.log.debug('Queue [%s] is already declared, its okay .. no need to redeclare it', q)
                return None

        return self.chan.queue_declare(*args, **keys).addCallback(self._queue_declared)

    def _queue_declared(self, queue):
        self.log.info("A new queue has been successfully declared [%s]", queue.queue)
        self.queues.append(queue.queue)

    def publish(self, confirm=False, **args):
        """This is a wrapper to channel's publish method
        it is intended for connection checking before publishing

        Messages are always persistent. With confirm=True, the returned Deferred
        fires once the broker has stored the message in a queue, and fails with
        PublishNotConfirmed or TimeoutError otherwise.
        """

        if not self.connected or self.confirms is None:
            self.log.error("AMQP Client is not connected, cannot publish: %s", args)
            if confirm:
                return defer.fail(PublishNotConfirmed('the broker is not connected'))
            return None

        content = args.get('content')
        msgid = None
        if content is not None:
            content.properties['delivery-mode'] = PERSISTENT
            msgid = content.properties.get('message-id')
        if confirm:
            # Unroutable messages come back instead of being dropped
            args['mandatory'] = True

        _, confirmed = self.confirms.expect(msgid if confirm else None)
        published = self.chan.basic_publish(**args)
        if not confirm:
            confirmed.addErrback(lambda f: self.log.error(
                "Broker did not confirm message [msgid:%s]: %s", msgid, f.value))
            return published

        published.addErrback(lambda f: confirmed.called or confirmed.errback(
            PublishNotConfirmed('publish failed: %s' % f.value)))
        confirmed.addTimeout(self.config.publish_confirm_timeout, reactor)
        return confirmed

    def delivered_on_current_channel(self, message):
        """True while the channel that delivered message is still open, so
        the message is held and can still be acknowledged"""
        chan = vars(message).get('amqp_channel') or self.chan
        return self.connected and chan is self.chan

    @defer.inlineCallbacks
    def publish_before_ack(self, message, **args):
        """Forward a consumed message: publish with a confirm, then let the
        caller acknowledge the consumed one.

        Retries every publish_retry_delay seconds while the consumed message is
        still held on its channel. Returns True once the broker confirmed the
        forwarded message, or False when the consumed message's channel has
        closed: the broker then delivers that message again, so the caller
        must not acknowledge it, and delivery is at least once."""
        delay = getattr(self.config, 'publish_retry_delay', 1)
        attempt = 0
        while self.delivered_on_current_channel(message):
            attempt += 1
            try:
                yield self.publish(confirm=True, **args)
            except Exception as e:
                self.log.error("Forward to %s not confirmed (attempt %s), retrying in %ss: %r",
                               args.get('routing_key'), attempt, delay, e)
                yield task.deferLater(reactor, delay, lambda: None)
            else:
                return True
        self.log.warning("Not forwarding to %s: the consumed message's channel closed, "
                         "the broker will deliver it again", args.get('routing_key'))
        return False

    def ack(self, message):
        """Acknowledge a consumed message on the channel that delivered it"""
        return self._settle_delivery(message, 'basic_ack', delivery_tag=message.delivery_tag)

    def reject(self, message, requeue=0):
        """Reject a consumed message on the channel that delivered it"""
        return self._settle_delivery(message, 'basic_reject', delivery_tag=message.delivery_tag,
                                     requeue=requeue)

    def _settle_delivery(self, message, method, **args):
        chan = vars(message).get('amqp_channel') or self.chan
        if not self.connected or chan is not self.chan:
            # The broker put the message back in its queue when the old channel
            # closed; its delivery tag would close the new channel.
            self.log.warning("Not sending %s for delivery tag %s from a closed channel",
                             method, args['delivery_tag'])
            return defer.succeed(False)
        return getattr(chan, method)(**args)

    def stopConnectionRetrying(self):
        """This will stop the factory from reconnecting
        It is used whenever a service stop has been requested, the connectionRetry flag
        is reset to True upon connect() call
        """

        if self.reconnectTimer and self.reconnectTimer.active():
            self.reconnectTimer.cancel()
            self.reconnectTimer = None

        self.connectionRetry = False

    def disconnectAndDontRetryToConnect(self):
        self.stopConnectionRetrying()
        return self.disconnect()

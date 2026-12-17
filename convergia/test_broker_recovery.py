"""Offline checks for broker crash recovery in jasmin.queues. No network, no broker.

Covers publisher confirms, persistent messages, restoring consumers after a
reconnect and acks from a closed channel. Run from the repository root inside
the image, as for test_content_entry_points.py:
    python convergia/test_broker_recovery.py
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from twisted.internet import defer  # noqa: E402
from txamqp.content import Content  # noqa: E402
from txamqp.message import Message  # noqa: E402

from jasmin.queues import configs  # noqa: E402
from jasmin.queues.factory import AmqpFactory, PublishConfirms, PublishNotConfirmed  # noqa: E402

SPEC_FILE = ROOT / 'misc/config/resource/amqp0-9-1.xml'


class Config:
    log_level = 'CRITICAL'
    log_file = 'stdout'
    log_format = '%(message)s'
    log_date_format = '%H:%M:%S'
    publish_confirm_timeout = 10


class Channel:
    def __init__(self):
        self.calls = []
        self.closed = False

    def confirm_select(self):
        self.calls.append(('confirm_select', {}))
        return defer.succeed(None)

    def __getattr__(self, name):
        def call(**kwargs):
            self.calls.append((name, kwargs))
            return defer.succeed(None)
        return call


def result(d):
    out = []
    d.addBoth(out.append)
    return out[0] if out else None


class Client:
    """Stands in for the txAMQP protocol behind the delegate"""

    class Queue:
        def put(self, item):
            pass

    def queue(self, key):
        return defer.succeed(self.Queue())


def open_factory():
    factory = AmqpFactory(Config())
    factory.delegate.client = Client()
    factory.preConnect()
    factory.chan = Channel()
    factory._channel_open(None)
    return factory


class Spec(unittest.TestCase):
    def test_confirm_methods_added(self):
        spec = configs.load_spec_with_confirms(str(SPEC_FILE))
        confirm = spec.classes.byname['confirm']
        self.assertEqual(confirm.id, 85)
        self.assertEqual(confirm.methods.byname['select'].id, 10)
        self.assertEqual(confirm.methods.byname['select-ok'].id, 11)
        self.assertEqual(confirm.methods.byname['select'].responses, [confirm.methods.byname['select-ok']])
        nack = spec.classes.byname['basic'].methods.byname['nack']
        self.assertEqual(nack.id, 120)
        self.assertEqual([f.name for f in nack.fields], ['delivery-tag', 'multiple', 'requeue'])

    def test_spec_that_has_them_is_unchanged(self):
        import tempfile
        import xml.etree.ElementTree as ElementTree
        root = ElementTree.parse(str(SPEC_FILE)).getroot()
        root.find("class[@name='basic']").append(ElementTree.fromstring(configs.BASIC_NACK.strip()))
        root.append(ElementTree.fromstring(configs.CONFIRM_CLASS.strip()))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, 'extended.xml')
            path.write_text(ElementTree.tostring(root, encoding='unicode'), encoding='utf-8')
            spec = configs.load_spec_with_confirms(str(path))
        basic = spec.classes.byname['basic']
        self.assertEqual([m.name for m in basic.methods].count('nack'), 1)
        self.assertEqual([c.name for c in spec.classes].count('confirm'), 1)

    def test_broker_methods_reach_the_delegate(self):
        spec = configs.load_spec_with_confirms(str(SPEC_FILE))
        basic = spec.classes.byname['basic']
        factory = open_factory()
        seen = []
        factory.publish_settled = lambda ch, tag, multiple, stored: seen.append((tag, multiple, stored))
        factory.delegate.dispatch(factory.chan, Message(basic.methods.byname['ack'], [4, True]))
        factory.delegate.dispatch(factory.chan, Message(basic.methods.byname['nack'], [5, False, True]))
        self.assertEqual(seen, [(4, True, True), (5, False, False)])


class Confirms(unittest.TestCase):
    def test_ack_single_and_multiple(self):
        confirms = PublishConfirms(object())
        ds = [confirms.expect()[1] for _ in range(4)]
        confirms.settle(2, False, True)
        self.assertEqual([d.called for d in ds], [False, True, False, False])
        confirms.settle(4, True, True)
        self.assertEqual([result(d) for d in ds], [1, 2, 3, 4])
        self.assertEqual(len(confirms.pending), 0)

    def test_nack_fails(self):
        confirms = PublishConfirms(object())
        _, d = confirms.expect()
        confirms.settle(1, False, False)
        self.assertIsInstance(result(d).value, PublishNotConfirmed)

    def test_returned_message_fails_even_when_acked(self):
        confirms = PublishConfirms(object())
        _, routed = confirms.expect('id-1')
        _, returned = confirms.expect('id-2')
        confirms.mark_returned('id-2')
        confirms.settle(2, True, True)
        self.assertEqual(result(routed), 1)
        self.assertIsInstance(result(returned).value, PublishNotConfirmed)

    def test_lost_channel_fails_everything_pending(self):
        confirms = PublishConfirms(object())
        ds = [confirms.expect()[1] for _ in range(3)]
        confirms.settle(1, False, True)
        confirms.fail_all('lost')
        self.assertEqual(result(ds[0]), 1)
        for d in ds[1:]:
            self.assertIsInstance(result(d).value, PublishNotConfirmed)

    def test_late_ack_after_timeout_is_ignored(self):
        confirms = PublishConfirms(object())
        _, d = confirms.expect()
        d.cancel()
        result(d)
        confirms.settle(1, False, True)


class Publish(unittest.TestCase):
    def test_confirmed_publish_is_persistent_mandatory_and_waits(self):
        factory = open_factory()
        content = Content(b'x', properties={'message-id': 'id-1'})
        d = factory.publish(confirm=True, exchange='messaging', routing_key='submit.sm.a', content=content)
        name, args = factory.chan.calls[-1]
        self.assertEqual(name, 'basic_publish')
        self.assertTrue(args['mandatory'])
        self.assertEqual(content.properties['delivery-mode'], 2)
        self.assertFalse(d.called)
        factory.delegate.basic_ack(factory.chan, Message(
            factory_spec().classes.byname['basic'].methods.byname['ack'], [1, False]))
        self.assertEqual(result(d), 1)

    def test_other_publishes_are_persistent_and_do_not_wait(self):
        factory = open_factory()
        content = Content(b'x', properties={'message-id': 'id-1'})
        factory.publish(exchange='messaging', routing_key='dlr.x', content=content)
        _, args = factory.chan.calls[-1]
        self.assertNotIn('mandatory', args)
        self.assertEqual(content.properties['delivery-mode'], 2)

    def test_disconnected_publish(self):
        factory = AmqpFactory(Config())
        self.assertIsNone(factory.publish(exchange='messaging', routing_key='x', content=Content(b'x')))
        failure = result(factory.publish(confirm=True, exchange='messaging', routing_key='x', content=Content(b'x')))
        self.assertIsInstance(failure.value, PublishNotConfirmed)

    def test_connection_loss_fails_waiting_publishes(self):
        factory = open_factory()
        factory.config.reconnectOnConnectionLoss = False
        factory.exitDeferred = defer.Deferred()
        d = factory.publish(confirm=True, exchange='messaging', routing_key='x',
                            content=Content(b'x', properties={'message-id': 'id-1'}))
        factory.clientConnectionLost(None, 'lost')
        self.assertIsInstance(result(d).value, PublishNotConfirmed)


class Reconnect(unittest.TestCase):
    def test_channel_ready_fires_again_after_reconnect(self):
        factory = AmqpFactory(Config())
        factory.preConnect()
        waiting = factory.channelReady
        factory.preConnect()  # a failed first attempt keeps the waiters
        self.assertIs(factory.channelReady, waiting)
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertTrue(waiting.called)
        factory.preConnect()
        self.assertIsNot(factory.channelReady, waiting)
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertTrue(factory.channelReady.called)

    def test_registered_setups_run_on_each_new_channel_only(self):
        factory = AmqpFactory(Config())
        factory.preConnect()
        runs = []

        def setup_a():
            runs.append('a')
            return defer.succeed(None)

        def subscribe(_):
            # Components register when the first channel is ready, then subscribe
            factory.register_setup('a', setup_a)
            setup_a()
        factory.channelReady.addCallback(subscribe)
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertEqual(runs, ['a'])
        factory.register_setup('b', lambda: runs.append('b') or defer.succeed(None))
        factory.register_setup('c', lambda: runs.append('c') or defer.succeed(None))
        factory.unregister_setup('c')
        factory.preConnect()
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertEqual(runs, ['a', 'a', 'b'])
        self.assertEqual(factory.chan.calls[0][0], 'confirm_select')

    def test_failing_setup_does_not_block_the_others(self):
        factory = AmqpFactory(Config())
        runs = []
        factory.register_setup('bad', lambda: defer.fail(RuntimeError('x')))
        factory.register_setup('good', lambda: runs.append('good') or defer.succeed(None))
        factory.preConnect()
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertEqual(runs, ['good'])
        self.assertTrue(factory.connected)

    def test_ack_from_a_closed_channel_is_not_sent(self):
        factory = open_factory()
        spec = factory_spec()
        deliver = spec.classes.byname['basic'].methods.byname['deliver']
        old = Message(deliver, ['tag', 7, False, 'messaging', 'submit.sm.a'])
        factory.delegate.basic_deliver(factory.chan, old)
        factory.preConnect()
        factory.chan = Channel()
        factory._channel_open(None)
        self.assertFalse(result(factory.ack(old)))
        self.assertNotIn('basic_ack', [c[0] for c in factory.chan.calls])
        current = Message(deliver, ['tag', 1, False, 'messaging', 'submit.sm.a'])
        factory.delegate.basic_deliver(factory.chan, current)
        factory.reject(current, requeue=1)
        self.assertEqual(factory.chan.calls[-1], ('basic_reject', {'delivery_tag': 1, 'requeue': 1}))

    def test_broker_channel_close_reconnects(self):
        factory = open_factory()
        lost = []

        class Transport:
            def loseConnection(self):
                lost.append(True)

        class Client:
            transport = Transport()
        factory.client = Client()
        d = factory.publish(confirm=True, exchange='messaging', routing_key='x',
                            content=Content(b'x', properties={'message-id': 'id-1'}))
        close = factory_spec().classes.byname['channel'].methods.byname['close']
        factory.channel_closed_by_broker(factory.chan, Message(close, [406, 'PRECONDITION_FAILED', 60, 80]))
        self.assertFalse(factory.connected)
        self.assertEqual(lost, [True])
        self.assertIsInstance(result(d).value, PublishNotConfirmed)


_SPEC = []


def factory_spec():
    if not _SPEC:
        _SPEC.append(configs.load_spec_with_confirms(str(SPEC_FILE)))
    return _SPEC[0]


if __name__ == '__main__':
    unittest.main()

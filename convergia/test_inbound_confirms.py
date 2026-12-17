"""Offline checks for JE-DT4: nothing the gateway acknowledges is lost to a
broker crash or outage. No network, no broker, no Redis.

- An inbound deliver_sm (MO, multipart part, receipt) is answered with
  success only once the broker confirms what it produced; otherwise the SMSC
  gets ESME_RX_T_APPN and sends it again.
- A consumer (router, receipt lookup, submit_sm_resp handling) acknowledges
  the consumed message only once the broker confirms the message it forwards.

The broker side is the real AmqpFactory on a fake channel, as in
test_broker_recovery.py. Run from the repository root inside the image:
    python convergia/test_inbound_confirms.py
"""
import logging
import pickle
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'convergia'))

from twisted.internet import defer, task  # noqa: E402
from txamqp.content import Content  # noqa: E402
from txamqp.message import Message  # noqa: E402
from smpp.pdu.operations import DeliverSM, SubmitSM, SubmitSMResp  # noqa: E402
from smpp.pdu.pdu_types import (CommandStatus, DataCoding, DataCodingDefault, EsmClass,  # noqa: E402
                                EsmClassMode, EsmClassType, EsmClassGsmFeatures, AddrTon, AddrNpi,
                                RegisteredDelivery, RegisteredDeliveryReceipt)
from smpp.twisted.protocol import DataHandlerResponse  # noqa: E402

from test_broker_recovery import open_factory, factory_spec, result  # noqa: E402
from jasmin.queues import factory as factory_module  # noqa: E402
from jasmin.managers.listeners import SMPPClientSMListener  # noqa: E402
from jasmin.managers.configs import SMPPClientSMListenerConfig  # noqa: E402
from jasmin.managers.dlr import DLRLookup  # noqa: E402
from jasmin.managers.content import DLR  # noqa: E402
from jasmin.protocols.smpp.configs import SMPPClientConfig  # noqa: E402
from jasmin.protocols.smpp.operations import SMPPOperationFactory  # noqa: E402
from jasmin.routing.Routables import RoutableDeliverSm  # noqa: E402
from jasmin.routing.jasminApi import Connector  # noqa: E402
from jasmin.routing.router import RouterPB  # noqa: E402

QUIET = logging.getLogger('je-dt4-tests')
QUIET.disabled = True


def published(factory):
    return [args for name, args in factory.chan.calls if name == 'basic_publish']


def calls(factory, name, chan=None):
    return [args for n, args in (chan or factory.chan).calls if n == name]


def acks_on_any_channel(factory, old_chan):
    return calls(factory, 'basic_ack', old_chan) + calls(factory, 'basic_ack')


def settle_next(factory, stored=True):
    """Answer the oldest publish waiting for a confirm"""
    tag = next(iter(factory.confirms.pending))
    factory.publish_settled(factory.chan, tag, False, stored)


def settle_all(factory, d, limit=10):
    """Confirm publishes one by one until d fires"""
    for _ in range(limit):
        if d.called or not factory.confirms.pending:
            break
        settle_next(factory)
    return d


def consumed(factory, tag, content, routing_key='q'):
    """A message delivered to us on the factory's current channel"""
    deliver = factory_spec().classes.byname['basic'].methods.byname['deliver']
    msg = Message(deliver, ['ctag', tag, False, 'messaging', routing_key])
    msg.content = content
    factory.delegate.basic_deliver(factory.chan, msg)
    return msg


def new_channel(factory):
    """The broker connection dropped and came back with a new channel"""
    from test_broker_recovery import Channel
    factory.preConnect()
    factory.chan = Channel()
    factory._channel_open(None)


class Redis:
    """Dict-backed stand-in for the txredisapi calls used here"""

    def __init__(self, data=None):
        self.data = data or {}
        self.deleted = []

    def hset(self, key, field, value):
        h = self.data.setdefault(key, {})
        new = field not in h
        h[field] = value
        return defer.succeed(1 if new else 0)

    def expire(self, key, seconds):
        return defer.succeed(1)

    def hvals(self, key):
        return defer.succeed(list(self.data.get(key, {}).values()))

    def hgetall(self, key):
        return defer.succeed(dict(self.data.get(key, {})))

    def hmset(self, key, values):
        self.data.setdefault(key, {}).update(values)
        return defer.succeed(True)

    def delete(self, key):
        self.deleted.append(key)
        self.data.pop(key, None)
        return defer.succeed(1)


class ClientFactory:
    def __init__(self):
        self.config = SMPPClientConfig(id='lab')


def listener(factory, redis=None):
    lst = SMPPClientSMListener.__new__(SMPPClientSMListener)
    lst.config = SMPPClientSMListenerConfig()
    lst.SMPPClientFactory = ClientFactory()
    lst.SMPPOperationFactory = SMPPOperationFactory(lst.SMPPClientFactory.config)
    lst.amqpBroker = factory
    lst.redisClient = redis if redis is not None else Redis()
    lst.RouterPB = None
    lst.interceptorpb_client = None
    lst.rejectTimers = {}
    lst.submit_retrials = {}
    lst.pickleProtocol = 2
    lst.log = QUIET
    return lst


def deliver_sm(short_message, udh=False, receipt=False):
    esm = EsmClass(EsmClassMode.DEFAULT, EsmClassType.DEFAULT)
    if udh:
        esm = EsmClass(EsmClassMode.DEFAULT, EsmClassType.DEFAULT, [EsmClassGsmFeatures.UDHI_INDICATOR_SET])
    if receipt:
        esm = EsmClass(EsmClassMode.DEFAULT, EsmClassType.SMSC_DELIVERY_RECEIPT)
    return DeliverSM(source_addr=b'15559990001', destination_addr=b'15551230100',
                     esm_class=esm, data_coding=DataCoding(schemeData=DataCodingDefault.SMSC_DEFAULT_ALPHABET),
                     short_message=short_message)


def inbound(lst, pdu):
    return lst.deliver_sm_event_post_interception(routable=RoutableDeliverSm(pdu, Connector('lab')),
                                                  smpp=None)


def status_of(response):
    if isinstance(response, DataHandlerResponse):
        return response.status
    return CommandStatus.ESME_ROK if response is None else response


RECEIPT = (b'id:4D2 sub:001 dlvrd:001 submit date:2612171200 done date:2612171201 '
           b'stat:DELIVRD err:000 text:')
PART1 = b'\x05\x00\x03\x2a\x02\x01' + b'first half '
PART2 = b'\x05\x00\x03\x2a\x02\x02' + b'second half'


class PublishBeforeAck(unittest.TestCase):
    def setUp(self):
        self.clock = task.Clock()
        self.original = factory_module.reactor
        factory_module.reactor = self.clock

    def tearDown(self):
        factory_module.reactor = self.original

    def test_confirmed_forward(self):
        factory = open_factory()
        msg = consumed(factory, 1, Content(b'in'))
        d = factory.publish_before_ack(msg, exchange='messaging', routing_key='out',
                                       content=Content(b'x', properties={'message-id': 'm1'}))
        self.assertFalse(d.called)
        self.assertTrue(published(factory)[-1]['mandatory'])
        settle_next(factory)
        self.assertIs(result(d), True)

    def test_refused_forward_is_retried_while_the_message_is_held(self):
        factory = open_factory()
        msg = consumed(factory, 1, Content(b'in'))
        d = factory.publish_before_ack(msg, exchange='messaging', routing_key='out',
                                       content=Content(b'x', properties={'message-id': 'm1'}))
        settle_next(factory, stored=False)
        self.assertFalse(d.called)
        self.assertEqual(len(published(factory)), 1)
        self.clock.advance(1)
        self.assertEqual(len(published(factory)), 2)
        settle_next(factory)
        self.assertIs(result(d), True)

    def test_forward_stops_when_the_consumed_message_channel_closes(self):
        factory = open_factory()
        msg = consumed(factory, 1, Content(b'in'))
        d = factory.publish_before_ack(msg, exchange='messaging', routing_key='out',
                                       content=Content(b'x', properties={'message-id': 'm1'}))
        settle_next(factory, stored=False)
        new_channel(factory)
        self.clock.advance(1)
        self.assertIs(result(d), False)
        self.assertEqual(published(factory), [])  # nothing sent on the new channel


class InboundFromSmsc(unittest.TestCase):
    def test_mo_answered_only_after_the_broker_confirms(self):
        factory = open_factory()
        d = inbound(listener(factory), deliver_sm(b'hello'))
        self.assertFalse(d.called)
        self.assertEqual(published(factory)[-1]['routing_key'], 'deliver.sm.lab')
        settle_next(factory)
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)

    def test_mo_refused_by_the_broker_asks_the_smsc_to_retry(self):
        factory = open_factory()
        d = inbound(listener(factory), deliver_sm(b'hello'))
        settle_next(factory, stored=False)
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_RX_T_APPN)

    def test_mo_while_the_broker_is_down_asks_the_smsc_to_retry(self):
        factory = open_factory()
        factory.connected = False
        self.assertEqual(status_of(result(inbound(listener(factory), deliver_sm(b'hello')))),
                         CommandStatus.ESME_RX_T_APPN)

    def test_receipt_refused_by_the_broker_asks_the_smsc_to_retry(self):
        factory = open_factory()
        d = inbound(listener(factory), deliver_sm(RECEIPT, receipt=True))
        self.assertEqual(published(factory)[-1]['routing_key'], 'dlr.deliver_sm')
        settle_next(factory, stored=False)
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_RX_T_APPN)

    def test_receipt_confirmed(self):
        factory = open_factory()
        d = settle_all(factory, inbound(listener(factory), deliver_sm(RECEIPT, receipt=True)))
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)


class InboundMultipart(unittest.TestCase):
    def test_last_part_sent_again_after_a_refused_assembly_is_assembled_once(self):
        factory = open_factory()
        redis = Redis()
        lst = listener(factory, redis)
        d = settle_all(factory, inbound(lst, deliver_sm(PART1, udh=True)))
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)

        # Last part: the assembled message is refused, so the SMSC must retry
        d = inbound(lst, deliver_sm(PART2, udh=True))
        assembled = published(factory)[-1]
        self.assertFalse(pickle.loads(assembled['content'].body).pdu.params['short_message'].startswith(b'\x05'))
        settle_next(factory, stored=False)
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_RX_T_APPN)
        (key,) = [k for k in redis.data if k.startswith('longDeliverSm:lab:42:')]
        self.assertEqual(len(redis.data[key]), 2, 'parts kept')

        # The SMSC sends the last part again: assembled and stored this time
        before = len(published(factory))
        d = settle_all(factory, inbound(lst, deliver_sm(PART2, udh=True)))
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)
        bodies = [pickle.loads(a['content'].body).pdu.params['short_message'] for a in published(factory)[before:]]
        self.assertIn(b'first half second half', bodies)
        self.assertIn(key, redis.deleted)

        # A late duplicate of the last part cannot assemble it a second time
        before = len(published(factory))
        d = settle_all(factory, inbound(lst, deliver_sm(PART2, udh=True)))
        self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)
        bodies = [pickle.loads(a['content'].body).pdu.params['short_message'] for a in published(factory)[before:]]
        self.assertNotIn(b'first half second half', bodies)

    def test_duplicate_first_part_still_assembles_once(self):
        factory = open_factory()
        lst = listener(factory, Redis())
        before = len(published(factory))
        for part in (PART1, PART1, PART2):
            d = settle_all(factory, inbound(lst, deliver_sm(part, udh=True)))
            self.assertEqual(status_of(result(d)), CommandStatus.ESME_ROK)
        bodies = [pickle.loads(a['content'].body).pdu.params['short_message'] for a in published(factory)[before:]]
        self.assertEqual(bodies.count(b'first half second half'), 1)


class Connector_:
    cid = 'http1'
    _type = 'http'


class Route:
    def getConnector(self):
        return Connector_()

    def __repr__(self):
        return 'StaticMORoute'


class Table:
    def getRouteFor(self, routable):
        return Route()


class Queue:
    def get(self):
        return defer.Deferred()


def router(factory):
    r = RouterPB.__new__(RouterPB)
    r.amqpBroker = factory
    r.log = QUIET
    r.deliver_sm_q = Queue()
    r.getMORoutingTable = lambda: Table()
    return r


def routed_message(factory, tag=5):
    routable = RoutableDeliverSm(deliver_sm(b'hello'), Connector('lab'))
    content = Content(pickle.dumps(routable, 2), properties={
        'message-id': 'mo-1',
        'headers': {'connector-id': 'lab', 'concatenated': False, 'will_be_concatenated': False}})
    return consumed(factory, tag, content, 'deliver.sm.lab')


class Router(unittest.TestCase):
    def test_routed_mo_acknowledged_after_its_forward_is_confirmed(self):
        factory = open_factory()
        msg = routed_message(factory)
        d = router(factory).deliver_sm_callback(msg)
        self.assertEqual(published(factory)[-1]['routing_key'], 'deliver_sm_thrower.http')
        self.assertEqual(calls(factory, 'basic_ack'), [], 'not acknowledged before the confirm')
        settle_next(factory)
        result(d)
        self.assertEqual(calls(factory, 'basic_ack'), [{'delivery_tag': 5}])

    def test_routed_mo_not_acknowledged_when_its_channel_closes(self):
        factory = open_factory()
        msg = routed_message(factory)
        d = router(factory).deliver_sm_callback(msg)
        old_chan = factory.chan
        new_channel(factory)  # fails the waiting confirm, the broker requeues msg
        result(d)
        self.assertEqual(acks_on_any_channel(factory, old_chan), [])


class LookupConfig:
    dlr_lookup_max_retries = 2
    log_privacy = True


def lookup(factory, redis):
    lk = DLRLookup.__new__(DLRLookup)
    lk.amqpBroker = factory
    lk.redisClient = redis
    lk.config = LookupConfig()
    lk.log = QUIET
    lk.lookup_retrials = {}
    lk.requeue_timers = {}
    return lk


def receipt_message(factory, tag=9):
    content = DLR(pdu_type=deliver_sm(RECEIPT).id, msgid='4D2', status='DELIVRD', cid='lab',
                  dlr_details={'id': '4D2', 'sub': '001', 'dlvrd': '001', 'sdate': '2612171200',
                               'ddate': '2612171201', 'stat': 'DELIVRD', 'err': '000', 'text': ''})
    return consumed(factory, tag, content, 'dlr.deliver_sm')


def mapped_redis():
    return Redis({'queue-msgid:4D2': {'msgid': 'q-1', 'connector_type': 'httpapi'},
                  'dlr:q-1': {'sc': 'httpapi', 'url': 'http://receipts.invalid/dlr', 'level': 3,
                              'method': 'POST', 'connector': 'lab', 'expiry': 86400}})


class ReceiptLookup(unittest.TestCase):
    def test_receipt_acknowledged_and_mapping_removed_after_the_confirm(self):
        factory = open_factory()
        redis = mapped_redis()
        msg = receipt_message(factory)
        d = lookup(factory, redis).deliver_sm_dlr_callback(msg)
        self.assertEqual(published(factory)[-1]['routing_key'], 'dlr_thrower.http')
        self.assertEqual(redis.deleted, [])
        self.assertEqual(calls(factory, 'basic_ack'), [])
        settle_next(factory)
        result(d)
        self.assertEqual(redis.deleted, ['dlr:q-1'])
        self.assertEqual(calls(factory, 'basic_ack'), [{'delivery_tag': 9}])

    def test_receipt_kept_when_its_channel_closes_before_the_confirm(self):
        factory = open_factory()
        redis = mapped_redis()
        msg = receipt_message(factory)
        d = lookup(factory, redis).deliver_sm_dlr_callback(msg)
        old_chan = factory.chan
        new_channel(factory)
        result(d)
        self.assertEqual(acks_on_any_channel(factory, old_chan), [])
        self.assertEqual(redis.deleted, [], 'mapping kept for the redelivery')
        self.assertIn('dlr:q-1', redis.data)
        self.assertEqual(calls(factory, 'basic_ack') + calls(factory, 'basic_reject'), [])


def submit_sm_resp(status=CommandStatus.ESME_ROK):
    request = SubmitSM(source_addr=b'Lab', destination_addr=b'15550000000', short_message=b'hi',
                       esm_class=EsmClass(EsmClassMode.DEFAULT, EsmClassType.DEFAULT),
                       source_addr_ton=AddrTon.ALPHANUMERIC, source_addr_npi=AddrNpi.UNKNOWN,
                       dest_addr_ton=AddrTon.INTERNATIONAL, dest_addr_npi=AddrNpi.ISDN,
                       registered_delivery=RegisteredDelivery(RegisteredDeliveryReceipt.SMSC_DELIVERY_RECEIPT_REQUESTED))

    class R:
        pass
    r = R()
    r.request = request
    r.response = SubmitSMResp(message_id='4D2', status=status)
    return r


def mt_message(factory, tag=3):
    content = Content(b'', properties={'message-id': 'q-1', 'headers': {}, 'priority': 1,
                                       'reply-to': 'submit.sm.resp.lab'})
    return consumed(factory, tag, content, 'submit.sm.lab')


class SubmitSmResp(unittest.TestCase):
    def test_mt_acknowledged_after_receipt_matching_data_is_confirmed(self):
        factory = open_factory()
        lst = listener(factory)
        lst.submit_retrials['q-1'] = 1
        msg = mt_message(factory)
        d = lst.submit_sm_resp_event(submit_sm_resp(), msg)
        self.assertEqual(published(factory)[-1]['routing_key'], 'dlr.submit_sm_resp')
        self.assertEqual(calls(factory, 'basic_ack'), [], 'not acknowledged before the confirm')
        settle_next(factory)
        result(d)
        self.assertEqual(calls(factory, 'basic_ack'), [{'delivery_tag': 3}])

    def test_mt_not_acknowledged_when_its_channel_closes_before_the_confirm(self):
        factory = open_factory()
        lst = listener(factory)
        lst.submit_retrials['q-1'] = 1
        msg = mt_message(factory)
        d = lst.submit_sm_resp_event(submit_sm_resp(), msg)
        old_chan = factory.chan
        new_channel(factory)
        result(d)
        self.assertEqual(acks_on_any_channel(factory, old_chan), [])


if __name__ == '__main__':
    unittest.main(verbosity=2)

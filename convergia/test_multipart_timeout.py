"""Offline checks for JE-02 JE-DT2: sending continues when the provider does
not answer a multipart (long) message. No network, no broker, no SMSC.

- When not every part is answered within the response timer, the long
  submit_sm transaction fails with SMPPRequestTimoutError, so the submit_sm
  listener requeues the message instead of waiting on it forever (with a
  prefetch of 1, a message never acknowledged or requeued stops the
  connector).
- An answered long message completes as before.

The engine change is a backport of upstream jookies/jasmin db78dd64
(PR #1263); upstream added no test for it.

The client protocol is the real SMPPClientProtocol on a fake clock; the
listener is the real SMPPClientSMListener on the fake broker channel of
test_inbound_confirms.py. Run from the repository root inside the image:
    python convergia/test_multipart_timeout.py
"""
import pickle
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'convergia'))

from twisted.internet import defer, task  # noqa: E402
from twisted.python.failure import Failure  # noqa: E402
from txamqp.content import Content  # noqa: E402
from smpp.pdu.error import SMPPRequestTimoutError  # noqa: E402
from smpp.pdu.operations import SubmitSMResp  # noqa: E402

from test_broker_recovery import open_factory, result  # noqa: E402
from test_inbound_confirms import QUIET, calls, consumed, listener  # noqa: E402
from jasmin.managers import listeners as listeners_module  # noqa: E402
from jasmin.protocols.smpp import protocol as protocol_module  # noqa: E402
from jasmin.protocols.smpp.configs import SMPPClientConfig  # noqa: E402
from jasmin.protocols.smpp.operations import SMPPOperationFactory  # noqa: E402
from jasmin.protocols.smpp.protocol import SMPPClientProtocol  # noqa: E402

TIMEOUT = 2


def long_pdu(split='udh'):
    opfactory = SMPPOperationFactory(SMPPClientConfig(id='lab'), long_content_split=split)
    pdu = opfactory.SubmitSM(short_message=b'native-multipart-timeout-' * 20, data_coding=0,
                             source_addr=b'15559990001', destination_addr=b'15551230100')
    assert hasattr(pdu, 'nextPdu'), 'expected a long message'
    return pdu


class Stats:
    def set(self, *args):
        pass

    def inc(self, *args):
        pass


class Factory:
    stats = Stats()


def client(clock):
    p = SMPPClientProtocol()
    p.factory = Factory()
    p.callLater = clock.callLater
    p.log = QUIET
    p.sent = []
    p.sendPDU = p.sent.append
    p.shutdowns = []
    p.shutdown = lambda: p.shutdowns.append(True)
    return p


class FakeClock(unittest.TestCase):
    def setUp(self):
        self.clock = task.Clock()
        self.saved = protocol_module.reactor, listeners_module.reactor
        protocol_module.reactor = listeners_module.reactor = self.clock

    def tearDown(self):
        protocol_module.reactor, listeners_module.reactor = self.saved


class LongTransaction(FakeClock):
    def test_unanswered_long_message_fails_its_transaction(self):
        for split in ('udh', 'sar'):
            with self.subTest(split=split):
                p = client(self.clock)
                d = p.doSendRequest(long_pdu(split), TIMEOUT)
                self.assertGreaterEqual(len(p.sent), 2)
                self.assertFalse(d.called)
                self.clock.advance(TIMEOUT)
                self.assertTrue(d.called, 'long transaction ended at its timer')
                failure = result(d)
                self.assertIsInstance(failure, Failure)
                self.assertTrue(failure.check(SMPPRequestTimoutError))
                self.assertEqual(p.longSubmitSmTxns, {})
                self.assertTrue(p.shutdowns, 'the part timers still unbind')

    def test_answered_long_message_completes_as_before(self):
        p = client(self.clock)
        d = p.doSendRequest(long_pdu(), TIMEOUT)
        for part in p.sent:
            p.endOutboundTransaction(SubmitSMResp(seqNum=part.seqNum, message_id='4D2'))
        self.assertTrue(d.called)
        self.assertEqual(result(d).response.params['message_id'], b'4D2')
        self.clock.advance(TIMEOUT * 3)
        self.assertEqual(p.shutdowns, [])
        self.assertEqual(p.longSubmitSmTxns, {})


class Queue:
    def get(self):
        return defer.Deferred()


class Listener(FakeClock):
    def test_unanswered_long_message_is_requeued_not_held(self):
        factory = open_factory()
        lst = listener(factory)
        lst.qos_last_submit_sm_at = None
        lst.submit_sm_q = Queue()
        p = client(self.clock)
        p.isBound = lambda: True
        p.sendDataRequest = lambda pdu: p.doSendRequest(pdu, TIMEOUT)
        lst.SMPPClientFactory.smpp = p
        content = Content(pickle.dumps(long_pdu(), 2),
                          properties={'message-id': 'q-1', 'priority': 0, 'reply-to': 'submit.sm.resp.lab',
                                      'headers': {'created_at': '2026-12-17 12:00:00'}})
        msg = consumed(factory, 7, content, 'submit.sm.lab')
        d = lst.submit_sm_callback(msg)
        self.clock.advance(TIMEOUT)
        self.assertTrue(d.called, 'listener stops waiting at the timer')
        self.assertEqual(calls(factory, 'basic_reject'), [], 'held for requeue_delay first')
        self.clock.advance(lst.SMPPClientFactory.config.requeue_delay)
        self.assertEqual(calls(factory, 'basic_reject'), [{'delivery_tag': 7, 'requeue': 1}])
        self.assertEqual(calls(factory, 'basic_ack'), [])


if __name__ == '__main__':
    unittest.main(verbosity=2)

"""Offline checks for the delivery receipt mapping in jasmin.managers.clients.
No network, no broker, no Redis.

A submit_sm that requests a receipt is accepted only after Redis has stored
its receipt mapping, and the mapping is stored before the message is
published, so a receipt can never arrive for an accepted message that has no
mapping. Run from the repository root inside the image, as for
test_broker_recovery.py:
    python convergia/test_dlr_mapping.py
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from twisted.internet import defer, task  # noqa: E402
from smpp.pdu.operations import SubmitSM  # noqa: E402
from smpp.pdu.pdu_types import (RegisteredDelivery, RegisteredDeliveryReceipt,  # noqa: E402
                                AddrTon, AddrNpi)

from jasmin.managers import clients  # noqa: E402
from jasmin.managers.clients import SMPPClientManagerPB  # noqa: E402
from jasmin.protocols.smpp.protocol import SMPPServerProtocol  # noqa: E402
from jasmin.queues.factory import PublishNotConfirmed  # noqa: E402

CID = 'lab'


class Config:
    log_level = 'CRITICAL'
    log_file = 'stdout'
    log_rotate = 'W6'
    log_format = '%(message)s'
    log_date_format = '%H:%M:%S'
    pickle_protocol = 2
    dlr_map_timeout = 10


class Journal(list):
    """Records broker and Redis calls in the order they happen"""


class Broker:
    def __init__(self, journal, confirm=True):
        self.journal = journal
        self.connected = True
        self.confirm = confirm

    def publish(self, **args):
        self.journal.append(('publish', args['routing_key'], args['content'].properties['message-id']))
        if self.confirm:
            return defer.succeed(1)
        return defer.fail(PublishNotConfirmed('the broker refused it (basic.nack)'))


class Redis:
    """mode: 'ok' answers at once, 'error' fails, 'hang' never answers"""

    def __init__(self, journal, mode='ok', connected=True):
        self.journal = journal
        self.mode = mode
        self.connected = connected

    def __repr__(self):
        if not self.connected:
            return '<Redis Connection: Not connected>'
        return '<Redis Connection: redis:6379 - 1 connection(s)>'

    def _answer(self, name, *args):
        self.journal.append((name,) + args)
        if self.mode == 'ok':
            return defer.succeed(True)
        if self.mode == 'error':
            return defer.fail(ConnectionError('Lost connection'))
        return defer.Deferred()

    def hmset(self, key, values):
        return self._answer('hmset', key, dict(values))

    def expire(self, key, seconds):
        return self._answer('expire', key, seconds)


class ConnectorConfig:
    dlr_expiry = 86400


def manager(journal, redis_mode='ok', redis_connected=True, broker_confirm=True, redis=True):
    m = SMPPClientManagerPB(Config())
    m.amqpBroker = Broker(journal, broker_confirm)
    m.redisClient = Redis(journal, redis_mode, redis_connected) if redis else None
    m.connectors.append({'id': CID, 'config': ConnectorConfig()})
    return m


def pdu(receipt=RegisteredDeliveryReceipt.SMSC_DELIVERY_RECEIPT_REQUESTED):
    return SubmitSM(
        source_addr_ton=AddrTon.ALPHANUMERIC,
        source_addr_npi=AddrNpi.UNKNOWN,
        source_addr=b'Lab',
        dest_addr_ton=AddrTon.INTERNATIONAL,
        dest_addr_npi=AddrNpi.ISDN,
        destination_addr=b'15550000000',
        short_message=b'receipt mapping test',
        registered_delivery=RegisteredDelivery(receipt))


def smpp_server_source(system_id='client1'):
    proto = SMPPServerProtocol.__new__(SMPPServerProtocol)
    proto.system_id = system_id

    class Factory:
        class config:
            dlr_expiry = 3600
    proto.factory = Factory()
    return proto


def result(d):
    out = []
    d.addBoth(out.append)
    return out[0] if out else None


def http_submit(m, dlr_url='http://receipts.invalid/dlr'):
    return m.perspective_submit_sm(uid='u1', cid=CID, SubmitSmPDU=pdu(), submit_sm_bill=None,
                                   pickled=False, dlr_url=dlr_url, dlr_level=3,
                                   dlr_method='POST', dlr_connector=CID, source_connector='httpapi')


def smpp_submit(m, receipt=RegisteredDeliveryReceipt.SMSC_DELIVERY_RECEIPT_REQUESTED):
    return m.perspective_submit_sm(uid='u1', cid=CID, SubmitSmPDU=pdu(receipt), submit_sm_bill=None,
                                   pickled=False, source_connector=smpp_server_source())


class MappingBeforePublish(unittest.TestCase):
    def test_http_receipt_mapping_is_stored_before_publishing(self):
        journal = Journal()
        msgid = result(http_submit(manager(journal)))
        self.assertIsInstance(msgid, str)
        self.assertEqual([c[0] for c in journal], ['hmset', 'expire', 'publish'])
        self.assertEqual(journal[0][1], 'dlr:%s' % msgid)
        self.assertEqual(journal[0][2]['sc'], 'httpapi')
        self.assertEqual(journal[0][2]['level'], 3)
        self.assertEqual(journal[1], ('expire', 'dlr:%s' % msgid, 86400))
        self.assertEqual(journal[2][2], msgid)

    def test_smpp_receipt_mapping_is_stored_before_publishing(self):
        journal = Journal()
        msgid = result(smpp_submit(manager(journal)))
        self.assertIsInstance(msgid, str)
        self.assertEqual([c[0] for c in journal], ['hmset', 'expire', 'publish'])
        self.assertEqual(journal[0][2]['sc'], 'smppsapi')
        self.assertEqual(journal[0][2]['system_id'], 'client1')
        self.assertEqual(journal[1], ('expire', 'dlr:%s' % msgid, 3600))

    def test_no_receipt_requested_needs_no_redis(self):
        journal = Journal()
        msgid = result(http_submit(manager(journal, redis=False), dlr_url=None))
        self.assertIsInstance(msgid, str)
        self.assertEqual([c[0] for c in journal], ['publish'])

        journal = Journal()
        m = manager(journal, redis=False)
        msgid = result(smpp_submit(m, RegisteredDeliveryReceipt.NO_SMSC_DELIVERY_RECEIPT_REQUESTED))
        self.assertIsInstance(msgid, str)
        self.assertEqual([c[0] for c in journal], ['publish'])


class RefusedWithoutMapping(unittest.TestCase):
    def test_redis_not_connected_refuses_without_publishing(self):
        for submit in (http_submit, smpp_submit):
            journal = Journal()
            self.assertIs(result(submit(manager(journal, redis_connected=False))), False)
            self.assertEqual(journal, [])

    def test_no_redis_client_refuses(self):
        journal = Journal()
        self.assertIs(result(http_submit(manager(journal, redis=False))), False)
        self.assertEqual(journal, [])

    def test_redis_error_refuses_without_publishing(self):
        journal = Journal()
        self.assertIs(result(http_submit(manager(journal, redis_mode='error'))), False)
        self.assertNotIn('publish', [c[0] for c in journal])

    def test_redis_that_does_not_answer_times_out_and_refuses(self):
        clock = task.Clock()
        original = clients.reactor
        clients.reactor = clock
        try:
            journal = Journal()
            d = http_submit(manager(journal, redis_mode='hang'))
            self.assertFalse(d.called)
            clock.advance(Config.dlr_map_timeout - 1)
            self.assertFalse(d.called)
            clock.advance(1)
            self.assertIs(result(d), False)
            self.assertNotIn('publish', [c[0] for c in journal])
        finally:
            clients.reactor = original

    def test_broker_refusal_still_refuses_after_mapping(self):
        # The mapping is left to expire; no receipt can arrive for a message
        # that was never published.
        journal = Journal()
        self.assertIs(result(http_submit(manager(journal, broker_confirm=False))), False)
        self.assertEqual([c[0] for c in journal], ['hmset', 'expire', 'publish'])


class Setting(unittest.TestCase):
    def test_dlr_map_timeout_default(self):
        from jasmin.managers.configs import SMPPClientPBConfig
        self.assertEqual(SMPPClientPBConfig().dlr_map_timeout, 10)


if __name__ == '__main__':
    unittest.main(verbosity=2)

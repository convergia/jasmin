"""Offline checks for JE-02 JE-DT1: a message the provider throttles (or
answers with another retryable error) gets receipts for its final outcome
only. No network, no broker, no Redis.

- An attempt the gateway will retry publishes no dlr.submit_sm_resp, so the
  customer gets no failure receipt for it and the receipt mapping is kept.
- The final attempt (accepted, or out of retries) publishes it, confirmed
  before the submit_sm is acknowledged, as before.

The listener and DLRLookup are the real classes on the fake broker channel
of test_inbound_confirms.py. Run from the repository root inside the image:
    python convergia/test_throttled_receipts.py
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'convergia'))

from smpp.pdu.pdu_types import (AddrNpi, AddrTon, CommandStatus,  # noqa: E402
                                RegisteredDeliveryReceipt)

from test_broker_recovery import open_factory, result  # noqa: E402
from test_inbound_confirms import (Redis, calls, consumed, listener, lookup,  # noqa: E402
                                   mt_message, published, settle_all, submit_sm_resp)

THROTTLED = CommandStatus.ESME_RTHROTTLED
ROK = CommandStatus.ESME_ROK


def http_map():
    return Redis({'dlr:q-1': {'sc': 'httpapi', 'url': 'http://receipts.invalid/dlr', 'level': 3,
                              'method': 'POST', 'connector': 'lab', 'expiry': 86400}})


def smpps_map(rd=RegisteredDeliveryReceipt.SMSC_DELIVERY_RECEIPT_REQUESTED_FOR_FAILURE):
    return Redis({'dlr:q-1': {'sc': 'smppsapi', 'system_id': 'customer', 'expiry': 86400,
                              'source_addr_ton': str(AddrTon.ALPHANUMERIC),
                              'source_addr_npi': str(AddrNpi.UNKNOWN), 'source_addr': 'Lab',
                              'dest_addr_ton': str(AddrTon.INTERNATIONAL),
                              'dest_addr_npi': str(AddrNpi.ISDN), 'destination_addr': '15550000000',
                              'sub_date': '2612171200', 'rd_receipt': str(rd)}})


def receipts_to_submit_sm_resp(factory):
    return [p for p in published(factory) if p['routing_key'] == 'dlr.submit_sm_resp']


def throwers(factory):
    return [(p['routing_key'], p['content'].properties['headers'].get('message_status') or
             p['content'].body) for p in published(factory) if p['routing_key'].startswith('dlr_thrower.')]


def body_status(content):
    body = content.body
    return body.decode() if isinstance(body, bytes) else body


class Attempts:
    """Run submit_sm_resp attempts through the listener, then what it
    published through DLRLookup, as the gateway does."""

    def __init__(self, redis):
        self.factory = open_factory()
        self.redis = redis
        self.lst = listener(self.factory)

    def attempt(self, number, status, tag):
        self.lst.submit_retrials['q-1'] = number
        d = self.lst.submit_sm_resp_event(submit_sm_resp(status), mt_message(self.factory, tag))
        settle_all(self.factory, d)
        result(d)
        for timer in self.lst.rejectTimers.values():
            if timer.active():
                timer.cancel()
        self.lst.rejectTimers.clear()
        return d

    def lookup_all(self):
        lk = lookup(self.factory, self.redis)
        lk.config.smpp_receipt_on_success_submit_sm_resp = False  # the DLRLookupConfig default
        for tag, p in enumerate(receipts_to_submit_sm_resp(self.factory), 100):
            d = lk.submit_sm_resp_dlr_callback(consumed(self.factory, tag, p['content'], 'dlr.submit_sm_resp'))
            settle_all(self.factory, d)
            result(d)


class RetriedAttempt(unittest.TestCase):
    def test_throttled_attempt_that_will_be_retried_publishes_no_receipt(self):
        run = Attempts(http_map())
        run.attempt(1, THROTTLED, tag=3)
        self.assertEqual(receipts_to_submit_sm_resp(run.factory), [])
        self.assertEqual(calls(run.factory, 'basic_ack'), [], 'requeued, not acknowledged')

    def test_no_retryable_status_publishes_a_receipt_while_retries_remain(self):
        for name in listener(open_factory()).config.submit_error_retrial:
            with self.subTest(status=name):
                run = Attempts(http_map())
                run.attempt(1, getattr(CommandStatus, name), tag=3)
                self.assertEqual(receipts_to_submit_sm_resp(run.factory), [])


class FinalAttempt(unittest.TestCase):
    def test_accepted_retry_gets_the_success_receipt_and_keeps_the_mapping(self):
        run = Attempts(http_map())
        run.attempt(1, THROTTLED, tag=3)
        run.attempt(2, ROK, tag=4)
        self.assertEqual([body_status(p['content']) for p in receipts_to_submit_sm_resp(run.factory)],
                         ['ESME_ROK'])
        self.assertEqual(calls(run.factory, 'basic_ack')[:1], [{'delivery_tag': 4}])
        run.lookup_all()
        self.assertEqual(throwers(run.factory), [('dlr_thrower.http', 'ESME_ROK')])
        self.assertIn('dlr:q-1', run.redis.data, 'mapping kept for the terminal receipt')
        self.assertEqual(run.redis.data['queue-msgid:4D2']['msgid'], 'q-1')

    def test_out_of_retries_gets_one_failure_receipt(self):
        run = Attempts(http_map())
        count = run.lst.config.submit_error_retrial['ESME_RTHROTTLED']['count']
        for number in range(1, count + 1):
            run.attempt(number, THROTTLED, tag=number)
        self.assertEqual([body_status(p['content']) for p in receipts_to_submit_sm_resp(run.factory)],
                         ['ESME_RTHROTTLED'])
        self.assertEqual(calls(run.factory, 'basic_ack'), [{'delivery_tag': count}])
        run.lookup_all()
        self.assertEqual(throwers(run.factory), [('dlr_thrower.http', 'ESME_RTHROTTLED')])
        self.assertNotIn('dlr:q-1', run.redis.data, 'failed message: mapping removed')

    def test_error_that_is_never_retried_gets_its_failure_receipt_at_once(self):
        run = Attempts(http_map())
        run.attempt(1, CommandStatus.ESME_RINVDSTADR, tag=3)
        self.assertEqual([body_status(p['content']) for p in receipts_to_submit_sm_resp(run.factory)],
                         ['ESME_RINVDSTADR'])
        run.lookup_all()
        self.assertEqual(throwers(run.factory), [('dlr_thrower.http', 'ESME_RINVDSTADR')])


class SmppCustomer(unittest.TestCase):
    def test_failure_only_receipt_not_sent_for_a_retry_that_is_accepted(self):
        run = Attempts(smpps_map())
        run.attempt(1, THROTTLED, tag=3)
        run.attempt(2, ROK, tag=4)
        run.lookup_all()
        self.assertEqual(throwers(run.factory), [])
        self.assertEqual(run.redis.data['queue-msgid:4D2']['connector_type'], 'smppsapi')

    def test_failure_only_receipt_sent_when_retries_run_out(self):
        run = Attempts(smpps_map())
        count = run.lst.config.submit_error_retrial['ESME_RTHROTTLED']['count']
        for number in range(1, count + 1):
            run.attempt(number, THROTTLED, tag=number)
        run.lookup_all()
        self.assertEqual([key for key, _ in throwers(run.factory)], ['dlr_thrower.smpps'])


if __name__ == '__main__':
    unittest.main(verbosity=2)

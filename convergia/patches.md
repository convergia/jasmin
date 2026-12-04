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

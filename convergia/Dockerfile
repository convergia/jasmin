FROM python:3.10.19-slim-bookworm@sha256:23f63358922e79a794f71be8f3723c84e5ccca9638af3f74456dc73d6184499e
ARG SOURCE_COMMIT
LABEL org.opencontainers.image.source="https://github.com/convergia/jasmin"
LABEL org.opencontainers.image.revision=$SOURCE_COMMIT
LABEL org.opencontainers.image.licenses="Apache-2.0"
WORKDIR /src
COPY convergia/requirements.txt /build/requirements.txt
RUN pip install --no-cache-dir --no-deps -r /build/requirements.txt
# txAMQP3 and smpp.twisted3 pin Twisted~=23.10.0 in metadata only; rebuild them
# from hash-checked sdists with a widened pin (convergia/patches.md).
COPY convergia/requirements-twisted-sdists.txt convergia/relax_twisted_pin.py /build/
RUN pip download --no-cache-dir --no-deps --no-binary :all: --no-build-isolation --require-hashes \
        -r /build/requirements-twisted-sdists.txt -d /build/sdists \
    && python /build/relax_twisted_pin.py /build/sdists /build/relaxed-wheels \
    && pip install --no-cache-dir --no-deps --force-reinstall /build/relaxed-wheels/*.whl
COPY jasmin ./jasmin
COPY misc ./misc
COPY setup.py MANIFEST.in README.rst LICENSE requirements.txt requirements-test.txt ./
RUN pip wheel --no-deps --no-build-isolation --wheel-dir /build/wheels . \
    && pip install --no-deps /build/wheels/jasmin-*.whl && pip check
RUN mkdir -p /etc/jasmin/store /etc/jasmin/resource /var/log/jasmin \
    && cp misc/config/resource/* /etc/jasmin/resource/
RUN test -n "$SOURCE_COMMIT" && printf '%s\n' "$SOURCE_COMMIT" > /build/source-commit
WORKDIR /
CMD ["jasmind.py", "--help"]

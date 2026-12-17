"""
Config file handler for 'amqp-broker' section in jasmin.cfg
"""

import logging
import os
import re
import xml.etree.ElementTree as ElementTree

import txamqp
import txamqp.spec

from jasmin.config import ConfigFile, ROOT_PATH, LOG_PATH

CONFIG_PATH = os.getenv('CONFIG_PATH', '%s/etc/jasmin/' % ROOT_PATH)
RESOURCE_PATH = os.getenv('RESOURCE_PATH', '%s/resource/' % CONFIG_PATH)
CLOUDAMQP_URL = os.getenv('CLOUDAMQP_URL', None)

# RabbitMQ extensions to AMQP 0-9-1 needed for publisher confirms. They are
# added when the configured spec file lacks them, so an existing
# resource/amqp0-9-1.xml keeps working unchanged.
BASIC_NACK = """
    <method name="nack" index="120">
      <doc>The broker could not store one or more published messages.</doc>
      <chassis name="client" implement="MUST"/>
      <field name="delivery-tag" domain="delivery-tag"/>
      <field name="multiple" domain="bit"/>
      <field name="requeue" domain="bit"/>
    </method>
"""
CONFIRM_CLASS = """
  <class name="confirm" handler="channel" index="85">
    <doc>Publisher confirms: the broker acknowledges each stored message.</doc>
    <method name="select" synchronous="1" index="10">
      <doc>Put the channel in confirm mode.</doc>
      <chassis name="server" implement="MUST"/>
      <response name="select-ok"/>
      <field name="nowait" domain="bit"/>
    </method>
    <method name="select-ok" synchronous="1" index="11">
      <doc>The channel is in confirm mode.</doc>
      <chassis name="client" implement="MUST"/>
    </method>
  </class>
"""


def load_spec_with_confirms(path):
    root = ElementTree.parse(path).getroot()
    basic = root.find("class[@name='basic']")
    if basic is None:
        raise ValueError('AMQP spec %s has no basic class' % path)
    if basic.find("method[@name='nack']") is None:
        basic.append(ElementTree.fromstring(BASIC_NACK.strip()))
    if root.find("class[@name='confirm']") is None:
        root.append(ElementTree.fromstring(CONFIRM_CLASS.strip()))
    return txamqp.spec.load_string(ElementTree.tostring(root, encoding='unicode'), path)


class AmqpConfig(ConfigFile):
    """Config handler for 'amqp-broker' section"""

    def __init__(self, config_file=None):
        ConfigFile.__init__(self, config_file)

        if CLOUDAMQP_URL is not None:
            # Take rabbitmq config from CLOUDAMQP_URL env variable (used by heroku)
            self.username, self.password, self.host, self.vhost = \
                re.search(r"^amqps\:\/\/([a-z]+)\:([A-Za-z0-9_-]+)@((?!-)[-a-zA-Z0-9.]{1,63}(?<!-))\/([a-z]+)$",
                          CLOUDAMQP_URL).groups()
        else:
            self.host = self._get('amqp-broker', 'host', '127.0.0.1')
            self.username = self._get('amqp-broker', 'username', 'guest')
            self.password = self._get('amqp-broker', 'password', 'guest')
            self.vhost = self._get('amqp-broker', 'vhost', '/')

        self.port = self._getint('amqp-broker', 'port', 5672)
        self.spec = self._get('amqp-broker', 'spec', '%s/amqp0-9-1.xml' % RESOURCE_PATH)
        self.heartbeat = self._getint('amqp-broker', 'heartbeat', 0)
        # Seconds to wait for the broker to confirm it stored an accepted message
        self.publish_confirm_timeout = self._getint('amqp-broker', 'publish_confirm_timeout', 10)
        # Seconds between attempts to forward a consumed message the broker
        # did not confirm, while the message is still held on its channel
        self.publish_retry_delay = self._getint('amqp-broker', 'publish_retry_delay', 1)

        # Logging
        self.log_level = logging.getLevelName(self._get('amqp-broker', 'log_level', 'INFO'))
        self.log_file = self._get('amqp-broker', 'log_file', '%s/amqp-client.log' % LOG_PATH)
        self.log_rotate = self._get('amqp-broker', 'log_rotate', 'W6')
        self.log_format = self._get(
            'amqp-broker', 'log_format', '%(asctime)s %(levelname)-8s %(process)d %(message)s')
        self.log_date_format = self._get('amqp-broker', 'log_date_format', '%Y-%m-%d %H:%M:%S')

        # Reconnection
        self.reconnectOnConnectionLoss = self._getbool('amqp-broker', 'connection_loss_retry', True)
        self.reconnectOnConnectionFailure = self._getbool('amqp-broker', 'connection_failure_retry', True)
        self.reconnectOnConnectionLossDelay = self._getint('amqp-broker', 'connection_loss_retry_delay', 10)
        self.reconnectOnConnectionFailureDelay = self._getint(
            'amqp-broker', 'connection_failure_retry_delay', 10)

    def getSpec(self):
        """Will return the specifications from self.spec file"""

        return load_spec_with_confirms(self.spec)

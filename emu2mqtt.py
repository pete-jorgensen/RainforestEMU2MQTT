#!/usr/bin/env python3

## emu2mqtt
# Export Rainforest Automation EMU-2 energy monitoring data to MQTT

## Licence
# This file is MIT (see LICENSE) EXCEPT for the portions noted under Attribution below,
# which remain under the Apache Licence 2.0. The repository is NOT MIT throughout:
# emu.py and api_classes.py come from Rainforest Automation's Emu-Serial-API, which
# publishes no licence at all. Read NOTICE before reusing anything here.

## Attribution
# Portions of this file come from [emu2influx](https://github.com/abaker/emu2influx)
# by Alex Baker, licensed under the Apache Licence 2.0 -- the EMU-2 message handling
# and its helpers (the Y2K constant, get_timestamp, get_reading, get_price) and the
# shape of the polling loop. Those portions remain under that licence; a copy is
# included as LICENSE-APACHE-2.0. The rest of this file is MIT (see LICENSE), and
# NOTICE says which parts are which.
#
# NOTICE OF MODIFICATION: the portions taken from emu2influx are modified. This file
# publishes to MQTT with Home Assistant topic naming in place of InfluxDB writes, and its
# loop handles reconnects and a publish pause.
# This script uses the [Emu-Serial-API](https://github.com/rainforestautomation/Emu-Serial-API) by Rainforest Automation, through the vendored emu.py and api_classes.py. See the header of each of those files, and NOTICE.

import logging
import os
import paho.mqtt.client as mqtt
from datetime import datetime, timedelta
from emu import *
import signal
import sys
import time

mqtt.Client.connected_flag = False
mqtt.Client.bad_connection_flag = False

Y2K = 946684800

def get_timestamp(obj):
    return datetime.utcfromtimestamp(Y2K + int(obj.TimeStamp, 16)).isoformat()

def get_reading(reading, obj):
    value = int(reading, 16)
    if value & (1 << ((len(reading)-2) * 4 - 1)):
        value -= 1 << ((len(reading)-2) * 4) 
    return value * int(obj.Multiplier, 16) / float(int(obj.Divisor, 16))

def get_price(obj):
    return int(obj.Price, 16) / float(10 ** int(obj.TrailingDigits, 16))

# In steady state the EMU-2 sends InstantaneousDemand about every 15 s and
# CurrentSummationDelivered every few minutes without being asked. When neither has
# arrived for REREQUEST_AFTER seconds, ask for them again; when nothing has arrived for
# EXIT_AFTER seconds, exit non-zero so the service manager restarts the bridge, which
# reopens the serial port. A restart recovers an EMU-2 or a serial port that came up in a
# bad state, for example when the host and the EMU-2 power up at the same time.
REREQUEST_AFTER = 120
EXIT_AFTER = 600

class Watchdog:
    """Decides what to do about a quiet EMU-2. Times are time.monotonic() seconds."""
    REREQUEST = "rerequest"
    EXIT = "exit"

    def __init__(self, now, rerequest_after=REREQUEST_AFTER, exit_after=EXIT_AFTER):
        self.rerequest_after = rerequest_after
        self.exit_after = exit_after
        self.last_heard = now
        self.last_asked = now

    def heard(self, now):
        self.last_heard = now

    def check(self, now):
        if now - self.last_heard >= self.exit_after:
            return self.EXIT
        if (now - self.last_heard >= self.rerequest_after
                and now - self.last_asked >= self.rerequest_after):
            self.last_asked = now
            return self.REREQUEST
        return None

def data_seen(emuc):
    # The serial thread replaces these attributes with a new object for every message,
    # so their identities change exactly when new data has arrived.
    return (getattr(emuc, "InstantaneousDemand", None),
            getattr(emuc, "CurrentSummationDelivered", None))

def ask_for_data(emuc, wait=10):
    # emu holds one pending command at a time (write_buffer), so wait for each to be
    # sent before queueing the next; a second request set straight after the first
    # overwrites it unsent.
    for request in (lambda: emuc.get_instantaneous_demand('Y'),
                    emuc.get_current_summation_delivered):
        deadline = time.monotonic() + wait
        while emuc.write_buffer is not None:
            if time.monotonic() >= deadline:
                logging.warning("EMU serial thread has not sent the previous command; not asking again")
                return
            time.sleep(0.1)
        request()

def die(reason):
    # os._exit, not sys.exit: the serial thread is not a daemon thread, and if it is
    # the thing that is stuck, sys.exit would wait for it forever.
    logging.error("%s; exiting so the service manager restarts emu2mqtt", reason)
    logging.shutdown()
    sys.stdout.flush()
    os._exit(1)

def publish_message(mqttc, message):
    # Returns True only if the message was handed to the broker successfully.
    # No wait_for_publish(): in paho-mqtt 1.x it blocks without limit when the
    # socket has dropped (for example, during a broker restart), and that would
    # stop the reporting loop.
    if not mqttc.connected_flag:
        logging.warning("Skipping publish to %s, MQTT not connected", message["topic"])
        return False
    logging.info(message)
    publish_msg = mqttc.publish(message["topic"], message["value"], int(args.mqtt_qos), False)
    if publish_msg.rc != mqtt.MQTT_ERR_SUCCESS:
        logging.warning("Publish to %s failed, rc=%s", message["topic"], publish_msg.rc)
        return False
    return True

def on_sigint(sig, frame):
    global exiting
    if not exiting:
        exiting = True
        logging.info("Caught a SIGINT, cleaning up and exiting")
        mqttc.loop_stop()
        mqttc.disconnect()
        emuc.stop_serial()
        time.sleep(4)
        sys.exit()

def on_mqtt_connect(client, userdata, flags, result):
    if result == 0:
        logging.info("Connected to MQTT.")
        client.connected_flag = True
        client.bad_connection_flag = False
        # Availability is announced once per connection: the value is retained, so
        # a subscriber that arrives later still gets it, and the Last Will covers
        # the disconnected case.
        client.publish(args.mqtt_topic + "/lwt", "online", int(args.mqtt_qos), True)
    else:
        # A non-zero CONNACK is often transient (e.g. the broker is mid-restart
        # with Home Assistant and returns "server unavailable"). Log it but let
        # paho keep retrying rather than treating it as fatal.
        logging.warning("Error on MQTT connect: " + str(result) + " (will keep retrying)")
        client.connected_flag = False

def on_mqtt_disconnect(client, userdata, result):
    if result != 0:
        logging.error("MQTT disconnected, error " + str(result))
        client.connected_flag = False

def main():
    signal.signal(signal.SIGINT, on_sigint)

    mqttc.on_connect = on_mqtt_connect
    mqttc.on_disconnect = on_mqtt_disconnect
    mqttc.will_set(args.mqtt_topic + "/lwt", "offline", int(args.mqtt_qos), True)
    # Only authenticate when a username was given; brokers configured for
    # anonymous access reject an empty username/password pair.
    if args.mqtt_username:
        mqttc.username_pw_set(args.mqtt_username, args.mqtt_password)
    # TLS with the system CAs; paho checks the certificate's hostname against
    # --mqtt_server, so pass the broker's name, not its address.
    if args.mqtt_tls:
        mqttc.tls_set()
    # Bounded exponential backoff so reconnects keep trying after a broker/HA
    # restart instead of giving up or hammering the broker.
    mqttc.reconnect_delay_set(min_delay=1, max_delay=60)
    mqttc.connect_async(args.mqtt_server, int(args.mqtt_port), 60)

    emuc.start_serial()
    logging.info("Started the EMU serial thread on " + args.serial_port)
    ask_for_data(emuc)

    # ISO-8601 timestamps compare correctly as strings, so "" means "nothing
    # published yet" and any real timestamp compares greater.
    last_demand = ""
    last_price = ""
    last_reading = ""

    mqttc.loop_start()
    logging.info("Connecting to MQTT broker " + args.mqtt_server + ":" + str(args.mqtt_port) + " as " + args.mqtt_client_name)

    watchdog = Watchdog(time.monotonic())
    seen = data_seen(emuc)

    while True:
        time.sleep(1)

        # The EMU side is watched whether or not MQTT is connected: a broker outage
        # is no reason to exit, but a silent EMU is, and it can happen during one.
        now = time.monotonic()
        if not emuc.thread_handle.is_alive():
            die("EMU serial thread has stopped")
        latest = data_seen(emuc)
        if any(new is not old for new, old in zip(latest, seen)):
            watchdog.heard(now)
            seen = latest
        action = watchdog.check(now)
        if action == Watchdog.EXIT:
            die("No data from the EMU for %d s" % (now - watchdog.last_heard))
        if action == Watchdog.REREQUEST:
            logging.warning("No data from the EMU for %d s; asking for it again",
                            now - watchdog.last_heard)
            ask_for_data(emuc)

        # paho's loop_start() thread handles the reconnect/backoff; publishing just
        # pauses until connected_flag flips back to True. Never exit for this, so the
        # bridge survives a broker/Home Assistant restart.
        if not mqttc.connected_flag:
            logging.debug("Waiting to connect to MQTT...")
            continue

        try:
            price_cluster = emuc.PriceCluster
            timestamp = get_timestamp(price_cluster)
            if timestamp > last_price:
                message = {
                    "topic": args.mqtt_topic + "/price",
                    "value": get_price(price_cluster),
                    "timestamp": timestamp
                }
                # Only advance the watermark if the value actually went out, so a
                # reading dropped during a disconnect is re-sent after reconnect.
                if publish_message(mqttc, message):
                    last_price = timestamp
        except AttributeError:
            pass
        except TypeError:
            pass

        try:
            instantaneous_demand = emuc.InstantaneousDemand
            timestamp = get_timestamp(instantaneous_demand)
            if timestamp > last_demand:
                message = {
                    "topic": args.mqtt_topic + "/demand",
                    "value": get_reading(instantaneous_demand.Demand, instantaneous_demand)*1000,
                    "timestamp": timestamp
                }
                if publish_message(mqttc, message):
                    last_demand = timestamp

        except AttributeError:
            pass
        except TypeError:
            pass

        try:
            current_summation_delivered = emuc.CurrentSummationDelivered
            timestamp = get_timestamp(current_summation_delivered)
            if timestamp > last_reading:
                delivered = get_reading(current_summation_delivered.SummationDelivered,
                                         current_summation_delivered)
                recieved = get_reading(current_summation_delivered.SummationReceived,
                                         current_summation_delivered)
                reading = delivered - recieved
                ok = publish_message(mqttc, {
                    "topic": args.mqtt_topic + "/reading",
                    "value": reading,
                    "timestamp": timestamp
                })
                ok = publish_message(mqttc, {
                    "topic": args.mqtt_topic + "/readingd",
                    "value": delivered,
                    "timestamp": timestamp
                }) and ok
                ok = publish_message(mqttc, {
                    "topic": args.mqtt_topic + "/readingr",
                    "value": recieved,
                    "timestamp": timestamp
                }) and ok
                # Only advance once all three sub-readings made it out.
                if ok:
                    last_reading = timestamp
        except AttributeError:
            pass
        except TypeError:
            pass
            
            
            

def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--debug", action='store_true', help="enable debug logging", required=False)
    parser.add_argument("--mqtt_client_name", help="MQTT client name", required=False, default='emu2mqtt')
    parser.add_argument("--mqtt_server", help="MQTT broker hostname or address", required=True)
    parser.add_argument("--mqtt_port", help="MQTT server port (default 1883, or 8883 with --mqtt_tls)", required=False, default=None)
    parser.add_argument("--mqtt_tls", action='store_true', help="connect over TLS, verified against the system CAs", required=False)
    parser.add_argument("--mqtt_username", help="MQTT username (omit for an anonymous broker)", required=False, default='')
    # The password is read from the MQTT_PASSWORD environment variable by default: a value
    # on the command line is visible to every local user through ps and /proc/<pid>/cmdline.
    parser.add_argument("--mqtt_password", help="MQTT password; prefer the MQTT_PASSWORD environment variable", required=False, default=os.environ.get('MQTT_PASSWORD', ''))
    parser.add_argument("--mqtt_topic", help="MQTT root topic", required=False, default='emu2mqtt')
    parser.add_argument("--mqtt_qos", help="MQTT QoS", required=False, default=0)
    parser.add_argument("--serial_port", help="Rainforest EMU-2 serial port, e.g. 'ttyACM0'", required=False, default='ttyACM0')
    args = parser.parse_args()
    if args.mqtt_port is None:
        args.mqtt_port = 8883 if args.mqtt_tls else 1883
    return args

if __name__ == '__main__':
    args = parse_args()
    logging.basicConfig(level=('DEBUG' if args.debug else 'INFO'),
                        format='%(asctime)s:%(levelname)s:%(name)s: %(message)s')
    emuc = emu(args.serial_port)
    mqttc = mqtt.Client(args.mqtt_client_name)
    exiting = False
    main()


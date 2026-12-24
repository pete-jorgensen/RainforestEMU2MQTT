"""What emu2mqtt does when the EMU-2 goes quiet, and how it writes to the serial port.

Run from the project directory:  python3 -m unittest discover -s tests
Needs the packages in requirements.txt (lxml, pyserial, paho-mqtt), and a Linux or macOS
host for the pseudo-terminal test.
"""
import os
import pty
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import emu2mqtt
from emu import emu
from emu2mqtt import Watchdog


def wait_for(condition, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.05)
    return condition()


def fill(fd):
    """Write to fd until it stays full: the kernel moves a pty's data on to the line
    discipline after a moment, so one EAGAIN does not mean the next write will block."""
    os.set_blocking(fd, False)
    full_rounds = 0
    while full_rounds < 3:
        try:
            while True:
                os.write(fd, b"x" * 4096)
        except BlockingIOError:
            pass
        time.sleep(0.2)
        try:
            os.write(fd, b"x")
            full_rounds = 0
        except BlockingIOError:
            full_rounds += 1


class WatchdogTest(unittest.TestCase):
    def test_quiet_until_rerequest_after(self):
        w = Watchdog(0, rerequest_after=120, exit_after=600)
        self.assertIsNone(w.check(119))
        self.assertEqual(w.check(120), Watchdog.REREQUEST)

    def test_rerequests_once_per_interval_not_every_tick(self):
        w = Watchdog(0, rerequest_after=120, exit_after=600)
        self.assertEqual(w.check(120), Watchdog.REREQUEST)
        self.assertIsNone(w.check(121))
        self.assertIsNone(w.check(239))
        self.assertEqual(w.check(240), Watchdog.REREQUEST)

    def test_exits_after_exit_after_of_silence(self):
        w = Watchdog(0, rerequest_after=120, exit_after=600)
        self.assertEqual(w.check(600), Watchdog.EXIT)

    def test_data_resets_both_clocks(self):
        w = Watchdog(0, rerequest_after=120, exit_after=600)
        w.check(500)
        w.heard(550)
        self.assertIsNone(w.check(660))
        self.assertEqual(w.check(1150), Watchdog.EXIT)


class FakeEmu:
    """Records requests; the serial thread is played by send()."""
    def __init__(self):
        self.write_buffer = None
        self.sent = []

    def get_instantaneous_demand(self, refresh):
        self.write_buffer = b"demand"

    def get_current_summation_delivered(self):
        self.write_buffer = b"summation"

    def send(self):
        if self.write_buffer is not None:
            self.sent.append(self.write_buffer)
            self.write_buffer = None


class AskForDataTest(unittest.TestCase):
    def test_second_request_waits_for_the_first_to_be_sent(self):
        import threading
        fake = FakeEmu()
        stop = threading.Event()

        def serial_thread():
            while not stop.is_set():
                time.sleep(0.2)
                fake.send()

        t = threading.Thread(target=serial_thread)
        t.start()
        try:
            emu2mqtt.ask_for_data(fake, wait=5)
            self.assertTrue(wait_for(lambda: fake.write_buffer is None, 2))
        finally:
            stop.set()
            t.join()
        self.assertEqual(fake.sent, [b"demand", b"summation"])

    def test_gives_up_when_nothing_is_being_sent(self):
        fake = FakeEmu()
        fake.write_buffer = b"stuck"
        start = time.monotonic()
        emu2mqtt.ask_for_data(fake, wait=0.5)
        self.assertLess(time.monotonic() - start, 2)
        self.assertEqual(fake.write_buffer, b"stuck")


class DieTest(unittest.TestCase):
    def test_exits_1_even_with_a_stuck_non_daemon_thread(self):
        import subprocess
        here = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
        code = ("import sys, threading; sys.path.insert(0, %r); import emu2mqtt; "
                "threading.Thread(target=threading.Event().wait).start(); "
                "emu2mqtt.die('test')" % here)
        result = subprocess.run([sys.executable, "-c", code], capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 1)
        self.assertIn(b"exiting so the service manager restarts emu2mqtt", result.stderr)


DEMAND = (
    "<InstantaneousDemand>\n"
    "  <DeviceMacId>0xd8d5b90000000001</DeviceMacId>\n"
    "  <MeterMacId>0x0013500000000001</MeterMacId>\n"
    "  <TimeStamp>0x20000000</TimeStamp>\n"
    "  <Demand>0x0007d0</Demand>\n"
    "  <Multiplier>0x00000001</Multiplier>\n"
    "  <Divisor>0x000003e8</Divisor>\n"
    "  <DigitsRight>0x03</DigitsRight>\n"
    "  <DigitsLeft>0x0f</DigitsLeft>\n"
    "  <SuppressLeadingZero>Y</SuppressLeadingZero>\n"
    "</InstantaneousDemand>\n"
)


class SerialWriteTest(unittest.TestCase):
    """A device that does not accept a command must not stop the serial thread reading.

    The pseudo-terminal's far end never reads, so once its buffer is full a write to
    it blocks, as a write to an EMU-2 that is not servicing its USB port does.
    """

    def test_unaccepted_command_is_dropped_and_reading_continues(self):
        master, slave = pty.openpty()
        device = emu(os.ttyname(slave)[len("/dev/"):])
        device.write_timeout = 1
        device.start_serial()
        try:
            self.assertTrue(wait_for(lambda: device.serial_connected, 5))
            fill(slave)

            device.get_instantaneous_demand('Y')
            self.assertTrue(wait_for(lambda: device.write_buffer is None, 5),
                            "the serial thread is still stuck writing the command")
            self.assertTrue(device.thread_handle.is_alive())

            os.write(master, DEMAND.encode())
            self.assertTrue(wait_for(lambda: hasattr(device, "InstantaneousDemand"), 5),
                            "the serial thread stopped reading")
            self.assertEqual(emu2mqtt.get_reading(device.InstantaneousDemand.Demand,
                                                  device.InstantaneousDemand), 2.0)
        finally:
            device.stop_serial()
            device.thread_handle.join(5)
            os.close(master)
            os.close(slave)


if __name__ == "__main__":
    unittest.main()

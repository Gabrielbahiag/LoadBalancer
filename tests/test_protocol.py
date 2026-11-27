import socket
import time
import threading
import unittest

import protocol
from protocol import (
    ProtocolError,
    decode_message,
    encode_message,
    recv_message,
    request,
    send_message,
)
from tests.helpers import FakeServer, free_port


class EncodeDecodeTests(unittest.TestCase):
    def test_roundtrip_preserves_payload_and_unicode(self):
        payload = {"TASK": "SUBMIT", "DATA": "olá, ção 🚀", "N": [1, 2.5]}
        raw = encode_message(payload)
        self.assertTrue(raw.endswith(b"\n"))
        self.assertEqual(decode_message(raw.rstrip(b"\n")), payload)

    def test_invalid_json_raises_protocol_error(self):
        with self.assertRaises(ProtocolError):
            decode_message(b"{not json")

    def test_invalid_utf8_raises_protocol_error(self):
        with self.assertRaises(ProtocolError):
            decode_message(b"\xff\xfe")

    def test_non_object_json_is_rejected(self):
        for raw in (b"[1, 2]", b"42", b'"text"', b"null"):
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                decode_message(raw)


class RecvMessageTests(unittest.TestCase):
    def setUp(self):
        self.a, self.b = socket.socketpair()
        self.a.settimeout(2)
        self.b.settimeout(2)

    def tearDown(self):
        self.a.close()
        self.b.close()

    def test_reads_message_split_across_chunks(self):
        raw = encode_message({"TASK": "HEARTBEAT", "SERVER_UUID": "W-1"})

        def send_slowly():
            for i in range(0, len(raw), 8):
                self.a.sendall(raw[i : i + 8])
                time.sleep(0.02)  # força o recv a receber vários pedaços separados

        sender = threading.Thread(target=send_slowly)
        sender.start()
        self.assertEqual(recv_message(self.b), {"TASK": "HEARTBEAT", "SERVER_UUID": "W-1"})
        sender.join()

    def test_returns_none_when_peer_closes_without_data(self):
        self.a.close()
        self.assertIsNone(recv_message(self.b))

    def test_accepts_last_line_without_newline_on_close(self):
        self.a.sendall(b'{"TASK": "STATUS"}')
        self.a.close()
        self.assertEqual(recv_message(self.b), {"TASK": "STATUS"})

    def test_only_first_line_is_returned(self):
        self.a.sendall(b'{"N": 1}\n{"N": 2}\n')
        self.assertEqual(recv_message(self.b), {"N": 1})

    def test_message_too_large_is_rejected(self):
        original = protocol.MAX_MESSAGE_BYTES
        protocol.MAX_MESSAGE_BYTES = 100
        try:
            sender = threading.Thread(target=lambda: self.a.sendall(b"x" * 500))
            sender.start()
            with self.assertRaises(ProtocolError):
                recv_message(self.b)
            sender.join()
        finally:
            protocol.MAX_MESSAGE_BYTES = original

    def test_send_message_then_recv(self):
        send_message(self.a, {"A": 1})
        self.assertEqual(recv_message(self.b), {"A": 1})


class RequestTests(unittest.TestCase):
    def test_request_returns_reply(self):
        server = FakeServer(lambda msg, conn: {"ECHO": msg})
        try:
            self.assertEqual(request("127.0.0.1", server.port, {"X": 1}), {"ECHO": {"X": 1}})
        finally:
            server.close()

    def test_request_without_reply_raises_protocol_error(self):
        server = FakeServer(lambda msg, conn: None)
        try:
            with self.assertRaises(ProtocolError):
                request("127.0.0.1", server.port, {"X": 1})
        finally:
            server.close()

    def test_request_to_closed_port_raises_oserror(self):
        with self.assertRaises(OSError):
            request("127.0.0.1", free_port(), {"X": 1}, connect_timeout=1)

    def test_request_read_timeout(self):
        release = threading.Event()

        def slow(msg, conn):
            release.wait(5)
            return None

        server = FakeServer(slow)
        try:
            with self.assertRaises(socket.timeout):
                request("127.0.0.1", server.port, {"X": 1}, read_timeout=0.2)
        finally:
            release.set()
            server.close()


if __name__ == "__main__":
    unittest.main()

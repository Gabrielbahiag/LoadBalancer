import socket
import threading
import time
import unittest

import Worker as worker_module
from protocol import recv_message, send_message
from tests.helpers import FakeServer, free_port, wait_until
from Worker import (
    OPERATIONS,
    Worker,
    execute,
    op_count_primes,
    op_reverse,
    op_sleep,
    op_sum,
)


class OperationTests(unittest.TestCase):
    def test_sum(self):
        self.assertEqual(op_sum([1, 2, 3]), 6)
        self.assertEqual(op_sum([1.5, 2.5]), 4.0)
        self.assertEqual(op_sum([]), 0)

    def test_sum_rejects_invalid_data(self):
        for data in ("123", [1, "2"], [True, 1], None, 5):
            with self.subTest(data=data), self.assertRaises(ValueError):
                op_sum(data)

    def test_reverse(self):
        self.assertEqual(op_reverse("abc"), "cba")
        self.assertEqual(op_reverse(""), "")
        self.assertEqual(op_reverse("olá"), "álo")

    def test_reverse_rejects_non_string(self):
        for data in (123, ["a"], None):
            with self.subTest(data=data), self.assertRaises(ValueError):
                op_reverse(data)

    def test_count_primes_known_values(self):
        known = {0: 0, 1: 0, 2: 1, 3: 2, 10: 4, 100: 25, 1000: 168, 1_000_000: 78498}
        for n, expected in known.items():
            with self.subTest(n=n):
                self.assertEqual(op_count_primes(n), expected)

    def test_count_primes_rejects_invalid(self):
        for data in (-1, 2.5, "10", True, worker_module.MAX_PRIME_LIMIT + 1):
            with self.subTest(data=data), self.assertRaises(ValueError):
                op_count_primes(data)

    def test_sleep(self):
        start = time.monotonic()
        self.assertEqual(op_sleep(0.1), 0.1)
        self.assertGreaterEqual(time.monotonic() - start, 0.09)

    def test_sleep_rejects_invalid(self):
        for data in (-1, worker_module.MAX_SLEEP_SECONDS + 1, "1", True, None):
            with self.subTest(data=data), self.assertRaises(ValueError):
                op_sleep(data)

    def test_execute_ok_and_errors(self):
        self.assertEqual(execute("SUM", [2, 2]), ("OK", 4))
        status, message = execute("SUM", "x")
        self.assertEqual(status, "ERROR")
        self.assertIn("SUM", message)
        status, message = execute("DIVIDE", 1)
        self.assertEqual(status, "ERROR")
        self.assertIn("desconhecida", message)

    def test_all_operations_registered(self):
        self.assertEqual(set(OPERATIONS), {"SUM", "REVERSE", "COUNT_PRIMES", "SLEEP"})


class HandleTaskTests(unittest.TestCase):
    """Testa handle_task diretamente com um par de sockets conectados."""

    def setUp(self):
        self.worker = Worker(verbose=False)

    def roundtrip(self, message):
        master_side, worker_side = socket.socketpair()
        master_side.settimeout(5)
        thread = threading.Thread(target=self.worker.handle_task, args=(worker_side, ("test", 0)))
        thread.start()
        with master_side:
            send_message(master_side, message)
            reply = recv_message(master_side)
        thread.join(5)
        return reply

    def test_task_request_ok(self):
        reply = self.roundtrip({"TASK": "TASK_REQUEST", "TASK_ID": "T0001", "OPERATION": "SUM", "DATA": [1, 2]})
        self.assertEqual(reply["TASK"], "TASK_RESULT")
        self.assertEqual(reply["TASK_ID"], "T0001")
        self.assertEqual(reply["STATUS"], "OK")
        self.assertEqual(reply["RESULT"], 3)
        self.assertEqual(reply["SERVER_UUID"], self.worker.uuid)
        self.assertEqual(self.worker.tasks_done, 1)

    def test_task_request_invalid_data_returns_error(self):
        reply = self.roundtrip({"TASK": "TASK_REQUEST", "TASK_ID": "T0002", "OPERATION": "REVERSE", "DATA": 1})
        self.assertEqual(reply["STATUS"], "ERROR")
        self.assertNotIn("RESULT", reply)
        self.assertIn("REVERSE", reply["ERROR"])

    def test_unknown_task_type_returns_error(self):
        reply = self.roundtrip({"TASK": "SOMETHING", "TASK_ID": "T0003"})
        self.assertEqual(reply["STATUS"], "ERROR")
        self.assertEqual(reply["TASK_ID"], "T0003")
        self.assertEqual(self.worker.tasks_done, 0)

    def test_invalid_json_does_not_crash(self):
        master_side, worker_side = socket.socketpair()
        thread = threading.Thread(target=self.worker.handle_task, args=(worker_side, ("test", 0)))
        thread.start()
        master_side.sendall(b"garbage\n")
        thread.join(5)
        self.assertFalse(thread.is_alive())
        master_side.close()


class HeartbeatTests(unittest.TestCase):
    def test_heartbeat_sends_uuid_and_port(self):
        master = FakeServer(lambda msg, conn: {"TASK": "HEARTBEAT", "RESPONSE": "ALIVE"})
        try:
            worker = Worker("127.0.0.1", master.port, listen_port=0, verbose=False)
            worker.port = 6123
            self.assertTrue(worker.send_heartbeat_once())
            self.assertEqual(
                master.received[0],
                {"SERVER_UUID": worker.uuid, "TASK": "HEARTBEAT", "PORT": 6123},
            )
        finally:
            master.close()

    def test_heartbeat_when_master_is_down_returns_false(self):
        worker = Worker("127.0.0.1", free_port(), verbose=False)
        self.assertFalse(worker.send_heartbeat_once())

    def test_heartbeat_with_unexpected_reply_returns_false(self):
        master = FakeServer(lambda msg, conn: {"RESPONSE": "NOPE"})
        try:
            worker = Worker("127.0.0.1", master.port, verbose=False)
            self.assertFalse(worker.send_heartbeat_once())
        finally:
            master.close()

    def test_worker_keeps_retrying_until_master_appears(self):
        worker = Worker("127.0.0.1", free_port(), heartbeat_interval=0.05, verbose=False)
        worker.start()
        master = None
        try:
            time.sleep(0.2)  # Master fora do ar: as tentativas falham sem derrubar o Worker
            master = FakeServer(lambda msg, conn: {"RESPONSE": "ALIVE"})
            worker.master_port = master.port  # Master "volta" em outra porta
            self.assertTrue(wait_until(lambda: len(master.received) >= 1, timeout=3))
        finally:
            worker.stop()
            if master:
                master.close()


class WorkerServerTests(unittest.TestCase):
    def test_start_binds_ephemeral_port_and_serves_tasks(self):
        worker = Worker("127.0.0.1", free_port(), listen_host="127.0.0.1", heartbeat_interval=60, verbose=False)
        worker.start()
        try:
            self.assertNotEqual(worker.port, 0)
            from protocol import request
            reply = request("127.0.0.1", worker.port,
                            {"TASK": "TASK_REQUEST", "TASK_ID": "T1", "OPERATION": "REVERSE", "DATA": "abc"})
            self.assertEqual(reply["RESULT"], "cba")
        finally:
            worker.stop()

    def test_worker_handles_tasks_concurrently(self):
        worker = Worker("127.0.0.1", free_port(), listen_host="127.0.0.1", heartbeat_interval=60, verbose=False)
        worker.start()
        try:
            from protocol import request
            results = []

            def run():
                results.append(request("127.0.0.1", worker.port,
                                       {"TASK": "TASK_REQUEST", "TASK_ID": "T", "OPERATION": "SLEEP", "DATA": 0.5},
                                       read_timeout=5))

            threads = [threading.Thread(target=run) for _ in range(5)]
            start = time.monotonic()
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            elapsed = time.monotonic() - start
            self.assertEqual(len(results), 5)
            self.assertTrue(all(r["STATUS"] == "OK" for r in results))
            self.assertLess(elapsed, 2.0, "tarefas deveriam rodar em paralelo")
        finally:
            worker.stop()


if __name__ == "__main__":
    unittest.main()

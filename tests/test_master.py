"""Testes unitários do Master (lógica isolada, Workers simulados com FakeServer)."""
import socket
import threading
import time
import unittest

from Master import Master, Task
from protocol import recv_message, request, send_message
from tests.helpers import FakeServer, free_port, ok_worker_behavior, wait_until


def make_master(**kwargs):
    defaults = dict(host="127.0.0.1", port=0, verbose=False)
    defaults.update(kwargs)
    return Master(**defaults)


class WorkerRegistryTests(unittest.TestCase):
    def setUp(self):
        self.master = make_master()

    def test_register_new_and_existing_worker(self):
        self.assertTrue(self.master.register_heartbeat("W1", "10.0.0.1", 6000))
        first_seen = self.master.workers["W1"].last_seen
        time.sleep(0.01)
        self.assertFalse(self.master.register_heartbeat("W1", "10.0.0.2", 6001))
        info = self.master.workers["W1"]
        self.assertEqual((info.host, info.port), ("10.0.0.2", 6001))
        self.assertGreater(info.last_seen, first_seen)
        self.assertEqual(len(self.master.workers), 1)

    def test_heartbeat_with_valid_port_registers_and_answers_alive(self):
        reply = self.master.handle_heartbeat({"SERVER_UUID": "W1", "TASK": "HEARTBEAT", "PORT": 6000}, ("1.2.3.4", 999))
        self.assertEqual(reply, {"SERVER_UUID": self.master.uuid, "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"})
        self.assertEqual(self.master.workers["W1"].host, "1.2.3.4")
        self.assertEqual(self.master.workers["W1"].port, 6000)

    def test_heartbeat_without_valid_port_answers_but_does_not_register(self):
        """Compatível com o heartbeat original (sem PORT): responde ALIVE, mas não recebe tarefas."""
        for port in (None, "6000", 0, 70000, True, -1, 6000.5):
            with self.subTest(port=port):
                message = {"SERVER_UUID": "W1", "TASK": "HEARTBEAT"}
                if port is not None:
                    message["PORT"] = port
                reply = self.master.handle_heartbeat(message, ("1.2.3.4", 999))
                self.assertEqual(reply["RESPONSE"], "ALIVE")
                self.assertEqual(self.master.workers, {})

    def test_round_robin_order(self):
        self.assertIsNone(self.master.next_worker())
        for name in ("A", "B", "C"):
            self.master.register_heartbeat(name, "h", 1)
        picked = [self.master.next_worker().uuid for _ in range(7)]
        self.assertEqual(picked, ["A", "B", "C", "A", "B", "C", "A"])

    def test_round_robin_skips_removed_worker(self):
        for name in ("A", "B", "C"):
            self.master.register_heartbeat(name, "h", 1)
        self.master.drop_worker("B", "teste")
        picked = {self.master.next_worker().uuid for _ in range(4)}
        self.assertEqual(picked, {"A", "C"})

    def test_heartbeat_refresh_keeps_round_robin_position(self):
        for name in ("A", "B"):
            self.master.register_heartbeat(name, "h", 1)
        self.master.register_heartbeat("A", "h", 1)
        self.assertEqual(list(self.master.workers), ["A", "B"])

    def test_drop_stale_workers(self):
        self.master.worker_timeout = 10
        self.master.register_heartbeat("OLD", "h", 1)
        self.master.register_heartbeat("NEW", "h", 1)
        self.master.workers["OLD"].last_seen -= 11
        self.assertEqual(self.master.drop_stale_workers(), ["OLD"])
        self.assertEqual(list(self.master.workers), ["NEW"])

    def test_drop_unknown_worker_is_noop(self):
        self.assertFalse(self.master.drop_worker("NOPE", "teste"))


class PendingCounterTests(unittest.TestCase):
    def test_enqueue_and_finish_update_pending(self):
        master = make_master()
        tasks = [Task(f"T{i}", "SUM", [i]) for i in range(3)]
        for t in tasks:
            master.enqueue(t)
        self.assertEqual(master.pending, 3)
        self.assertEqual(master.tasks.qsize(), 3)
        master.finish(tasks[0], {"STATUS": "OK"})
        self.assertEqual(master.pending, 2)
        self.assertTrue(tasks[0].done.is_set())
        self.assertEqual(tasks[0].reply, {"STATUS": "OK"})

    def test_pending_counter_is_thread_safe(self):
        master = make_master()
        tasks = [Task(f"T{i}", "SUM", []) for i in range(500)]

        def churn(chunk):
            for t in chunk:
                master.enqueue(t)
                master.finish(t, {"STATUS": "OK"})

        threads = [threading.Thread(target=churn, args=(tasks[i::5],)) for i in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(master.pending, 0)


class MessageRoutingTests(unittest.TestCase):
    def setUp(self):
        self.master = make_master(client_wait_timeout=0.2)

    def test_unknown_task_type(self):
        reply = self.master.handle_message({"TASK": "DANCE"}, ("h", 1))
        self.assertEqual(reply["STATUS"], "ERROR")
        self.assertIn("DANCE", reply["ERROR"])

    def test_submit_without_operation(self):
        for message in ({"TASK": "SUBMIT"}, {"TASK": "SUBMIT", "OPERATION": ""}, {"TASK": "SUBMIT", "OPERATION": 5}):
            with self.subTest(message=message):
                reply = self.master.handle_message(message, ("h", 1))
                self.assertEqual(reply["STATUS"], "ERROR")
                self.assertEqual(self.master.pending, 0)

    def test_submit_times_out_when_nobody_processes_it(self):
        reply = self.master.handle_submit({"TASK": "SUBMIT", "OPERATION": "SUM", "DATA": [1]})
        self.assertEqual(reply["STATUS"], "ERROR")
        self.assertIn("tempo esgotado", reply["ERROR"])
        self.assertIn("TASK_ID", reply)

    def test_task_ids_are_unique_and_sequential(self):
        self.master.handle_submit({"TASK": "SUBMIT", "OPERATION": "SUM"})
        reply = self.master.handle_submit({"TASK": "SUBMIT", "OPERATION": "SUM"})
        self.assertEqual(reply["TASK_ID"], "T0002")

    def test_status(self):
        self.master.register_heartbeat("W1", "10.0.0.1", 6000)
        self.master.enqueue(Task("T1", "SUM", []))
        reply = self.master.handle_message({"TASK": "STATUS"}, ("h", 1))
        self.assertEqual(reply["STATUS"], "OK")
        self.assertEqual(reply["PENDING"], 1)
        self.assertEqual(len(reply["WORKERS"]), 1)
        worker = reply["WORKERS"][0]
        self.assertEqual((worker["SERVER_UUID"], worker["HOST"], worker["PORT"]), ("W1", "10.0.0.1", 6000))
        self.assertGreaterEqual(worker["LAST_SEEN_SECONDS"], 0)


class RunOnWorkerTests(unittest.TestCase):
    """Envio de uma tarefa a um Worker simulado e tratamento das respostas/falhas."""

    def setUp(self):
        self.master = make_master(max_attempts=3, worker_connect_timeout=1, worker_task_timeout=1)
        self.servers = []

    def tearDown(self):
        for s in self.servers:
            s.close()

    def fake_worker(self, behavior, worker_id="W1"):
        server = FakeServer(behavior)
        self.servers.append(server)
        self.master.register_heartbeat(worker_id, "127.0.0.1", server.port)
        return self.master.workers[worker_id]

    def submit_task(self, operation="SUM", data=None):
        task = Task("T0001", operation, data if data is not None else [1, 2])
        self.master.enqueue(task)
        self.master.tasks.get_nowait()  # simula o dispatcher retirando da fila
        task.attempts += 1
        return task

    def test_success(self):
        worker = self.fake_worker(ok_worker_behavior("W1"))
        task = self.submit_task(data=[1, 2])
        self.master.run_on_worker(task, worker)
        self.assertTrue(task.done.is_set())
        self.assertEqual(task.reply["STATUS"], "OK")
        self.assertEqual(task.reply["RESULT"], [1, 2])
        self.assertEqual(task.reply["WORKER_UUID"], "W1")
        self.assertEqual(task.reply["TASK_ID"], "T0001")
        self.assertEqual(self.master.pending, 0)
        sent = self.servers[0].received[0]
        self.assertEqual(sent["TASK"], "TASK_REQUEST")
        self.assertEqual(sent["SERVER_UUID"], self.master.uuid)
        self.assertEqual((sent["OPERATION"], sent["DATA"]), ("SUM", [1, 2]))

    def test_worker_reported_error_is_not_retried(self):
        def failing(message, conn):
            return {"TASK": "TASK_RESULT", "TASK_ID": message["TASK_ID"], "STATUS": "ERROR", "ERROR": "boom"}

        worker = self.fake_worker(failing)
        task = self.submit_task()
        self.master.run_on_worker(task, worker)
        self.assertEqual(task.reply["STATUS"], "ERROR")
        self.assertEqual(task.reply["ERROR"], "boom")
        self.assertIn("W1", self.master.workers, "erro de negócio não deve remover o Worker")
        self.assertEqual(self.master.tasks.qsize(), 0)

    def test_unreachable_worker_is_dropped_and_task_requeued(self):
        self.master.register_heartbeat("DEAD", "127.0.0.1", free_port())
        task = self.submit_task()
        self.master.run_on_worker(task, self.master.workers["DEAD"])
        self.assertNotIn("DEAD", self.master.workers)
        self.assertFalse(task.done.is_set())
        self.assertIs(self.master.tasks.get_nowait(), task)
        self.assertEqual(self.master.pending, 1, "tarefa reenfileirada continua pendente")

    def test_gives_up_after_max_attempts(self):
        self.master.register_heartbeat("DEAD", "127.0.0.1", free_port())
        task = self.submit_task()
        task.attempts = self.master.max_attempts
        self.master.run_on_worker(task, self.master.workers["DEAD"])
        self.assertTrue(task.done.is_set())
        self.assertEqual(task.reply["STATUS"], "ERROR")
        self.assertIn("3 tentativas", task.reply["ERROR"])
        self.assertEqual(self.master.pending, 0)

    def test_worker_closing_without_reply_counts_as_failure(self):
        worker = self.fake_worker(lambda message, conn: None)
        task = self.submit_task()
        self.master.run_on_worker(task, worker)
        self.assertNotIn("W1", self.master.workers)
        self.assertIs(self.master.tasks.get_nowait(), task)

    def test_mismatched_task_id_counts_as_failure(self):
        worker = self.fake_worker(lambda message, conn: {"TASK": "TASK_RESULT", "TASK_ID": "OTHER", "STATUS": "OK"})
        task = self.submit_task()
        self.master.run_on_worker(task, worker)
        self.assertNotIn("W1", self.master.workers)
        self.assertFalse(task.done.is_set())

    def test_slow_worker_times_out(self):
        release = threading.Event()

        def slow(message, conn):
            release.wait(5)
            return None

        worker = self.fake_worker(slow)
        task = self.submit_task()
        start = time.monotonic()
        self.master.run_on_worker(task, worker)
        release.set()
        self.assertLess(time.monotonic() - start, 3)
        self.assertNotIn("W1", self.master.workers)
        self.assertIs(self.master.tasks.get_nowait(), task)


class MasterServerTests(unittest.TestCase):
    """Master rodando de verdade (socket + threads), com Workers simulados."""

    def setUp(self):
        self.master = make_master(worker_connect_timeout=1, worker_task_timeout=2, client_wait_timeout=5)
        self.master.start()
        self.servers = []

    def tearDown(self):
        self.master.stop()
        for s in self.servers:
            s.close()

    def submit(self, operation="SUM", data=None):
        return request("127.0.0.1", self.master.port,
                       {"TASK": "SUBMIT", "OPERATION": operation, "DATA": data or [1]}, read_timeout=10)

    def test_heartbeat_over_socket(self):
        reply = request("127.0.0.1", self.master.port, {"SERVER_UUID": "W1", "TASK": "HEARTBEAT", "PORT": 6000})
        self.assertEqual(reply["RESPONSE"], "ALIVE")
        self.assertIn("W1", self.master.workers)

    def test_invalid_json_gets_error_reply(self):
        with socket.create_connection(("127.0.0.1", self.master.port), timeout=3) as sock:
            sock.sendall(b"isto nao e json\n")
            reply = recv_message(sock)
        self.assertEqual(reply["STATUS"], "ERROR")
        self.assertIn("JSON", reply["ERROR"])

    def test_empty_connection_is_ignored(self):
        socket.create_connection(("127.0.0.1", self.master.port), timeout=3).close()
        reply = request("127.0.0.1", self.master.port, {"TASK": "STATUS"})
        self.assertEqual(reply["STATUS"], "OK")

    def test_submit_is_dispatched_round_robin(self):
        for name in ("W1", "W2"):
            server = FakeServer(ok_worker_behavior(name))
            self.servers.append(server)
            self.master.register_heartbeat(name, "127.0.0.1", server.port)
        workers = [self.submit()["WORKER_UUID"] for _ in range(4)]
        self.assertEqual(workers, ["W1", "W2", "W1", "W2"])
        self.assertEqual(self.master.pending, 0)

    def test_failover_to_next_worker(self):
        self.master.register_heartbeat("DEAD", "127.0.0.1", free_port())
        server = FakeServer(ok_worker_behavior("ALIVE"))
        self.servers.append(server)
        self.master.register_heartbeat("ALIVE", "127.0.0.1", server.port)
        reply = self.submit()
        self.assertEqual(reply["STATUS"], "OK")
        self.assertEqual(reply["WORKER_UUID"], "ALIVE")
        self.assertNotIn("DEAD", self.master.workers)

    def test_task_waits_for_a_worker_to_join(self):
        result = {}
        thread = threading.Thread(target=lambda: result.update(self.submit()))
        thread.start()
        self.assertTrue(wait_until(lambda: self.master.pending == 1))
        time.sleep(0.3)
        self.assertTrue(thread.is_alive(), "sem Workers, a tarefa deve esperar na fila")
        server = FakeServer(ok_worker_behavior("LATE"))
        self.servers.append(server)
        self.master.register_heartbeat("LATE", "127.0.0.1", server.port)
        thread.join(5)
        self.assertEqual(result["STATUS"], "OK")
        self.assertEqual(result["WORKER_UUID"], "LATE")

    def test_monitor_drops_workers_without_heartbeat(self):
        self.master.stop()
        master = make_master(worker_timeout=0.3, monitor_interval=0.05)
        master.start()
        try:
            request("127.0.0.1", master.port, {"SERVER_UUID": "W1", "TASK": "HEARTBEAT", "PORT": 6000})
            self.assertIn("W1", master.workers)
            self.assertTrue(wait_until(lambda: "W1" not in master.workers, timeout=3))
        finally:
            master.stop()

    def test_stop_closes_listening_socket(self):
        port = self.master.port
        self.master.stop()
        with self.assertRaises(OSError):
            request("127.0.0.1", port, {"TASK": "STATUS"}, connect_timeout=1)


if __name__ == "__main__":
    unittest.main()

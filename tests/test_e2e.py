"""
Testes ponta a ponta: Master, Workers e Client rodam como processos separados,
exatamente como pela linha de comando, e conversam por TCP de verdade.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

from protocol import request
from tests.helpers import free_port, wait_until

ROOT = Path(__file__).resolve().parent.parent
ENV = {**os.environ, "PYTHONIOENCODING": "utf-8", "PYTHONUNBUFFERED": "1"}


class Cluster:
    """Sobe e derruba processos de Master e Workers, guardando os logs em arquivos."""

    def __init__(self):
        self.master_port = free_port()
        self.logdir = tempfile.TemporaryDirectory()
        self.procs = []

    def spawn(self, script, *args, name):
        log = open(Path(self.logdir.name) / f"{name}.log", "w", encoding="utf-8")
        proc = subprocess.Popen(
            [sys.executable, str(ROOT / script), *map(str, args)],
            cwd=ROOT, env=ENV, stdout=log, stderr=subprocess.STDOUT,
        )
        proc.log_file = log
        proc.name = name
        self.procs.append(proc)
        return proc

    def start_master(self, worker_timeout=2):
        proc = self.spawn("Master.py", "--host", "127.0.0.1", "--port", self.master_port,
                          "--worker-timeout", worker_timeout, name="master")
        if not wait_until(self.master_is_up, timeout=10):
            raise RuntimeError(f"Master não subiu:\n{self.read_log(proc)}")
        return proc

    def start_worker(self, name):
        return self.spawn("Worker.py", "--master-host", "127.0.0.1", "--master-port", self.master_port,
                          "--heartbeat-interval", 0.3, "--name", name, name=name)

    def master_is_up(self):
        try:
            return self.status()
        except OSError:
            return None

    def status(self):
        return request("127.0.0.1", self.master_port, {"TASK": "STATUS"}, connect_timeout=1, read_timeout=5)

    def worker_count(self):
        status = self.master_is_up()
        return len(status["WORKERS"]) if status else 0

    def client(self, *args, timeout=60):
        return subprocess.run(
            [sys.executable, str(ROOT / "Client.py"), "--master-port", str(self.master_port), *map(str, args)],
            cwd=ROOT, env=ENV, capture_output=True, text=True, encoding="utf-8", timeout=timeout,
        )

    def read_log(self, proc):
        proc.log_file.flush()
        return (Path(self.logdir.name) / f"{proc.name}.log").read_text(encoding="utf-8", errors="replace")

    def kill(self, proc):
        if proc.poll() is None:
            proc.kill()
            proc.wait(10)

    def shutdown(self):
        for proc in self.procs:
            self.kill(proc)
            proc.log_file.close()
        self.logdir.cleanup()


class EndToEndTests(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster()
        self.addCleanup(self.cluster.shutdown)

    def start_cluster(self, workers=2):
        self.master = self.cluster.start_master()
        self.workers = [self.cluster.start_worker(f"W{i}") for i in range(1, workers + 1)]
        self.assertTrue(wait_until(lambda: self.cluster.worker_count() == workers, timeout=10),
                        f"Workers não se registraram:\n{self.cluster.read_log(self.master)}")

    def submit(self, *args):
        result = self.cluster.client("submit", *args)
        return result.returncode, json.loads(result.stdout)

    def test_each_operation_through_the_whole_stack(self):
        self.start_cluster(workers=1)
        cases = [
            (("SUM", 1, 2, 3.5), 6.5),
            (("REVERSE", "olá", "mundo"), "odnum álo"),
            (("COUNT_PRIMES", 100000), 9592),
            (("SLEEP", 0.2), 0.2),
        ]
        for args, expected in cases:
            with self.subTest(operation=args[0]):
                code, reply = self.submit(*args)
                self.assertEqual(code, 0, reply)
                self.assertEqual(reply["STATUS"], "OK")
                self.assertEqual(reply["RESULT"], expected)
                self.assertTrue(reply["WORKER_UUID"].startswith("WORKER-W1-"))

    def test_load_is_split_evenly_between_workers(self):
        self.start_cluster(workers=2)
        result = self.cluster.client("demo", "--count", 8)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        counts = Counter(re.findall(r"(WORKER-W\d-\w{4})", result.stdout.split("Tarefas por Worker")[0]))
        self.assertEqual(len(counts), 2, result.stdout)
        self.assertEqual(sorted(counts.values()), [4, 4], result.stdout)
        self.assertEqual(self.cluster.status()["PENDING"], 0)

    def test_tasks_run_in_parallel_across_workers(self):
        self.start_cluster(workers=2)
        procs = [subprocess.Popen(
            [sys.executable, str(ROOT / "Client.py"), "--master-port", str(self.cluster.master_port),
             "submit", "SLEEP", "1.5"],
            cwd=ROOT, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE) for _ in range(4)]
        start = time.monotonic()
        outputs = [p.communicate(timeout=30) for p in procs]
        elapsed = time.monotonic() - start
        self.assertTrue(all(p.returncode == 0 for p in procs), outputs)
        workers = {json.loads(out)["WORKER_UUID"] for out, _ in outputs}
        self.assertEqual(len(workers), 2)
        self.assertLess(elapsed, 5.0, "4 tarefas de 1,5s em sequência levariam 6s")

    def test_invalid_operation_and_invalid_data_return_errors(self):
        self.start_cluster(workers=1)
        code, reply = self.submit("DIVIDE", 1)
        self.assertEqual(code, 1)
        self.assertIn("operação desconhecida", reply["ERROR"])
        code, reply = self.submit("COUNT_PRIMES", -5)
        self.assertEqual(code, 1)
        self.assertIn("COUNT_PRIMES", reply["ERROR"])
        self.assertEqual(self.cluster.worker_count(), 1, "erros de tarefa não devem derrubar o Worker")

    def test_failover_when_a_worker_dies(self):
        self.start_cluster(workers=2)
        dead = self.workers[0]
        self.cluster.kill(dead)
        # Logo após a morte o Master ainda o considera vivo: as tarefas precisam ser reenviadas.
        for _ in range(4):
            code, reply = self.submit("SUM", 1, 1)
            self.assertEqual(code, 0, reply)
            self.assertTrue(reply["WORKER_UUID"].startswith("WORKER-W2-"), reply)
        self.assertTrue(wait_until(lambda: self.cluster.worker_count() == 1, timeout=5))

    def test_dead_worker_is_removed_by_heartbeat_timeout(self):
        self.start_cluster(workers=2)
        self.cluster.kill(self.workers[1])
        self.assertTrue(wait_until(lambda: self.cluster.worker_count() == 1, timeout=6))
        log = self.cluster.read_log(self.master)
        self.assertIn("sem heartbeat", log)

    def test_task_waits_until_a_worker_joins(self):
        self.cluster.start_master()
        pending = subprocess.Popen(
            [sys.executable, str(ROOT / "Client.py"), "--master-port", str(self.cluster.master_port),
             "submit", "SUM", "40", "2"],
            cwd=ROOT, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.assertTrue(wait_until(lambda: self.cluster.status()["PENDING"] == 1, timeout=10))
        self.cluster.start_worker("LATE")
        out, err = pending.communicate(timeout=30)
        self.assertEqual(pending.returncode, 0, err)
        self.assertEqual(json.loads(out)["RESULT"], 42)

    def test_worker_survives_master_restart(self):
        self.start_cluster(workers=1)
        self.cluster.kill(self.master)
        self.assertTrue(wait_until(lambda: "Tentando reconectar" in self.cluster.read_log(self.workers[0]), timeout=5))
        self.assertIsNone(self.workers[0].poll(), "Worker não deve morrer quando o Master cai")
        self.master = self.cluster.start_master()
        self.assertTrue(wait_until(lambda: self.cluster.worker_count() == 1, timeout=10))
        code, reply = self.submit("REVERSE", "ok")
        self.assertEqual((code, reply["RESULT"]), (0, "ko"))

    def test_client_reports_master_down(self):
        result = self.cluster.client("status")
        self.assertEqual(result.returncode, 2)
        self.assertIn("Não foi possível falar com o Master", result.stderr)

    def test_status_command(self):
        self.start_cluster(workers=2)
        result = self.cluster.client("status")
        self.assertEqual(result.returncode, 0)
        status = json.loads(result.stdout)
        self.assertEqual(status["PENDING"], 0)
        self.assertEqual(sorted(w["SERVER_UUID"][:9] for w in status["WORKERS"]), ["WORKER-W1", "WORKER-W2"])

    def test_master_logs_follow_the_sequence_diagram(self):
        self.start_cluster(workers=1)
        code, _ = self.submit("SUM", 1)
        self.assertEqual(code, 0)
        log = self.cluster.read_log(self.master)
        for marker in ("enfileirada | pendentes=1", "-> WORKER-W1", "finalizada (OK) | pendentes=0"):
            self.assertIn(marker, log)


if __name__ == "__main__":
    unittest.main()

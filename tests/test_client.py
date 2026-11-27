import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

import Client
from Client import build_data, demo_tasks, parse_number
from tests.helpers import FakeServer, free_port


class ParsingTests(unittest.TestCase):
    def test_parse_number(self):
        self.assertEqual(parse_number("3"), 3)
        self.assertIsInstance(parse_number("3"), int)
        self.assertEqual(parse_number("-2.5"), -2.5)
        with self.assertRaises(ValueError):
            parse_number("abc")

    def test_build_data(self):
        self.assertEqual(build_data("SUM", ["1", "2.5"]), [1, 2.5])
        self.assertEqual(build_data("SUM", []), [])
        self.assertEqual(build_data("REVERSE", ["olá", "mundo"]), "olá mundo")
        self.assertEqual(build_data("COUNT_PRIMES", ["100"]), 100)
        self.assertEqual(build_data("SLEEP", ["0.5"]), 0.5)

    def test_build_data_errors(self):
        with self.assertRaises(ValueError):
            build_data("SUM", ["1", "x"])
        with self.assertRaises(ValueError):
            build_data("SLEEP", [])
        with self.assertRaises(ValueError):
            build_data("COUNT_PRIMES", ["1", "2"])

    def test_demo_tasks_cycles_through_samples(self):
        tasks = demo_tasks(9)
        self.assertEqual(len(tasks), 9)
        self.assertEqual(tasks[0], tasks[4])
        self.assertEqual({op for op, _ in tasks}, {"SLEEP", "SUM", "COUNT_PRIMES", "REVERSE"})


class MainTests(unittest.TestCase):
    def setUp(self):
        self.server = FakeServer(self.fake_master)

    def tearDown(self):
        self.server.close()

    @staticmethod
    def fake_master(message, conn):
        if message["TASK"] == "STATUS":
            return {"TASK": "STATUS", "STATUS": "OK", "PENDING": 0, "WORKERS": []}
        ok = message["OPERATION"] != "FAIL"
        reply = {"TASK": "SUBMIT", "TASK_ID": "T0001", "WORKER_UUID": "W1", "STATUS": "OK" if ok else "ERROR"}
        reply["RESULT" if ok else "ERROR"] = message["DATA"]
        return reply

    def run_main(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            try:
                code = Client.main(["--master-port", str(self.server.port), *argv])
            except SystemExit as e:
                code = e.code
        return code, out.getvalue(), err.getvalue()

    def test_submit_sends_expected_payload(self):
        code, out, _ = self.run_main("submit", "sum", "1", "2")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["RESULT"], [1, 2])
        sent = self.server.received[0]
        self.assertEqual(sent["TASK"], "SUBMIT")
        self.assertEqual(sent["OPERATION"], "SUM", "a operação deve ser convertida para maiúsculas")
        self.assertTrue(sent["CLIENT_UUID"].startswith("CLIENT-"))

    def test_submit_error_returns_exit_code_1(self):
        code, out, _ = self.run_main("submit", "FAIL", "1")
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["STATUS"], "ERROR")

    def test_invalid_arguments_exit_with_usage_error(self):
        code, _, err = self.run_main("submit", "SUM", "x")
        self.assertEqual(code, 2)
        self.assertIn("não é um número", err)
        self.assertEqual(self.server.received, [], "nada deve ser enviado com argumentos inválidos")

    def test_status(self):
        code, out, _ = self.run_main("status")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["PENDING"], 0)

    def test_demo(self):
        code, out, _ = self.run_main("demo", "--count", "4")
        self.assertEqual(code, 0)
        self.assertIn("Tarefas por Worker", out)
        self.assertIn("W1: 4", out)

    def test_master_down_returns_exit_code_2(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = Client.main(["--master-port", str(free_port()), "status"])
        self.assertEqual(code, 2)
        self.assertIn("Não foi possível falar com o Master", err.getvalue())


if __name__ == "__main__":
    unittest.main()

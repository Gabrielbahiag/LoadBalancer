"""Utilitários compartilhados pelos testes."""
import socket
import threading
import time

from protocol import recv_message, send_message


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(predicate, timeout=5.0, interval=0.02):
    """Espera até predicate() ser verdadeiro; retorna o último valor."""
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value or time.monotonic() >= deadline:
            return value
        time.sleep(interval)


class FakeServer:
    """
    Servidor TCP de teste. Para cada conexão chama behavior(message, conn),
    que pode devolver um dict (enviado como resposta) ou None (nada é enviado).
    """

    def __init__(self, behavior):
        self.behavior = behavior
        self.received = []
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen()
        self.port = self.sock.getsockname()[1]
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def _loop(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _handle(self, conn):
        with conn:
            try:
                message = recv_message(conn)
                self.received.append(message)
                reply = self.behavior(message, conn)
                if reply is not None:
                    send_message(conn, reply)
            except OSError:
                pass

    def close(self):
        self.sock.close()


def ok_worker_behavior(worker_uuid="WORKER-FAKE"):
    def behavior(message, conn):
        return {
            "SERVER_UUID": worker_uuid,
            "TASK": "TASK_RESULT",
            "TASK_ID": message["TASK_ID"],
            "STATUS": "OK",
            "RESULT": message.get("DATA"),
        }
    return behavior

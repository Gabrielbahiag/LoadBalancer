"""
Worker.

- Envia HEARTBEAT ao Master periodicamente, informando a porta em que escuta.
- Escuta TASK_REQUEST do Master, executa a operação e responde TASK_RESULT.
"""
import argparse
import socket
import threading
import time
import uuid

from protocol import ProtocolError, safe_console, recv_message, request, send_message

DEFAULT_MASTER_HOST = "127.0.0.1"
DEFAULT_MASTER_PORT = 5000

MAX_PRIME_LIMIT = 5_000_000
MAX_SLEEP_SECONDS = 30
PRINT_LOCK = threading.Lock()


# ------------------------------------------------------------------- Operações

def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def op_sum(data):
    if not isinstance(data, list) or not all(_is_number(x) for x in data):
        raise ValueError("SUM espera uma lista de números")
    return sum(data)


def op_reverse(data):
    if not isinstance(data, str):
        raise ValueError("REVERSE espera uma string")
    return data[::-1]


def op_count_primes(data):
    """Conta os primos <= n (crivo de Eratóstenes). Operação de uso intenso de CPU."""
    if not isinstance(data, int) or isinstance(data, bool) or not 0 <= data <= MAX_PRIME_LIMIT:
        raise ValueError(f"COUNT_PRIMES espera um inteiro entre 0 e {MAX_PRIME_LIMIT}")
    n = data
    if n < 2:
        return 0
    sieve = bytearray([1]) * (n + 1)
    sieve[0] = sieve[1] = 0
    for i in range(2, int(n ** 0.5) + 1):
        if sieve[i]:
            sieve[i * i :: i] = bytes(len(range(i * i, n + 1, i)))
    return sum(sieve)


def op_sleep(data):
    """Simula uma tarefa demorada."""
    if not _is_number(data) or not 0 <= data <= MAX_SLEEP_SECONDS:
        raise ValueError(f"SLEEP espera um número de segundos entre 0 e {MAX_SLEEP_SECONDS}")
    time.sleep(data)
    return data


OPERATIONS = {
    "SUM": op_sum,
    "REVERSE": op_reverse,
    "COUNT_PRIMES": op_count_primes,
    "SLEEP": op_sleep,
}


def execute(operation, data):
    """Executa uma operação. Retorna (STATUS, RESULT ou mensagem de erro)."""
    func = OPERATIONS.get(operation)
    if func is None:
        return "ERROR", f"operação desconhecida: {operation!r}"
    try:
        return "OK", func(data)
    except ValueError as e:
        return "ERROR", str(e)


# ---------------------------------------------------------------------- Worker

class Worker:
    def __init__(
        self,
        master_host=DEFAULT_MASTER_HOST,
        master_port=DEFAULT_MASTER_PORT,
        listen_host="0.0.0.0",
        listen_port=0,             # 0 = o sistema escolhe uma porta livre
        name="Marlon",
        heartbeat_interval=5.0,
        verbose=True,
    ):
        self.uuid = f"WORKER-{name}-{uuid.uuid4().hex[:4].upper()}"
        self.master_host = master_host
        self.master_port = master_port
        self.listen_host = listen_host
        self.port = listen_port
        self.heartbeat_interval = heartbeat_interval
        self.verbose = verbose
        self.server_sock = None
        self.stopped = threading.Event()
        self.tasks_done = 0

    def log(self, text):
        if self.verbose:
            with PRINT_LOCK:  # evita que logs de threads diferentes se misturem na mesma linha
                print(text, flush=True)

    # ---------------------------------------------------------------- Heartbeat

    def send_heartbeat_once(self):
        payload = {"SERVER_UUID": self.uuid, "TASK": "HEARTBEAT", "PORT": self.port}
        try:
            resp = request(self.master_host, self.master_port, payload, connect_timeout=3, read_timeout=3)
            self.log(f"[STATUS] Master respondeu: {resp.get('RESPONSE')}")
            return resp.get("RESPONSE") == "ALIVE"
        except (OSError, ProtocolError) as e:
            self.log(f"[AVISO] Tentando reconectar... Erro: {e}")
            return False

    def heartbeat_loop(self):
        while not self.stopped.is_set():
            self.send_heartbeat_once()
            self.stopped.wait(self.heartbeat_interval)

    # ------------------------------------------------------------------ Tarefas

    def handle_task(self, conn, addr):
        with conn:
            try:
                conn.settimeout(10)
                message = recv_message(conn)
                if message is None:
                    return
                if message.get("TASK") != "TASK_REQUEST":
                    reply = {
                        "SERVER_UUID": self.uuid,
                        "TASK": "TASK_RESULT",
                        "TASK_ID": message.get("TASK_ID"),
                        "STATUS": "ERROR",
                        "ERROR": f"TASK desconhecida: {message.get('TASK')!r}",
                    }
                else:
                    task_id = message.get("TASK_ID")
                    operation = message.get("OPERATION")
                    self.log(f"[TAREFA] {task_id}: {operation} recebida do Master")
                    status, value = execute(operation, message.get("DATA"))
                    reply = {
                        "SERVER_UUID": self.uuid,
                        "TASK": "TASK_RESULT",
                        "TASK_ID": task_id,
                        "STATUS": status,
                    }
                    reply["RESULT" if status == "OK" else "ERROR"] = value
                    self.tasks_done += 1
                    self.log(f"[TAREFA] {task_id}: {status}")
                send_message(conn, reply)
            except (OSError, ProtocolError) as e:
                self.log(f"[ERRO] Falha ao processar tarefa de {addr}: {e}")

    def accept_loop(self):
        while not self.stopped.is_set():
            try:
                conn, addr = self.server_sock.accept()
            except OSError:
                break  # socket fechado em stop()
            threading.Thread(target=self.handle_task, args=(conn, addr), daemon=True).start()

    # ----------------------------------------------------------------- Controle

    def start(self):
        """Abre a porta de tarefas e inicia heartbeat + aceitação. Não bloqueia."""
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.listen_host, self.port))
        self.server_sock.listen()
        self.port = self.server_sock.getsockname()[1]
        self.log(f"Iniciando {self.uuid} (tarefas na porta {self.port}, Master em {self.master_host}:{self.master_port})...")
        threading.Thread(target=self.accept_loop, daemon=True).start()
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()

    def stop(self):
        self.stopped.set()
        if self.server_sock:
            self.server_sock.close()
        self.log('Como dizia minha ex: Acabou!')


def main():
    parser = argparse.ArgumentParser(description="Worker do balanceador de carga")
    parser.add_argument("--master-host", default=DEFAULT_MASTER_HOST)
    parser.add_argument("--master-port", type=int, default=DEFAULT_MASTER_PORT)
    parser.add_argument("--port", type=int, default=0, help="porta para receber tarefas (0 = automática)")
    parser.add_argument("--name", default="Marlon", help="nome usado no UUID do Worker")
    parser.add_argument("--heartbeat-interval", type=float, default=5.0)
    args = parser.parse_args()
    safe_console()

    worker = Worker(
        args.master_host,
        args.master_port,
        listen_port=args.port,
        name=args.name,
        heartbeat_interval=args.heartbeat_interval,
    )
    worker.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        worker.stop()


if __name__ == "__main__":
    main()

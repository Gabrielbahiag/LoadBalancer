"""
Master (balanceador de carga).

Recebe três tipos de mensagem na mesma porta TCP, identificadas pelo campo TASK:
  HEARTBEAT - enviada pelos Workers; registra/renova o Worker e responde ALIVE.
  SUBMIT    - enviada pelos Clientes; a tarefa entra na fila e é distribuída
              em round-robin entre os Workers vivos. A resposta ao Cliente só
              é enviada quando um Worker devolve o TASK_RESULT.
  STATUS    - enviada pelos Clientes; retorna Workers vivos e tarefas pendentes.
"""
import argparse
import itertools
import queue
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field

from protocol import ProtocolError, safe_console, recv_message, request, send_message

DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
PRINT_LOCK = threading.Lock()


@dataclass
class WorkerInfo:
    uuid: str
    host: str
    port: int
    last_seen: float


@dataclass
class Task:
    task_id: str
    operation: str
    data: object
    attempts: int = 0
    done: threading.Event = field(default_factory=threading.Event)
    reply: dict = None


class Master:
    def __init__(
        self,
        host=DEFAULT_HOST,
        port=DEFAULT_PORT,
        name="Enzio",
        worker_timeout=15.0,       # segundos sem heartbeat até o Worker ser removido
        max_attempts=3,            # tentativas de envio de uma tarefa antes de desistir
        worker_connect_timeout=3.0,
        worker_task_timeout=60.0,  # tempo máximo de execução de uma tarefa no Worker
        client_wait_timeout=120.0, # tempo máximo que o Cliente espera pelo resultado
        monitor_interval=1.0,
        verbose=True,
    ):
        self.host = host
        self.port = port
        self.uuid = f"MASTER-{name}-{uuid.uuid4().hex[:4].upper()}"
        self.worker_timeout = worker_timeout
        self.max_attempts = max_attempts
        self.worker_connect_timeout = worker_connect_timeout
        self.worker_task_timeout = worker_task_timeout
        self.client_wait_timeout = client_wait_timeout
        self.monitor_interval = monitor_interval
        self.verbose = verbose

        # A ordem de inserção do dict define a ordem do round-robin.
        self.workers = {}
        self.workers_lock = threading.Lock()
        self.rr_index = 0

        self.tasks = queue.Queue()
        self.pending = 0
        self.pending_lock = threading.Lock()
        self.task_counter = itertools.count(1)

        self.server_sock = None
        self.stopped = threading.Event()

    def log(self, text):
        if self.verbose:
            with PRINT_LOCK:  # evita que logs de threads diferentes se misturem na mesma linha
                print(text, flush=True)

    # ------------------------------------------------------------------ Workers

    def register_heartbeat(self, worker_id, host, port):
        """Registra um Worker novo ou renova o last_seen de um existente."""
        now = time.monotonic()
        with self.workers_lock:
            info = self.workers.get(worker_id)
            if info is None:
                self.workers[worker_id] = WorkerInfo(worker_id, host, port, now)
                is_new = True
            else:
                info.host, info.port, info.last_seen = host, port, now
                is_new = False
        if is_new:
            self.log(f" [+] Worker registrado: {worker_id} [{host}:{port}]")
        return is_new

    def drop_worker(self, worker_id, reason):
        with self.workers_lock:
            removed = self.workers.pop(worker_id, None)
        if removed:
            self.log(f" [-] Worker removido: {worker_id} ({reason})")
        return removed is not None

    def drop_stale_workers(self):
        limit = time.monotonic() - self.worker_timeout
        with self.workers_lock:
            stale = [w.uuid for w in self.workers.values() if w.last_seen < limit]
        for worker_id in stale:
            self.drop_worker(worker_id, f"sem heartbeat há mais de {self.worker_timeout:g}s")
        return stale

    def next_worker(self):
        """Escolhe o próximo Worker vivo em round-robin (None se não houver)."""
        with self.workers_lock:
            alive = list(self.workers.values())
            if not alive:
                return None
            worker = alive[self.rr_index % len(alive)]
            self.rr_index += 1
            return worker

    # ------------------------------------------------------------------- Tarefas

    def enqueue(self, task):
        with self.pending_lock:
            self.pending += 1
            pending = self.pending
        self.log(f" [q] Tarefa {task.task_id} ({task.operation}) enfileirada | pendentes={pending}")
        self.tasks.put(task)

    def finish(self, task, reply):
        task.reply = reply
        with self.pending_lock:
            self.pending -= 1
            pending = self.pending
        status = reply.get("STATUS")
        self.log(f" [ok] Tarefa {task.task_id} finalizada ({status}) | pendentes={pending}")
        task.done.set()

    def dispatch_loop(self):
        """Tira tarefas da fila e entrega cada uma ao próximo Worker (round-robin)."""
        while not self.stopped.is_set():
            try:
                task = self.tasks.get(timeout=0.5)
            except queue.Empty:
                continue
            worker = self.next_worker()
            warned = False
            while worker is None and not self.stopped.is_set():
                if not warned:
                    self.log(" [!] Nenhum Worker disponível; aguardando...")
                    warned = True
                time.sleep(0.2)
                worker = self.next_worker()
            if worker is None:
                return
            task.attempts += 1
            threading.Thread(
                target=self.run_on_worker, args=(task, worker), daemon=True
            ).start()

    def run_on_worker(self, task, worker):
        """Envia TASK_REQUEST ao Worker e trata o TASK_RESULT (ou a falha)."""
        self.log(f" [->] {task.task_id} -> {worker.uuid} (tentativa {task.attempts})")
        payload = {
            "SERVER_UUID": self.uuid,
            "TASK": "TASK_REQUEST",
            "TASK_ID": task.task_id,
            "OPERATION": task.operation,
            "DATA": task.data,
        }
        try:
            result = request(
                worker.host,
                worker.port,
                payload,
                connect_timeout=self.worker_connect_timeout,
                read_timeout=self.worker_task_timeout,
            )
            if result.get("TASK") != "TASK_RESULT" or result.get("TASK_ID") != task.task_id:
                raise ProtocolError(f"resposta inesperada: {result}")
        except (OSError, ProtocolError) as e:
            self.log(f" ⚠️ Falha ao executar {task.task_id} em {worker.uuid}: {e}")
            self.drop_worker(worker.uuid, "falha ao executar tarefa")
            if task.attempts < self.max_attempts:
                self.log(f" [q] Tarefa {task.task_id} reenfileirada")
                self.tasks.put(task)  # continua pendente: não mexe no contador
            else:
                self.finish(task, self.error_reply(
                    "SUBMIT",
                    f"tarefa falhou após {task.attempts} tentativas",
                    TASK_ID=task.task_id,
                ))
            return

        reply = {
            "SERVER_UUID": self.uuid,
            "TASK": "SUBMIT",
            "TASK_ID": task.task_id,
            "WORKER_UUID": worker.uuid,
            "STATUS": result.get("STATUS", "ERROR"),
        }
        if reply["STATUS"] == "OK":
            reply["RESULT"] = result.get("RESULT")
        else:
            reply["ERROR"] = result.get("ERROR", "erro desconhecido no Worker")
        self.finish(task, reply)

    def monitor_loop(self):
        while not self.stopped.wait(self.monitor_interval):
            self.drop_stale_workers()

    # ---------------------------------------------------------------- Mensagens

    def error_reply(self, kind, message, **extra):
        return {"SERVER_UUID": self.uuid, "TASK": kind, "STATUS": "ERROR", "ERROR": message, **extra}

    def handle_heartbeat(self, message, addr):
        worker_id = message.get("SERVER_UUID", "Desconhecido")
        port = message.get("PORT")
        if isinstance(port, int) and not isinstance(port, bool) and 0 < port < 65536:
            self.register_heartbeat(worker_id, addr[0], port)
        else:
            self.log(f" [+] Heartbeat de {worker_id} sem PORT válida (não receberá tarefas)")
        return {"SERVER_UUID": self.uuid, "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}

    def handle_submit(self, message):
        operation = message.get("OPERATION")
        if not isinstance(operation, str) or not operation:
            return self.error_reply("SUBMIT", "campo OPERATION ausente ou inválido")
        task = Task(f"T{next(self.task_counter):04d}", operation, message.get("DATA"))
        self.enqueue(task)
        if not task.done.wait(self.client_wait_timeout):
            return self.error_reply("SUBMIT", "tempo esgotado aguardando resultado", TASK_ID=task.task_id)
        return task.reply

    def handle_status(self):
        now = time.monotonic()
        with self.workers_lock:
            workers = [
                {
                    "SERVER_UUID": w.uuid,
                    "HOST": w.host,
                    "PORT": w.port,
                    "LAST_SEEN_SECONDS": round(now - w.last_seen, 1),
                }
                for w in self.workers.values()
            ]
        with self.pending_lock:
            pending = self.pending
        return {
            "SERVER_UUID": self.uuid,
            "TASK": "STATUS",
            "STATUS": "OK",
            "PENDING": pending,
            "WORKERS": workers,
        }

    def handle_message(self, message, addr):
        kind = message.get("TASK")
        if kind == "HEARTBEAT":
            return self.handle_heartbeat(message, addr)
        if kind == "SUBMIT":
            return self.handle_submit(message)
        if kind == "STATUS":
            return self.handle_status()
        return self.error_reply(kind, f"TASK desconhecida: {kind!r}")

    def handle_connection(self, conn, addr):
        """Executada em uma thread separada para cada conexão."""
        with conn:
            try:
                conn.settimeout(10)
                message = recv_message(conn)
                if message is None:
                    return
                conn.settimeout(None)  # SUBMIT pode demorar até o Worker responder
                reply = self.handle_message(message, addr)
                conn.settimeout(10)
                send_message(conn, reply)
            except ProtocolError as e:
                self.log(f" ⚠️ Mensagem inválida de {addr}: {e}")
                try:
                    send_message(conn, self.error_reply(None, str(e)))
                except OSError:
                    pass
            except OSError as e:
                self.log(f" ❌ Erro de conexão com {addr}: {e}")

    # ----------------------------------------------------------------- Servidor

    def start(self):
        """Abre o socket e inicia as threads de apoio. Não bloqueia."""
        self.server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_sock.bind((self.host, self.port))
        self.server_sock.listen()
        self.port = self.server_sock.getsockname()[1]
        threading.Thread(target=self.dispatch_loop, daemon=True).start()
        threading.Thread(target=self.monitor_loop, daemon=True).start()
        threading.Thread(target=self.accept_loop, daemon=True).start()
        self.log(f"=== Master {self.uuid} Online ===")
        self.log(f"IP: {self.host} | Porta: {self.port}")
        self.log("Aguardando conexões múltiplas...\n")

    def accept_loop(self):
        while not self.stopped.is_set():
            try:
                conn, addr = self.server_sock.accept()
            except OSError:
                break  # socket fechado em stop()
            threading.Thread(target=self.handle_connection, args=(conn, addr), daemon=True).start()

    def stop(self):
        self.stopped.set()
        if self.server_sock:
            self.server_sock.close()


def main():
    parser = argparse.ArgumentParser(description="Master do balanceador de carga")
    parser.add_argument("--host", default=DEFAULT_HOST, help="IP para escutar (padrão: todas as interfaces)")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--name", default="Enzio", help="nome usado no UUID do Master")
    parser.add_argument("--worker-timeout", type=float, default=15.0,
                        help="segundos sem heartbeat até remover um Worker")
    args = parser.parse_args()
    safe_console()

    master = Master(args.host, args.port, args.name, worker_timeout=args.worker_timeout)
    try:
        master.start()
    except OSError as e:
        print(f"❌ Erro fatal no servidor: {e}")
        return
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nEncerrando Master...")
    finally:
        master.stop()


if __name__ == "__main__":
    main()

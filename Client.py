"""
Cliente: envia tarefas (SUBMIT) ao Master e consulta seu estado (STATUS).

Exemplos:
  python Client.py submit SUM 1 2 3.5
  python Client.py submit REVERSE "olá mundo"
  python Client.py submit COUNT_PRIMES 1000000
  python Client.py submit SLEEP 2
  python Client.py status
  python Client.py demo --count 10
"""
import argparse
import json
import sys
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from protocol import ProtocolError, safe_console, request

DEFAULT_MASTER_HOST = "127.0.0.1"
DEFAULT_MASTER_PORT = 5000
CLIENT_UUID = f"CLIENT-{uuid.uuid4().hex[:4].upper()}"


def parse_number(text):
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            raise ValueError(f"não é um número: {text!r}") from None


def build_data(operation, args):
    """Converte os argumentos da linha de comando no campo DATA da tarefa."""
    if operation == "SUM":
        return [parse_number(a) for a in args]
    if operation == "REVERSE":
        return " ".join(args)
    if len(args) != 1:
        raise ValueError(f"{operation} espera exatamente 1 argumento")
    return parse_number(args[0])


def submit(host, port, operation, data, timeout=130.0):
    payload = {"CLIENT_UUID": CLIENT_UUID, "TASK": "SUBMIT", "OPERATION": operation, "DATA": data}
    return request(host, port, payload, connect_timeout=3, read_timeout=timeout)


def status(host, port):
    return request(host, port, {"CLIENT_UUID": CLIENT_UUID, "TASK": "STATUS"}, read_timeout=10)


def demo_tasks(count):
    """Mistura de tarefas para demonstrar a distribuição entre os Workers."""
    samples = [
        ("SLEEP", 1),
        ("SUM", [1, 2, 3, 4, 5]),
        ("COUNT_PRIMES", 200_000),
        ("REVERSE", "balanceador de carga"),
    ]
    return [samples[i % len(samples)] for i in range(count)]


def run_demo(host, port, count):
    tasks = demo_tasks(count)
    with ThreadPoolExecutor(max_workers=count) as pool:
        replies = list(pool.map(lambda t: submit(host, port, *t), tasks))
    per_worker = Counter()
    for (operation, _), reply in zip(tasks, replies):
        worker = reply.get("WORKER_UUID", "-")
        per_worker[worker] += 1
        value = reply.get("RESULT", reply.get("ERROR"))
        print(f"{reply.get('TASK_ID', '?'):>6} {operation:<13} {reply.get('STATUS'):<6} {worker:<22} {value}")
    print("\nTarefas por Worker:")
    for worker, n in per_worker.most_common():
        print(f"  {worker}: {n}")
    return replies


def main(argv=None):
    parser = argparse.ArgumentParser(description="Cliente do balanceador de carga")
    parser.add_argument("--master-host", default=DEFAULT_MASTER_HOST)
    parser.add_argument("--master-port", type=int, default=DEFAULT_MASTER_PORT)
    sub = parser.add_subparsers(dest="command", required=True)

    p_submit = sub.add_parser("submit", help="envia uma tarefa")
    p_submit.add_argument("operation", help="SUM, REVERSE, COUNT_PRIMES ou SLEEP")
    p_submit.add_argument("args", nargs="*")

    sub.add_parser("status", help="mostra Workers vivos e tarefas pendentes")

    p_demo = sub.add_parser("demo", help="envia várias tarefas em paralelo")
    p_demo.add_argument("--count", type=int, default=8)

    args = parser.parse_args(argv)
    safe_console()
    host, port = args.master_host, args.master_port

    try:
        if args.command == "submit":
            operation = args.operation.upper()
            try:
                data = build_data(operation, args.args)
            except ValueError as e:
                parser.error(str(e))
            reply = submit(host, port, operation, data)
            print(json.dumps(reply, indent=2, ensure_ascii=False))
            return 0 if reply.get("STATUS") == "OK" else 1
        if args.command == "status":
            print(json.dumps(status(host, port), indent=2, ensure_ascii=False))
            return 0
        if args.command == "demo":
            replies = run_demo(host, port, args.count)
            return 0 if all(r.get("STATUS") == "OK" for r in replies) else 1
    except (OSError, ProtocolError) as e:
        print(f"❌ Não foi possível falar com o Master em {host}:{port}: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

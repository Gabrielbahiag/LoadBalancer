# Load Balancer — Master / Worker

🇺🇸 [English](#english) · 🇧🇷 [Português](#português)

![Sequence diagram / Diagrama de sequência](<image (1).png>)

---

## English

A small load balancer written in pure Python (standard library only) using TCP sockets and JSON messages.
A **Master** receives tasks from **Clients**, queues them, and distributes them **round-robin** among the
**Workers** that are alive. Workers announce themselves with periodic **heartbeats**.

### How it works

1. Each **Worker** opens its own TCP port to receive tasks and sends a `HEARTBEAT` to the Master every 5 s,
   including that port. The Master registers it and replies `ALIVE`.
2. A **Client** sends a task (`SUBMIT`) to the Master.
3. The Master puts the task on a queue and increments the **pending** counter.
4. A dispatcher thread takes the task and sends a `TASK_REQUEST` to the next Worker (round-robin).
5. The Worker runs it and returns a `TASK_RESULT`. The Master decrements **pending** and answers the Client.

**Fault tolerance**

- A Worker that misses heartbeats for 15 s (configurable) is removed from the rotation.
- If sending a task to a Worker fails (connection refused, timeout, malformed reply), the Worker is removed
  and the task is **re-queued** for the next one, up to 3 attempts.
- If no Worker is available, tasks wait in the queue until one joins.
- Workers keep retrying when the Master is down and re-register when it comes back.

### Files

| File | Description |
|---|---|
| `Master.py` | Load balancer: worker registry, task queue, round-robin dispatch, health monitor |
| `Worker.py` | Executes tasks and sends heartbeats |
| `Client.py` | Command-line client: submit tasks, check status, run a demo |
| `protocol.py` | Shared wire protocol (newline-delimited JSON over TCP) |
| `tests/` | Unit, integration and end-to-end tests |

### Requirements

Python 3.8+ — no external dependencies.

### Running

Open one terminal per process:

```bash
# 1. Master (listens on all interfaces, port 5000)
python Master.py

# 2. Two or more Workers (the task port is chosen automatically)
python Worker.py --master-host 127.0.0.1 --name Marlon
python Worker.py --master-host 127.0.0.1 --name Ana

# 3. Client
python Client.py submit SUM 1 2 3.5
python Client.py submit REVERSE "hello world"
python Client.py submit COUNT_PRIMES 1000000
python Client.py submit SLEEP 2
python Client.py status
python Client.py demo --count 8     # sends 8 tasks in parallel and shows which Worker ran each one
```

To run across machines on the same network, start the Master on one machine and pass its IP with
`--master-host` to the Workers and the Client. `Worker.py` and `Client.py` need `protocol.py` next to them.

Example output of `demo`:

```
 T0001 SLEEP         OK     WORKER-Marlon-10B0     1
 T0002 SUM           OK     WORKER-Ana-182A        15
 ...
Tarefas por Worker:
  WORKER-Marlon-10B0: 4
  WORKER-Ana-182A: 4
```

**Options**

| Script | Option | Default |
|---|---|---|
| `Master.py` | `--host`, `--port`, `--name`, `--worker-timeout` | `0.0.0.0`, `5000`, `Enzio`, `15` |
| `Worker.py` | `--master-host`, `--master-port`, `--port`, `--name`, `--heartbeat-interval` | `127.0.0.1`, `5000`, `0` (auto), `Marlon`, `5` |
| `Client.py` | `--master-host`, `--master-port` | `127.0.0.1`, `5000` |

### Supported operations

| Operation | `DATA` | Result |
|---|---|---|
| `SUM` | list of numbers | their sum |
| `REVERSE` | string | the reversed string |
| `COUNT_PRIMES` | integer `n` (0 – 5,000,000) | number of primes ≤ n (CPU-heavy) |
| `SLEEP` | seconds (0 – 30) | simulates a slow task |

Invalid data or an unknown operation returns `STATUS: "ERROR"` without affecting the Worker.

### Protocol

Every message is a JSON object terminated by `\n`. Each TCP connection carries exactly one request and one reply.
The `TASK` field identifies the message type.

| Direction | Message |
|---|---|
| Worker → Master | `{"SERVER_UUID": "WORKER-…", "TASK": "HEARTBEAT", "PORT": 6001}` |
| Master → Worker | `{"SERVER_UUID": "MASTER-…", "TASK": "HEARTBEAT", "RESPONSE": "ALIVE"}` |
| Client → Master | `{"CLIENT_UUID": "CLIENT-…", "TASK": "SUBMIT", "OPERATION": "SUM", "DATA": [1, 2]}` |
| Master → Worker | `{"SERVER_UUID": "MASTER-…", "TASK": "TASK_REQUEST", "TASK_ID": "T0001", "OPERATION": "SUM", "DATA": [1, 2]}` |
| Worker → Master | `{"SERVER_UUID": "WORKER-…", "TASK": "TASK_RESULT", "TASK_ID": "T0001", "STATUS": "OK", "RESULT": 3}` |
| Master → Client | `{"SERVER_UUID": "MASTER-…", "TASK": "SUBMIT", "TASK_ID": "T0001", "WORKER_UUID": "WORKER-…", "STATUS": "OK", "RESULT": 3}` |
| Client → Master | `{"TASK": "STATUS"}` → `{"TASK": "STATUS", "STATUS": "OK", "PENDING": 0, "WORKERS": [...]}` |

On failure, `STATUS` is `"ERROR"` and an `ERROR` field holds the message instead of `RESULT`.
A heartbeat without `PORT` (the original format) is still answered with `ALIVE`, but that Worker will not receive tasks.

### Tests

```bash
python -m unittest          # all 85 tests (~40 s)
python -m unittest -v tests.test_e2e    # only the end-to-end tests
```

| Suite | What it covers |
|---|---|
| `test_protocol.py` | Encoding/decoding, fragmented messages, size limit, timeouts |
| `test_worker.py` | Each operation and its validation, task handling, heartbeats, concurrency |
| `test_master.py` | Registry, round-robin, pending counter, retries, failover, timeouts, health monitor |
| `test_client.py` | Argument parsing, exit codes, error when the Master is down |
| `test_e2e.py` | Real processes: even load split, parallelism, a Worker dying mid-run, a Worker joining late, Master restart |

---

## Português

Um balanceador de carga simples em Python puro (só biblioteca padrão), usando sockets TCP e mensagens JSON.
Um **Master** recebe tarefas de **Clientes**, coloca-as numa fila e as distribui em **round-robin** entre
os **Workers** vivos. Os Workers se anunciam com **heartbeats** periódicos.

### Como funciona

1. Cada **Worker** abre a sua própria porta TCP para receber tarefas e envia um `HEARTBEAT` ao Master a cada 5 s,
   informando essa porta. O Master o registra e responde `ALIVE`.
2. Um **Cliente** envia uma tarefa (`SUBMIT`) ao Master.
3. O Master coloca a tarefa na fila e incrementa o contador de **pendentes**.
4. Uma thread de distribuição retira a tarefa e envia um `TASK_REQUEST` ao próximo Worker (round-robin).
5. O Worker executa e devolve um `TASK_RESULT`. O Master decrementa os **pendentes** e responde ao Cliente.

**Tolerância a falhas**

- Um Worker que fica 15 s sem heartbeat (configurável) sai da rotação.
- Se o envio de uma tarefa falhar (conexão recusada, timeout, resposta malformada), o Worker é removido e a tarefa
  volta para a fila e vai para o próximo, em até 3 tentativas.
- Se não houver nenhum Worker, as tarefas esperam na fila até algum entrar.
- Os Workers continuam tentando quando o Master cai e se registram de novo quando ele volta.

### Arquivos

| Arquivo | Descrição |
|---|---|
| `Master.py` | Balanceador: registro de Workers, fila de tarefas, distribuição round-robin, monitor de saúde |
| `Worker.py` | Executa as tarefas e envia heartbeats |
| `Client.py` | Cliente de linha de comando: envia tarefas, consulta status, roda uma demonstração |
| `protocol.py` | Protocolo compartilhado (JSON terminado por `\n` sobre TCP) |
| `tests/` | Testes unitários, de integração e ponta a ponta |

### Requisitos

Python 3.8+ — sem dependências externas.

### Como executar

Abra um terminal para cada processo:

```bash
# 1. Master (escuta em todas as interfaces, porta 5000)
python Master.py

# 2. Dois ou mais Workers (a porta de tarefas é escolhida automaticamente)
python Worker.py --master-host 127.0.0.1 --name Marlon
python Worker.py --master-host 127.0.0.1 --name Ana

# 3. Cliente
python Client.py submit SUM 1 2 3.5
python Client.py submit REVERSE "olá mundo"
python Client.py submit COUNT_PRIMES 1000000
python Client.py submit SLEEP 2
python Client.py status
python Client.py demo --count 8     # envia 8 tarefas em paralelo e mostra qual Worker executou cada uma
```

Para rodar em várias máquinas da mesma rede, inicie o Master em uma delas e passe o IP dela com `--master-host`
para os Workers e o Cliente (por exemplo `--master-host 10.62.206.35`). `Worker.py` e `Client.py` precisam do
`protocol.py` na mesma pasta.

**Opções**

| Script | Opção | Padrão |
|---|---|---|
| `Master.py` | `--host`, `--port`, `--name`, `--worker-timeout` | `0.0.0.0`, `5000`, `Enzio`, `15` |
| `Worker.py` | `--master-host`, `--master-port`, `--port`, `--name`, `--heartbeat-interval` | `127.0.0.1`, `5000`, `0` (automática), `Marlon`, `5` |
| `Client.py` | `--master-host`, `--master-port` | `127.0.0.1`, `5000` |

### Operações suportadas

| Operação | `DATA` | Resultado |
|---|---|---|
| `SUM` | lista de números | a soma |
| `REVERSE` | texto | o texto invertido |
| `COUNT_PRIMES` | inteiro `n` (0 – 5.000.000) | quantidade de primos ≤ n (uso intenso de CPU) |
| `SLEEP` | segundos (0 – 30) | simula uma tarefa demorada |

Dados inválidos ou operação desconhecida retornam `STATUS: "ERROR"` sem afetar o Worker.

### Protocolo

Toda mensagem é um objeto JSON terminado por `\n`. Cada conexão TCP carrega exatamente uma requisição e uma resposta.
O campo `TASK` identifica o tipo da mensagem. Os formatos estão na tabela [Protocol](#protocol) da seção em inglês
(os campos são os mesmos nos dois idiomas).

Em caso de falha, `STATUS` vale `"ERROR"` e o campo `ERROR` traz a mensagem no lugar de `RESULT`.
Um heartbeat sem `PORT` (formato original) continua recebendo `ALIVE`, mas esse Worker não recebe tarefas.

### Testes

```bash
python -m unittest          # todos os 85 testes (~40 s)
python -m unittest -v tests.test_e2e    # só os testes ponta a ponta
```

| Suíte | O que cobre |
|---|---|
| `test_protocol.py` | Codificação/decodificação, mensagens fragmentadas, limite de tamanho, timeouts |
| `test_worker.py` | Cada operação e sua validação, tratamento de tarefas, heartbeats, concorrência |
| `test_master.py` | Registro, round-robin, contador de pendentes, novas tentativas, failover, timeouts, monitor de saúde |
| `test_client.py` | Leitura de argumentos, códigos de saída, erro quando o Master está fora do ar |
| `test_e2e.py` | Processos reais: divisão igual da carga, paralelismo, Worker morrendo no meio, Worker entrando depois, reinício do Master |

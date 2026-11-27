"""
Protocolo de comunicação compartilhado entre Master, Worker e Client.

Cada mensagem é um objeto JSON terminado por '\\n', enviado por TCP.
Cada conexão carrega exatamente uma requisição e uma resposta.
"""
import json
import socket
import sys

ENCODING = "utf-8"
MAX_MESSAGE_BYTES = 1024 * 1024  # 1 MiB


class ProtocolError(Exception):
    """Mensagem malformada, grande demais ou conexão encerrada sem resposta."""


def encode_message(payload):
    return (json.dumps(payload) + "\n").encode(ENCODING)


def decode_message(line):
    """Converte uma linha (bytes, sem o '\\n') em dict, validando o formato."""
    try:
        message = json.loads(line.decode(ENCODING))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ProtocolError(f"JSON inválido: {e}") from e
    if not isinstance(message, dict):
        raise ProtocolError("a mensagem deve ser um objeto JSON")
    return message


def send_message(sock, payload):
    sock.sendall(encode_message(payload))


def recv_message(sock):
    """
    Lê do socket até encontrar '\\n' e devolve a mensagem decodificada.
    Retorna None se o outro lado fechar a conexão sem enviar nada.
    """
    buffer = bytearray()
    while b"\n" not in buffer:
        chunk = sock.recv(4096)
        if not chunk:
            if not buffer:
                return None
            break  # conexão fechada: aceita a última linha mesmo sem '\n'
        buffer.extend(chunk)
        if len(buffer) > MAX_MESSAGE_BYTES:
            raise ProtocolError("mensagem excede o tamanho máximo")
    line = bytes(buffer).split(b"\n", 1)[0]
    return decode_message(line)


def safe_console():
    """Evita UnicodeEncodeError ao imprimir emojis em consoles/pipes não UTF-8 (ex.: cp1252)."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")


def request(host, port, payload, connect_timeout=3.0, read_timeout=None):
    """Abre uma conexão, envia uma mensagem e espera uma resposta."""
    with socket.create_connection((host, port), timeout=connect_timeout) as sock:
        sock.settimeout(read_timeout)
        send_message(sock, payload)
        reply = recv_message(sock)
    if reply is None:
        raise ProtocolError("conexão encerrada sem resposta")
    return reply

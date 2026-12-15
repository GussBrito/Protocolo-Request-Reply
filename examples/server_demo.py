"""Servidor de demonstração.  Uso: python -m examples.server_demo [--port 9000]

Operações:  1 = maiúsculas (idempotente) | 2 = incrementa contador (NÃO idempotente) | 3 = soma "a,b"
"""
import argparse
from reqreply import Server

counter = 0

def upper(args: bytes) -> bytes:
    return args.upper()

def increment(args: bytes) -> bytes:
    global counter
    counter += 1
    print(f"  [servidor] contador executado -> {counter}")
    return str(counter).encode()

def add(args: bytes) -> bytes:
    a, b = args.decode().split(",")
    return str(int(a) + int(b)).encode()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--loss", type=float, default=0.0, help="prob. de perder respostas (simulação)")
    a = ap.parse_args()
    srv = Server(a.host, a.port, loss_rate=a.loss)
    srv.register(1, upper); srv.register(2, increment); srv.register(3, add)
    print(f"Servidor escutando em {srv.host}:{srv.port} (Ctrl+C para sair)")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        srv.close()

"""Lado servidor: getRequest e sendReply (Figura 5.3), com filtragem de duplicatas e histórico."""
import random
import socket
import time
from dataclasses import dataclass
from typing import Callable, Dict, Optional

from ._net import disable_udp_connreset
from .message import (Message, RemoteRef, REQUEST, REPLY, ACK, ONE_WAY,
                      ERROR_OPERATION_ID)


@dataclass
class Request:
    """Requisição recebida: a mensagem e o endereço (host, porta) do cliente."""
    message: Message
    client_host: str
    client_port: int


class Server:
    """Servidor do protocolo de requisição-resposta (semântica no máximo uma vez).

    Mantém um *histórico* {(host, porta) do cliente -> (requestId, resposta, instante)}.
    Como cada cliente faz uma requisição por vez, basta guardar a última resposta de cada um.
    history_ttl: segundos até descartar uma entrada (clientes não confirmam a última resposta).
    """

    def __init__(self, host="127.0.0.1", port=0, buffer_size=8192,
                 history_ttl=60.0, loss_rate=0.0, seed=None):
        self.buffer_size = buffer_size
        self.history_ttl = history_ttl
        self.loss_rate = loss_rate
        self._rng = random.Random(seed)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        disable_udp_connreset(self._sock)
        self._sock.bind((host, port))
        self.host, self.port = self._sock.getsockname()
        self.history: Dict[tuple, list] = {}    # addr -> [request_id, reply_bytes|None, timestamp]
        self.handlers: Dict[int, Callable[[bytes], bytes]] = {}

    # ------------------------------------------------------------------
    def register(self, operation_id: int, func: Callable[[bytes], bytes]):
        """Associa um operationId a uma função `func(bytes) -> bytes` (o procedimento de serviço)."""
        self.handlers[operation_id] = func

    def _send(self, data: bytes, addr):
        """Envia um datagrama (pode descartá-lo se loss_rate > 0, simulando perda)."""
        if self.loss_rate and self._rng.random() < self.loss_rate:
            return
        self._sock.sendto(data, addr)

    def _purge_history(self):
        """Remove do histórico as entradas mais antigas que history_ttl."""
        limit = time.monotonic() - self.history_ttl
        for addr in [a for a, e in self.history.items() if e[2] < limit]:
            del self.history[addr]

    @staticmethod
    def _is_older(a: int, b: int) -> bool:
        """True se requestId `a` é anterior a `b` (aritmética circular de 32 bits)."""
        return a != b and ((b - a) & 0xFFFFFFFF) < 2 ** 31

    # ------------------------------------------------------------------
    def get_request(self, timeout: Optional[float] = None) -> Optional[Request]:
        """Lê a próxima requisição NOVA do cliente (bloqueia até `timeout`; None se expirar).

        Antes de entregá-la, trata o que o protocolo exige:
          * ACK            -> apaga do histórico a resposta confirmada (e anteriores);
          * requisição duplicada (mesmo requestId do último do cliente):
                - resposta já enviada -> retransmite a resposta guardada, sem reexecutar;
                - ainda em execução   -> ignora;
          * requisição antiga (id menor que o último) -> descarta;
          * requisição nova -> registra no histórico (o que confirma implicitamente a
            resposta anterior) e a devolve ao chamador.
        Mensagens ONE_WAY (protocolo R) são entregues direto, sem histórico.
        """
        end = None if timeout is None else time.monotonic() + timeout
        while True:
            self._purge_history()
            if end is None:
                self._sock.settimeout(None)
            else:
                remaining = end - time.monotonic()
                if remaining <= 0:
                    return None
                self._sock.settimeout(remaining)
            try:
                raw, addr = self._sock.recvfrom(self.buffer_size)
            except socket.timeout:
                return None
            except ConnectionResetError:
                continue                                    # cliente já fechou (Windows): ignora
            try:
                msg = Message.unmarshal(raw)
            except ValueError:
                continue                                    # lixo na rede: ignora

            if msg.message_type == ACK:
                entry = self.history.get(addr)
                if entry and (entry[0] == msg.request_id or self._is_older(entry[0], msg.request_id)):
                    del self.history[addr]
                continue
            if msg.message_type == ONE_WAY:
                return Request(msg, addr[0], addr[1])
            if msg.message_type != REQUEST:
                continue

            entry = self.history.get(addr)
            if entry:
                if entry[0] == msg.request_id:               # duplicata
                    if entry[1] is not None:
                        self._send(entry[1], addr)           # retransmite resposta do histórico
                    continue
                if self._is_older(msg.request_id, entry[0]): # requisição atrasada/antiga
                    continue
            self.history[addr] = [msg.request_id, None, time.monotonic()]
            return Request(msg, addr[0], addr[1])

    def send_reply(self, reply: bytes, client_host: str, client_port: int,
                   request: Message, error: bool = False):
        """Envia `reply` ao cliente em (client_host, client_port).

        Copia o requestId (e a referência/operação) da `request` para a mensagem de
        resposta, para o cliente casá-la com sua chamada; guarda a resposta empacotada no
        histórico (permite retransmissão sem reexecutar). `error=True` marca a resposta com o
        operationId reservado ERROR_OPERATION_ID.
        """
        op = ERROR_OPERATION_ID if error else request.operation_id
        data = Message(REPLY, request.request_id, request.remote_ref, op, reply).marshal()
        addr = (client_host, client_port)
        entry = self.history.get(addr)
        if entry and entry[0] == request.request_id:
            entry[1], entry[2] = data, time.monotonic()
        self._send(data, addr)

    # ------------------------------------------------------------------
    def handle_one(self, timeout: Optional[float] = None) -> bool:
        """Atende uma requisição: get_request -> seleciona o procedimento -> executa -> send_reply.
        Retorna False se nada chegou antes do timeout. Operação desconhecida ou exceção
        no procedimento geram uma resposta de erro (o cliente recebe RemoteError)."""
        req = self.get_request(timeout)
        if req is None:
            return False
        msg = req.message
        func = self.handlers.get(msg.operation_id)
        try:
            if func is None:
                raise LookupError(f"operação {msg.operation_id} desconhecida")
            result, err = func(msg.arguments), False
        except Exception as e:                                # noqa: BLE001
            result, err = f"{type(e).__name__}: {e}".encode("utf-8"), True
        if msg.message_type != ONE_WAY:
            self.send_reply(result, req.client_host, req.client_port, msg, error=err)
        return True

    def serve_forever(self, stop_event=None, poll=0.2):
        """Laço principal do servidor; termina quando `stop_event` (threading.Event) é sinalizado."""
        while not (stop_event and stop_event.is_set()):
            self.handle_one(timeout=poll)

    def close(self):
        """Fecha o socket do servidor."""
        self._sock.close()

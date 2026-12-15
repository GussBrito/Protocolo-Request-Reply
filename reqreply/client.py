"""Lado cliente: operação doOperation (Figura 5.3)."""
import random
import socket
import time

from ._net import disable_udp_connreset
from .message import (Message, RemoteRef, REQUEST, REPLY, ACK, ONE_WAY,
                      ERROR_OPERATION_ID, MAX_REQUEST_ID)


class RequestTimeout(Exception):
    """Nenhuma resposta recebida após todas as retransmissões."""


class RemoteError(Exception):
    """O servidor respondeu com erro (operação desconhecida ou exceção no servidor)."""


class Client:
    """Cliente do protocolo de requisição-resposta sobre datagramas UDP.

    protocol: "R"   -> só envia a requisição, não espera resposta;
              "RR"  -> requisição + resposta (a resposta confirma a requisição);
              "RRA" -> RR + mensagem de confirmação da resposta enviada ao servidor.
    timeout:  segundos de espera pela resposta antes de retransmitir.
    max_retries: nº de retransmissões após o primeiro envio.
    loss_rate: probabilidade (0..1) de descartar um datagrama enviado - só para simular falhas nos testes.
    """

    def __init__(self, protocol="RR", timeout=1.0, max_retries=3,
                 buffer_size=8192, loss_rate=0.0, seed=None):
        if protocol not in ("R", "RR", "RRA"):
            raise ValueError("protocol deve ser 'R', 'RR' ou 'RRA'")
        self.protocol = protocol
        self.timeout = timeout
        self.max_retries = max_retries
        self.buffer_size = buffer_size
        self.loss_rate = loss_rate
        self._rng = random.Random(seed)
        self._request_id = 0
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        disable_udp_connreset(self._sock)
        self._sock.bind(("", 0))     # porta efêmera: junto ao endereço identifica o remetente

    # ------------------------------------------------------------------
    def _next_request_id(self) -> int:
        """Gera o próximo requestId de uma sequência crescente; volta a 0 após 2^32-1."""
        self._request_id = (self._request_id + 1) & MAX_REQUEST_ID
        return self._request_id

    def _send(self, data: bytes, addr):
        """Envia um datagrama (pode descartá-lo se loss_rate > 0, simulando perda)."""
        if self.loss_rate and self._rng.random() < self.loss_rate:
            return
        self._sock.sendto(data, addr)

    # ------------------------------------------------------------------
    def do_operation(self, remote_ref: RemoteRef, operation_id: int,
                     arguments: bytes = b"") -> bytes:
        """Invoca a operação `operation_id` no servidor `remote_ref`.

        Como funciona:
          1. gera um requestId novo e monta a mensagem de requisição;
          2. envia o datagrama ao servidor;
          3. bloqueia em receive até `timeout`; se chegar um Reply com o MESMO requestId,
             devolve seus argumentos (respostas antigas/atrasadas, com outro id, são descartadas);
          4. se o tempo esgotar, retransmite a requisição (mesmo requestId, para o servidor
             poder filtrar duplicatas) até `max_retries` vezes;
          5. esgotadas as tentativas, levanta RequestTimeout.
        No protocolo "R" retorna b"" logo após o envio; no "RRA" envia um ACK após a resposta.
        """
        rid = self._next_request_id()
        mtype = ONE_WAY if self.protocol == "R" else REQUEST
        data = Message(mtype, rid, remote_ref, operation_id, arguments).marshal()
        if len(data) > self.buffer_size:
            raise ValueError(f"mensagem de {len(data)} bytes excede o buffer ({self.buffer_size})")

        if self.protocol == "R":
            self._send(data, remote_ref.address)
            return b""

        for _ in range(self.max_retries + 1):
            self._send(data, remote_ref.address)
            deadline = time.monotonic() + self.timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break                               # tempo limite -> retransmite
                self._sock.settimeout(remaining)
                try:
                    raw, _addr = self._sock.recvfrom(self.buffer_size)
                except socket.timeout:
                    break
                except ConnectionResetError:
                    continue                            # ICMP 'porta inacessível' (Windows): ignora
                try:
                    reply = Message.unmarshal(raw)
                except ValueError:
                    continue
                if reply.message_type != REPLY or reply.request_id != rid:
                    continue                            # resposta de chamada anterior: descarta
                if self.protocol == "RRA":
                    self._send(Message(ACK, rid, remote_ref, operation_id).marshal(),
                               remote_ref.address)
                if reply.operation_id == ERROR_OPERATION_ID:
                    raise RemoteError(reply.arguments.decode("utf-8", "replace"))
                return reply.arguments
        raise RequestTimeout(
            f"sem resposta de {remote_ref.host}:{remote_ref.port} "
            f"após {self.max_retries + 1} tentativas")

    def close(self):
        """Fecha o socket do cliente."""
        self._sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

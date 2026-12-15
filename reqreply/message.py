"""Estrutura e empacotamento (marshalling) das mensagens - Figura 5.4 do livro.

Formato (ordem de rede / big-endian):

    messageType      1 byte   (0=Request, 1=Reply, 2=Ack, 3=OneWay)
    requestId        4 bytes  (inteiro sem sinal)
    operationId      4 bytes
    remoteReference  2 bytes (tamanho do host) + host (UTF-8) + 2 bytes (porta) + 4 bytes (objectId)
    arguments        4 bytes (tamanho) + vetor de bytes
"""
import struct
from dataclasses import dataclass

REQUEST = 0     # requisição (protocolos RR e RRA)
REPLY = 1       # resposta
ACK = 2         # confirmação de resposta (protocolo RRA)
ONE_WAY = 3     # requisição sem resposta (protocolo R) - extensão para suportar o estilo "R"

MAX_REQUEST_ID = 2 ** 32 - 1        # ao atingir o máximo, requestId volta a zero
ERROR_OPERATION_ID = 0xFFFFFFFF     # operationId reservado: a resposta carrega uma mensagem de erro

_HEADER = struct.Struct("!BII")
_PORT_OBJ = struct.Struct("!HI")


@dataclass(frozen=True)
class RemoteRef:
    """Referência remota: identifica o servidor (endereço de Internet + porta)
    e, opcionalmente, um objeto dentro dele (object_id)."""
    host: str
    port: int
    object_id: int = 0

    @property
    def address(self):
        """Retorna a tupla (host, porta) usada pelos sockets."""
        return (self.host, self.port)


@dataclass
class Message:
    """Mensagem de requisição/resposta (campos da Figura 5.4)."""
    message_type: int
    request_id: int
    remote_ref: RemoteRef
    operation_id: int
    arguments: bytes = b""

    def marshal(self) -> bytes:
        """Converte a mensagem em um vetor de bytes pronto para envio."""
        host = self.remote_ref.host.encode("utf-8")
        return (_HEADER.pack(self.message_type, self.request_id, self.operation_id)
                + struct.pack("!H", len(host)) + host
                + _PORT_OBJ.pack(self.remote_ref.port, self.remote_ref.object_id)
                + struct.pack("!I", len(self.arguments)) + self.arguments)

    @staticmethod
    def unmarshal(data: bytes) -> "Message":
        """Reconstrói uma Message a partir de bytes. Levanta ValueError se malformada."""
        try:
            mtype, rid, op = _HEADER.unpack_from(data, 0)
            off = _HEADER.size
            (hlen,) = struct.unpack_from("!H", data, off); off += 2
            host = data[off:off + hlen].decode("utf-8"); off += hlen
            port, obj = _PORT_OBJ.unpack_from(data, off); off += _PORT_OBJ.size
            (alen,) = struct.unpack_from("!I", data, off); off += 4
            args = data[off:off + alen]
            if len(args) != alen:
                raise ValueError("argumentos truncados")
        except (struct.error, UnicodeDecodeError) as e:
            raise ValueError(f"mensagem malformada: {e}") from e
        return Message(mtype, rid, RemoteRef(host, port, obj), op, args)

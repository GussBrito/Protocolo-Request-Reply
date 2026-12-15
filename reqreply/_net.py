"""Utilidades de rede."""
import sys


def disable_udp_connreset(sock):
    """No Windows, um datagrama enviado a uma porta sem ninguém escutando faz o próximo
    recvfrom levantar ConnectionResetError (WSAECONNRESET, 10054). Isso desliga esse
    comportamento (SIO_UDP_CONNRESET) para que a falha seja tratada pelo protocolo
    (timeout + retransmissão). Em outros sistemas não faz nada."""
    if sys.platform == "win32":
        try:
            sock.ioctl(0x9800000C, False)   # SIO_UDP_CONNRESET
        except (OSError, AttributeError, ValueError):
            pass

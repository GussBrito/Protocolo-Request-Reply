# Protocolo Request-Reply sobre Sockets UDP

Implementação em **Python 3 (apenas biblioteca padrão)** do protocolo de requisição-resposta
descrito na **seção 5.2** de *Sistemas Distribuídos: Conceitos e Projeto* (Coulouris et al., cap. 5).
Usa diretamente `socket` com datagramas UDP, como no livro.

## O que foi implementado

| Conceito do livro (5.2) | Onde está |
|---|---|
| Primitivas `doOperation`, `getRequest`, `sendReply` (Fig. 5.3) | `Client.do_operation`, `Server.get_request`, `Server.send_reply` |
| Estrutura da mensagem: `messageType`, `requestId`, `remoteReference`, `operationId`, `arguments` (Fig. 5.4) | `reqreply/message.py` |
| Identificador de mensagem = `requestId` crescente + id do remetente (IP/porta); volta a 0 após 2³²−1 | `Client._next_request_id`; porta/IP vêm do datagrama recebido |
| Tempo limite (timeout) e retransmissão da requisição | `Client.do_operation` |
| Descarte de requisições duplicadas | `Server.get_request` |
| Histórico de respostas (retransmissão sem reexecutar) | `Server.history` |
| Semântica **no máximo uma vez** | combinação das três medidas acima |
| Protocolos **R**, **RR** e **RRA** (Fig. 5.5) | parâmetro `protocol` do `Client` |
| Modelo de falhas (omissão de mensagens) | simulado com `loss_rate` |

## Estrutura

```
reqreply/
  message.py   # Message, RemoteRef, marshal/unmarshal
  client.py    # Client (doOperation), RequestTimeout, RemoteError
  server.py    # Server (getRequest, sendReply, histórico), Request
examples/      # server_demo.py, client_demo.py
tests/         # test_protocol.py (unittest)
```

## Como funciona (visão geral)

```
Cliente                                   Servidor
doOperation ── Request(id=N) ───────────▶ getRequest
 (bloqueia)                                  executa o procedimento
             ◀──────────── Reply(id=N) ── sendReply   (resposta fica no histórico)
```

* Se a resposta não chega em `timeout`, o cliente **reenvia a mesma requisição (mesmo `requestId`)**.
* O servidor reconhece o `requestId` repetido do mesmo cliente e **não reexecuta**: reenvia a resposta guardada no histórico.
* Respostas com `requestId` diferente do atual (atrasadas de chamadas antigas) são descartadas pelo cliente.
* Após `max_retries` retransmissões sem resposta, o cliente levanta `RequestTimeout`.

### Formato da mensagem (big-endian)

| Campo | Tamanho | Descrição |
|---|---|---|
| `messageType` | 1 B | 0=Request, 1=Reply, 2=Ack, 3=OneWay |
| `requestId` | 4 B | inteiro sem sinal |
| `operationId` | 4 B | identifica a operação (`0xFFFFFFFF` = resposta de erro) |
| `remoteReference` | 2 B + host + 2 B + 4 B | tamanho do host, host UTF-8, porta, `objectId` |
| `arguments` | 4 B + dados | vetor de bytes (empacotamento dos argumentos é por conta da aplicação, como no livro) |

> Extensões além do livro: `ACK` (necessário ao protocolo RRA), `ONE_WAY` (protocolo R, em que o servidor não responde)
> e `operationId` reservado para respostas de erro.

## Documentação dos métodos

### `reqreply/message.py`
* **`RemoteRef(host, port, object_id=0)`** – referência remota (equivalente à classe `RemoteRef` do livro). `address` devolve `(host, port)`.
* **`Message.marshal()`** – converte a mensagem em `bytes` (cabeçalho fixo + campos de tamanho variável com prefixo de tamanho).
* **`Message.unmarshal(data)`** *(estático)* – faz o caminho inverso; levanta `ValueError` se a mensagem estiver truncada/malformada.

### `reqreply/client.py` – classe `Client(protocol="RR", timeout=1.0, max_retries=3, buffer_size=8192, loss_rate=0.0, seed=None)`
* **`do_operation(remote_ref, operation_id, arguments=b"") -> bytes`** – o `doOperation` do livro.
  1. gera novo `requestId`; 2. empacota e envia a requisição; 3. espera a resposta até `timeout`;
  4. se chegar `Reply` com o mesmo `requestId`, retorna os argumentos (em `RRA`, antes envia o `ACK`);
  5. se expirar, reenvia (mesmo `requestId`); 6. esgotadas as tentativas → `RequestTimeout`.
  Se o servidor respondeu com erro → `RemoteError`. No protocolo `R` apenas envia e retorna `b""`.
* **`_next_request_id()`** – incrementa o contador de requisições com volta a zero em 2³²−1.
* **`_send(data, addr)`** – `sendto` com descarte aleatório opcional (simulação de perda de datagramas).
* **`close()`** – fecha o socket (também via `with Client(...) as c:`).

### `reqreply/server.py` – classe `Server(host="127.0.0.1", port=0, buffer_size=8192, history_ttl=60, loss_rate=0.0, seed=None)`
* **`register(operation_id, func)`** – associa um `operationId` a uma função `func(bytes) -> bytes` (procedimento de serviço).
* **`get_request(timeout=None) -> Request | None`** – o `getRequest` do livro. Lê datagramas e trata: `ACK` (apaga do histórico),
  duplicata com resposta pronta (reenvia do histórico), duplicata em execução (ignora), requisição antiga (descarta) e requisição nova
  (registra no histórico e devolve). Retorna `None` se o `timeout` expirar.
* **`send_reply(reply, client_host, client_port, request, error=False)`** – o `sendReply` do livro. Copia o `requestId` da requisição para
  a resposta, guarda a resposta no histórico e a envia ao cliente. (`request` foi adicionado à assinatura do livro porque o `requestId` precisa ser copiado.)
* **`handle_one(timeout=None)`** – `get_request` → escolhe o procedimento pelo `operationId` → executa → `send_reply`. Operação desconhecida ou exceção viram resposta de erro.
* **`serve_forever(stop_event=None, poll=0.2)`** – repete `handle_one` até `stop_event` ser sinalizado.
* **`_purge_history()`** – remove entradas mais antigas que `history_ttl` (o cliente não confirma a última resposta, então o histórico não pode crescer indefinidamente).
* **`_is_older(a, b)`** – compara `requestId`s com aritmética circular de 32 bits.
* **`close()`** – fecha o socket.

## Como testar

Requisito: Python 3.8+ (sem dependências externas).

### 1. Testes automatizados
```bash
python -m unittest discover -v
```
Cobrem: empacotamento, request/reply, erro remoto, timeout, **duplicata executada uma única vez**, protocolos R e RRA e um teste
com **40 % de perda de pacotes nos dois sentidos** que comprova a semântica *no máximo uma vez* (15 chamadas não idempotentes → exatamente 15 execuções).

### 2. Demonstração manual (dois terminais)
```bash
# Terminal 1
python -m examples.server_demo --port 9000

# Terminal 2
python -m examples.client_demo --port 9000                      # normal
python -m examples.client_demo --port 9000 --protocol RRA       # com confirmação
python -m examples.client_demo --port 9000 --loss 0.5           # perde 50% das requisições; observe as retransmissões
```
Saída esperada no cliente: `upper('ola mundo') = b'OLA MUNDO'`, `add(2,3) = b'5'` e o contador `1, 2, 3`
(mesmo com perdas, o contador do servidor nunca é incrementado duas vezes pela mesma chamada).

### 3. Uso como biblioteca
```python
from reqreply import Server, Client, RemoteRef

srv = Server("127.0.0.1", 9000)
srv.register(1, lambda args: args.upper())
# srv.serve_forever()  # em outro processo/thread

with Client("RR", timeout=0.5, max_retries=5) as c:
    print(c.do_operation(RemoteRef("127.0.0.1", 9000), 1, b"ola"))   # b'OLA'
```

## Limitações
* Mensagens limitadas ao tamanho do buffer (8 KB por padrão), como discutido no livro para UDP; para argumentos maiores seria preciso TCP ou fragmentação.
* Servidor single-thread (uma requisição por vez); o empacotamento dos argumentos é responsabilidade da aplicação.

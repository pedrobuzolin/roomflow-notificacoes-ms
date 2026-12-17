# notificacoes-ms

[![CI](https://github.com/pedrobuzolin/roomflow-notificacoes-ms/actions/workflows/ci.yml/badge.svg)](https://github.com/pedrobuzolin/roomflow-notificacoes-ms/actions/workflows/ci.yml)

Serviço consumidor de eventos do [Roomflow](https://github.com/pedrobuzolin/roomflow-microsservicos), um sistema de reserva de salas. Ele não expõe API: reage aos eventos publicados pelo reservas-ms.

- **Banco:** PostgreSQL `roomflow_notificacoes` (porta 5436 no host), gerenciado com Flyway
- **Stack:** Java 26, Spring Boot 4.1, Spring AMQP (RabbitMQ), Spring for Apache Kafka, Spring JDBC, Testcontainers

## Eventos consumidos

| Evento | Broker | Destino | Para quê | Consumidor |
|---|---|---|---|---|
| `ReservaCriada` | RabbitMQ | fila `notificacoes.reserva-criada` | Processamento imediato: notificar o usuário (e-mail ou agenda) | `NotificacaoConsumer` |
| `ReservaRegistrada` | Kafka | tópico `reservas.registradas` (3 partições, chave = id da sala) | Fluxo para análises e relatórios | `AnaliseConsumer` |

A separação é proposital: a **fila** entrega cada mensagem a um consumidor e a remove depois de processada (bom para tarefas que precisam acontecer uma vez). O **tópico** é um log que fica retido e pode ser relido por vários grupos de consumo (bom para análises).

### Contrato dos eventos (versão 1)

```json
{
  "eventId": "6f0c2d9e-3b0a-4a56-9f3a-0d2b8f6a1c11",
  "versao": 1,
  "ocorridoEm": "2030-01-10T12:00:00Z",
  "reservaId": 42,
  "salaId": 7,
  "usuarioId": 3,
  "dataInicio": "2030-01-10T09:00:00",
  "dataFim": "2030-01-10T10:00:00"
}
```

O `ReservaRegistrada` tem os mesmos campos e mais `statusReserva`. Regra de evolução: o produtor só **acrescenta** campos. Este serviço ignora campos que não conhece (`@JsonIgnoreProperties(ignoreUnknown = true)`), então uma versão nova do evento não o derruba.

## Idempotência

Os brokers entregam "pelo menos uma vez": o mesmo evento pode chegar duas vezes (reentrega, rebalanceamento do Kafka, republicação). Cada evento tem um `eventId`, e a tabela `eventos_processados` tem chave primária `(event_id, consumidor)`. O consumidor tenta inserir o `eventId` **na mesma transação** do seu efeito:

- Inseriu: é a primeira vez, então processa.
- Já existia: é duplicata, então registra em log e ignora.
- O efeito falhou: a transação desfaz tudo, inclusive o registro, e a reentrega processa de novo.

## Falhas

- **RabbitMQ:** a mensagem que falha **não volta** para a fila (`default-requeue-rejected=false`). Ela vai para a fila de mensagens mortas `notificacoes.reserva-criada.dlq`, onde pode ser inspecionada no painel do RabbitMQ. Sem isso, uma mensagem inválida seria reentregue para sempre.
- **Kafka:** o Spring Kafka tenta de novo algumas vezes e depois registra o erro e segue para a próxima mensagem. Não há fila de mensagens mortas para o Kafka neste projeto.

## Tabelas

| Tabela | Conteúdo |
|---|---|
| `eventos_processados` | `eventId` já tratados, por consumidor |
| `notificacoes` | Notificação "enviada" para cada reserva criada |
| `reservas_analitico` | Uma linha por reserva registrada, com sala, usuário e duração |

Consulta de exemplo (reservas e horas por sala):

```sql
SELECT sala_id, COUNT(*) AS reservas, ROUND(SUM(duracao_minutos) / 60.0, 1) AS horas
FROM reservas_analitico
GROUP BY sala_id
ORDER BY reservas DESC;
```

## Configuração

| Variável | Descrição | Padrão |
|---|---|---|
| `DB_HOST` | Host e porta do PostgreSQL (fora do Docker, ex.: `localhost:5436`) | — |
| `DB_USER`, `DB_PASSWORD` | Credenciais do banco | — |
| `RABBITMQ_HOST`, `RABBITMQ_PORT` | Endereço do RabbitMQ | `localhost`, `5672` |
| `RABBITMQ_USER`, `RABBITMQ_PASSWORD` | Credenciais do RabbitMQ (apenas desenvolvimento) | `roomflow`, `roomflow` |
| `KAFKA_BOOTSTRAP_SERVERS` | Endereço do Kafka | `localhost:29092` |

## Como rodar

Pelo repositório central, que sobe tudo junto (veja o README de lá). Para rodar este serviço pela IDE, suba só o que ele precisa:

```bash
docker compose up -d rabbitmq kafka db-notificacoes
```

E rode a aplicação com `DB_HOST=localhost:5436` na configuração de execução (mais `DB_USER` e `DB_PASSWORD`).

## Testes

```bash
./mvnw verify    # 6 testes de integração (precisa do Docker aberto)
```

O CI no GitHub Actions roda `mvn verify` a cada push, com os testes unitários e os de integração.

Este serviço só tem testes de integração, porque o que importa nele é o comportamento com os brokers e o banco. O `NotificacoesMensageriaIT` sobe PostgreSQL, RabbitMQ e Kafka com Testcontainers e prova:

- cada evento grava o seu efeito (a notificação e a linha analítica);
- a entrega duplicada é ignorada pelo `eventId`, no RabbitMQ e no Kafka;
- a mensagem inválida vai para a fila de mensagens mortas (DLQ);
- se o efeito falha, o registro de idempotência é desfeito junto, e a reentrega é processada.

Para saber que a duplicata já foi tratada, o teste envia um evento "sentinela" depois dela. Os brokers entregam em ordem e o consumidor processa um por vez, então quando a sentinela aparece a duplicata já passou. A configuração dos testes fica em `src/test/resources/application-integration.properties`.

## Limitações

- O envio da notificação é simulado (log e registro no banco). Um envio real de e-mail exigiria um provedor.
- A publicação no reservas-ms é "melhor esforço": se o broker estiver fora do ar na hora, o evento é perdido. A solução completa é o padrão *Transactional Outbox*.

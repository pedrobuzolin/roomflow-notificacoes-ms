package br.com.roomflow.notificacoes_ms;

import br.com.roomflow.notificacoes_ms.config.RabbitConfig;
import br.com.roomflow.notificacoes_ms.event.ReservaCriadaEvent;
import br.com.roomflow.notificacoes_ms.service.NotificacaoService;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("integration")
@DirtiesContext
class NotificacoesMensageriaIT {
    private static final String TOPICO = "reservas.registradas";

    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17");

    @Container
    @ServiceConnection
    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:4-management");

    @Container
    @ServiceConnection
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @TestConfiguration(proxyBeanMethods = false)
    static class TopicosDeTeste {
        @Bean
        NewTopic topicoReservasRegistradas() {
            return TopicBuilder.name(TOPICO).partitions(3).replicas(1).build();
        }
    }

    @Autowired
    private RabbitTemplate rabbitTemplate;
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private JdbcClient jdbc;
    @Autowired
    private NotificacaoService notificacaoService;

    @DisplayName("Então deve executar com sucesso")
    @Nested
    class Sucesso {
        @DisplayName("Dado um ReservaCriada no RabbitMQ, então a notificação é registrada")
        @Test
        void rabbitRegistraNotificacao() {
            UUID eventId = UUID.randomUUID();

            enviarReservaCriada(eventId, 5L);

            aguardarLinhas("notificacoes", eventId, 1);
            String mensagem = jdbc.sql("SELECT mensagem FROM notificacoes WHERE event_id = :id")
                    .param("id", eventId).query(String.class).single();
            assertEquals("Reserva 5 confirmada: sala 1, de 10/01/2030 09:00 até 10/01/2030 10:30", mensagem);
        }
        @DisplayName("Dado um ReservaRegistrada no Kafka, então a linha analítica é gravada com a duração em minutos")
        @Test
        void kafkaGravaLinhaAnalitica() throws Exception {
            UUID eventId = UUID.randomUUID();

            enviarReservaRegistrada(eventId, 20L);

            aguardarLinhas("reservas_analitico", eventId, 1);
            Integer duracao = jdbc.sql("SELECT duracao_minutos FROM reservas_analitico WHERE event_id = :id")
                    .param("id", eventId).query(Integer.class).single();
            assertEquals(90, duracao);
        }
    }

    @DisplayName("Então deve tratar falhas e entregas repetidas")
    @Nested
    class Falha {
        @DisplayName("Dado o mesmo ReservaCriada entregue duas vezes, então a notificação é registrada uma vez só")
        @Test
        void rabbitIgnoraDuplicata() {
            UUID duplicado = UUID.randomUUID();
            UUID sentinela = UUID.randomUUID();

            enviarReservaCriada(duplicado, 6L);
            enviarReservaCriada(duplicado, 6L);
            enviarReservaCriada(sentinela, 7L);

            aguardarLinhas("notificacoes", sentinela, 1);
            assertEquals(1L, contar("notificacoes", duplicado));
            assertEquals(1L, contarControle(duplicado, "notificacao"));
        }
        @DisplayName("Dado o mesmo ReservaRegistrada entregue duas vezes, então a linha analítica é gravada uma vez só")
        @Test
        void kafkaIgnoraDuplicata() throws Exception {
            UUID duplicado = UUID.randomUUID();
            UUID sentinela = UUID.randomUUID();

            enviarReservaRegistrada(duplicado, 21L);
            enviarReservaRegistrada(duplicado, 21L);
            enviarReservaRegistrada(sentinela, 22L);

            aguardarLinhas("reservas_analitico", sentinela, 1);
            assertEquals(1L, contar("reservas_analitico", duplicado));
            assertEquals(1L, contarControle(duplicado, "analise"));
        }
        @DisplayName("Dado uma mensagem inválida no RabbitMQ, então ela vai para a fila de mensagens mortas (DLQ)")
        @Test
        void rabbitMensagemInvalidaVaiParaDlq() {
            rabbitTemplate.convertAndSend(RabbitConfig.EXCHANGE_RESERVAS, RabbitConfig.ROUTING_KEY_CRIADA, "isto nao e json");

            Message naDlq = rabbitTemplate.receive(RabbitConfig.FILA_NOTIFICACOES_DLQ, 15_000);

            assertNotNull(naDlq, "A mensagem inválida não chegou à DLQ em 15 segundos");
            assertEquals("isto nao e json", new String(naDlq.getBody(), StandardCharsets.UTF_8));
        }
        @DisplayName("Dado uma falha ao gravar o efeito, então o registro de idempotência é desfeito e a reentrega processa de novo")
        @Test
        void falhaDesfazOControleDeIdempotencia() {
            UUID eventId = UUID.randomUUID();
            ReservaCriadaEvent quebrado = new ReservaCriadaEvent(eventId, 1, Instant.now(), 30L, 1L, 3L, null, null);

            assertThrows(NullPointerException.class, () -> notificacaoService.notificar(quebrado));
            assertEquals(0L, contarControle(eventId, "notificacao"), "o eventId não pode ficar registrado se o efeito falhou");
            assertEquals(0L, contar("notificacoes", eventId));

            ReservaCriadaEvent valido = new ReservaCriadaEvent(eventId, 1, Instant.now(), 30L, 1L, 3L,
                    LocalDateTime.of(2030, 1, 10, 9, 0), LocalDateTime.of(2030, 1, 10, 10, 30));
            notificacaoService.notificar(valido);

            assertEquals(1L, contar("notificacoes", eventId));
            assertEquals(1L, contarControle(eventId, "notificacao"));
        }
    }

    private void enviarReservaCriada(UUID eventId, long reservaId) {
        String json = """
                {"eventId":"%s","versao":1,"ocorridoEm":"2030-01-10T08:00:00Z","reservaId":%d,"salaId":1,"usuarioId":3,\
                "dataInicio":"2030-01-10T09:00:00","dataFim":"2030-01-10T10:30:00"}"""
                .formatted(eventId, reservaId);
        rabbitTemplate.convertAndSend(RabbitConfig.EXCHANGE_RESERVAS, RabbitConfig.ROUTING_KEY_CRIADA, json);
    }

    private void enviarReservaRegistrada(UUID eventId, long reservaId) throws Exception {
        String json = """
                {"eventId":"%s","versao":1,"ocorridoEm":"2030-01-10T08:00:00Z","reservaId":%d,"salaId":1,"usuarioId":3,\
                "dataInicio":"2030-01-10T09:00:00","dataFim":"2030-01-10T10:30:00","statusReserva":"ATIVA"}"""
                .formatted(eventId, reservaId);
        kafkaTemplate.send(TOPICO, "1", json).get(10, TimeUnit.SECONDS);
    }

    private void aguardarLinhas(String tabela, UUID eventId, long esperado) {
        await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertTrue(contar(tabela, eventId) >= esperado,
                        "esperava " + esperado + " linha(s) em " + tabela + " para o evento " + eventId));
    }

    private long contar(String tabela, UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM " + tabela + " WHERE event_id = :id")
                .param("id", eventId).query(Long.class).single();
    }

    private long contarControle(UUID eventId, String consumidor) {
        return jdbc.sql("SELECT count(*) FROM eventos_processados WHERE event_id = :id AND consumidor = :consumidor")
                .param("id", eventId).param("consumidor", consumidor).query(Long.class).single();
    }
}


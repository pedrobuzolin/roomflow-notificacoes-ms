package br.com.roomflow.notificacoes_ms.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitConfig {
    public static final String EXCHANGE_RESERVAS = "reservas.eventos";
    public static final String EXCHANGE_DLX = "reservas.eventos.dlx";
    public static final String ROUTING_KEY_CRIADA = "reserva.criada";
    public static final String FILA_NOTIFICACOES = "notificacoes.reserva-criada";
    public static final String FILA_NOTIFICACOES_DLQ = "notificacoes.reserva-criada.dlq";

    @Bean
    public TopicExchange reservasExchange() {
        return new TopicExchange(EXCHANGE_RESERVAS, true, false);
    }

    @Bean
    public DirectExchange reservasDlx() {
        return new DirectExchange(EXCHANGE_DLX, true, false);
    }

    @Bean
    public Queue filaNotificacoes() {
        return QueueBuilder.durable(FILA_NOTIFICACOES)
                .deadLetterExchange(EXCHANGE_DLX)
                .deadLetterRoutingKey(FILA_NOTIFICACOES_DLQ)
                .build();
    }

    @Bean
    public Queue filaNotificacoesDlq() {
        return QueueBuilder.durable(FILA_NOTIFICACOES_DLQ).build();
    }

    @Bean
    public Binding bindingNotificacoes() {
        return BindingBuilder.bind(filaNotificacoes()).to(reservasExchange()).with(ROUTING_KEY_CRIADA);
    }

    @Bean
    public Binding bindingDlq() {
        return BindingBuilder.bind(filaNotificacoesDlq()).to(reservasDlx()).with(FILA_NOTIFICACOES_DLQ);
    }
}

package br.com.roomflow.notificacoes_ms.consumer;

import br.com.roomflow.notificacoes_ms.config.RabbitConfig;
import br.com.roomflow.notificacoes_ms.event.ReservaCriadaEvent;
import br.com.roomflow.notificacoes_ms.service.NotificacaoService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificacaoConsumer {
    private final ObjectMapper mapper;
    private final NotificacaoService service;

    @RabbitListener(queues = RabbitConfig.FILA_NOTIFICACOES)
    public void receber(String payload) {
        log.info("[NOTIFICACAO] Mensagem recebida do RabbitMQ: {}", payload);
        ReservaCriadaEvent evento = mapper.readValue(payload, ReservaCriadaEvent.class);
        service.notificar(evento);
    }
}

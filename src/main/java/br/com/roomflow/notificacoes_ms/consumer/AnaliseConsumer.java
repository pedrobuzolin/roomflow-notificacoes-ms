package br.com.roomflow.notificacoes_ms.consumer;

import br.com.roomflow.notificacoes_ms.event.ReservaRegistradaEvent;
import br.com.roomflow.notificacoes_ms.service.AnaliseService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class AnaliseConsumer {
    private final ObjectMapper mapper;
    private final AnaliseService service;

    @KafkaListener(topics = "reservas.registradas")
    public void receber(String payload) {
        log.info("[ANALISE] Mensagem recebida do Kafka: {}", payload);
        ReservaRegistradaEvent evento = mapper.readValue(payload, ReservaRegistradaEvent.class);
        service.registrar(evento);
    }
}

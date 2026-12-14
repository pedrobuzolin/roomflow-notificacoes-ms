package br.com.roomflow.notificacoes_ms.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ReservaRegistradaEvent(
        UUID eventId,
        int versao,
        Instant ocorridoEm,
        Long reservaId,
        Long salaId,
        Long usuarioId,
        LocalDateTime dataInicio,
        LocalDateTime dataFim,
        String statusReserva) {
}

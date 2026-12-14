package br.com.roomflow.notificacoes_ms.service;

import br.com.roomflow.notificacoes_ms.event.ReservaRegistradaEvent;
import br.com.roomflow.notificacoes_ms.idempotencia.EventosProcessados;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;

@Slf4j
@Service
@RequiredArgsConstructor
public class AnaliseService {
    private static final String CONSUMIDOR = "analise";

    private final EventosProcessados eventosProcessados;
    private final JdbcClient jdbc;

    @Transactional
    public void registrar(ReservaRegistradaEvent evento) {
        if (!eventosProcessados.registrar(evento.eventId(), CONSUMIDOR)) {
            log.info("[ANALISE] Evento {} já processado, ignorando a duplicata", evento.eventId());
            return;
        }

        long duracaoMinutos = Duration.between(evento.dataInicio(), evento.dataFim()).toMinutes();

        jdbc.sql("""
                        INSERT INTO reservas_analitico
                            (event_id, reserva_id, sala_id, usuario_id, data_inicio, data_fim, duracao_minutos, status_reserva)
                        VALUES
                            (:eventId, :reservaId, :salaId, :usuarioId, :dataInicio, :dataFim, :duracao, :status)
                        """)
                .param("eventId", evento.eventId())
                .param("reservaId", evento.reservaId())
                .param("salaId", evento.salaId())
                .param("usuarioId", evento.usuarioId())
                .param("dataInicio", evento.dataInicio())
                .param("dataFim", evento.dataFim())
                .param("duracao", (int) duracaoMinutos)
                .param("status", evento.statusReserva())
                .update();

        log.info("[ANALISE] Reserva {} registrada: sala {}, {} minutos", evento.reservaId(), evento.salaId(), duracaoMinutos);
    }
}


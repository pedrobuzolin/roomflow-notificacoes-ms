package br.com.roomflow.notificacoes_ms.service;

import br.com.roomflow.notificacoes_ms.event.ReservaCriadaEvent;
import br.com.roomflow.notificacoes_ms.idempotencia.EventosProcessados;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.format.DateTimeFormatter;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificacaoService {
    private static final String CONSUMIDOR = "notificacao";
    private static final DateTimeFormatter FORMATO = DateTimeFormatter.ofPattern("dd/MM/yyyy HH:mm");

    private final EventosProcessados eventosProcessados;
    private final JdbcClient jdbc;

    @Transactional
    public void notificar(ReservaCriadaEvent evento) {
        if (!eventosProcessados.registrar(evento.eventId(), CONSUMIDOR)) {
            log.info("[NOTIFICACAO] Evento {} já processado, ignorando a duplicata", evento.eventId());
            return;
        }

        String mensagem = "Reserva %d confirmada: sala %d, de %s até %s".formatted(
                evento.reservaId(),
                evento.salaId(),
                evento.dataInicio().format(FORMATO),
                evento.dataFim().format(FORMATO));

        jdbc.sql("""
                        INSERT INTO notificacoes (event_id, reserva_id, usuario_id, mensagem)
                        VALUES (:eventId, :reservaId, :usuarioId, :mensagem)
                        """)
                .param("eventId", evento.eventId())
                .param("reservaId", evento.reservaId())
                .param("usuarioId", evento.usuarioId())
                .param("mensagem", mensagem)
                .update();

        // Aqui entraria o envio real (e-mail, agenda). Para o projeto, o "envio" é o log e o registro no banco.
        log.info("[NOTIFICACAO] Para o usuário {}: {}", evento.usuarioId(), mensagem);
    }
}
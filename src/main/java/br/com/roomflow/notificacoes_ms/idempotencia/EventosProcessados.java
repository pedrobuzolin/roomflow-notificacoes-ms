package br.com.roomflow.notificacoes_ms.idempotencia;

import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
@RequiredArgsConstructor
public class EventosProcessados {
    private final JdbcClient jdbc;

    public boolean registrar(UUID eventId, String consumidor) {
        int linhas = jdbc.sql("""
                        INSERT INTO eventos_processados (event_id, consumidor)
                        VALUES (:eventId, :consumidor)
                        ON CONFLICT DO NOTHING
                        """)
                .param("eventId", eventId)
                .param("consumidor", consumidor)
                .update();
        return linhas == 1;
    }
}

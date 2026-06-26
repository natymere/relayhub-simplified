package com.relayhub.destination;

import com.relayhub.shared.BadRequestException;
import com.relayhub.shared.SqlTimestamps;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.core.Handle;
import org.jdbi.v3.core.mapper.RowMapper;
import org.jdbi.v3.core.statement.StatementContext;
import org.springframework.stereotype.Repository;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

@Repository
public class DestinationRepository {
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };

    private final Jdbi jdbi;
    private final ObjectMapper objectMapper;
    private final DestinationMapper mapper;

    public DestinationRepository(Jdbi jdbi, ObjectMapper objectMapper) {
        this.jdbi = jdbi;
        this.objectMapper = objectMapper;
        this.mapper = new DestinationMapper(objectMapper);
    }

    public DestinationRecord create(DestinationRecord destination) {
        return jdbi.withHandle(handle -> create(handle, destination));
    }

    public DestinationRecord create(Handle handle, DestinationRecord destination) {
        String eventTypesJson = toJson(destination.eventTypes());
        return handle.createQuery("""
                INSERT INTO destinations (
                    destination_id,
                    name,
                    mock_path,
                    url,
                    event_types,
                    secret_ref,
                    secret_version,
                    signing_version,
                    enabled,
                    created_at,
                    updated_at
                )
                VALUES (
                    :destinationId,
                    :name,
                    :mockPath,
                    :url,
                    CAST(:eventTypesJson AS jsonb),
                    :secretRef,
                    :secretVersion,
                    :signingVersion,
                    :enabled,
                    :createdAt,
                    :updatedAt
                )
                RETURNING *
                """)
            .bind("destinationId", destination.destinationId())
            .bind("name", destination.name())
            .bind("mockPath", destination.mockPath())
            .bind("url", destination.url())
            .bind("eventTypesJson", eventTypesJson)
            .bind("secretRef", destination.secretRef())
            .bind("secretVersion", destination.secretVersion())
            .bind("signingVersion", destination.signingVersion())
            .bind("enabled", destination.enabled())
            .bind("createdAt", destination.createdAt())
            .bind("updatedAt", destination.updatedAt())
            .map(mapper)
            .one();
    }

    public List<DestinationRecord> findEnabledForEventType(Handle handle, String eventType) {
        return handle.createQuery("""
                SELECT *
                FROM destinations
                WHERE enabled = true
                  AND jsonb_exists(event_types, :eventType)
                ORDER BY created_at, destination_id
                """)
            .bind("eventType", eventType)
            .map(mapper)
            .list();
    }

    private String toJson(List<String> eventTypes) {
        try {
            return objectMapper.writeValueAsString(eventTypes);
        } catch (JacksonException exception) {
            throw new BadRequestException("event types could not be stored");
        }
    }

    private static final class DestinationMapper implements RowMapper<DestinationRecord> {
        private final ObjectMapper objectMapper;

        private DestinationMapper(ObjectMapper objectMapper) {
            this.objectMapper = objectMapper;
        }

        @Override
        public DestinationRecord map(ResultSet rs, StatementContext ctx) throws SQLException {
            return new DestinationRecord(
                rs.getObject("destination_id", UUID.class),
                rs.getString("name"),
                rs.getString("mock_path"),
                rs.getString("url"),
                eventTypes(rs.getString("event_types")),
                rs.getString("secret_ref"),
                rs.getString("secret_version"),
                rs.getString("signing_version"),
                rs.getBoolean("enabled"),
                SqlTimestamps.instant(rs, "created_at"),
                SqlTimestamps.instant(rs, "updated_at")
            );
        }

        private List<String> eventTypes(String json) {
            try {
                return objectMapper.readValue(json, STRING_LIST);
            } catch (JacksonException exception) {
                throw new IllegalStateException("stored event types are not valid JSON", exception);
            }
        }
    }
}

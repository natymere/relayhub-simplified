package com.relayhub.config;

import javax.sql.DataSource;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.postgres.PostgresPlugin;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
class JdbiConfiguration {
    @Bean
    Jdbi jdbi(DataSource dataSource) {
        return Jdbi.create(dataSource)
            .installPlugin(new PostgresPlugin());
    }
}

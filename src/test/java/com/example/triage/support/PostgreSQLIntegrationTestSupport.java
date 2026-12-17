
package com.example.triage.support;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.testcontainers.postgresql.PostgreSQLContainer;
import javax.sql.DataSource;
import java.sql.SQLException;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest
@ActiveProfiles("test")
public abstract class PostgreSQLIntegrationTestSupport {

        protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16")
                        .withDatabaseName("triage_test")
                        .withUsername("triage_test")
                        .withPassword("triage_test");

        static {
                POSTGRES.start();
        }

        @DynamicPropertySource
        static void configureDatabase(
                        DynamicPropertyRegistry registry) {

                registry.add(
                                "spring.datasource.url",
                                POSTGRES::getJdbcUrl);

                registry.add(
                                "spring.datasource.username",
                                POSTGRES::getUsername);

                registry.add(
                                "spring.datasource.password",
                                POSTGRES::getPassword);
        }

        public static void verifyIsolatedDatabase(
                        DataSource dataSource) {

                if (!POSTGRES.isRunning()) {

                        throw new IllegalStateException(
                                        "PostgreSQL test container is not running");
                }

                try (var connection = dataSource.getConnection()) {

                        String actualUrl = connection.getMetaData().getURL();

                        String expectedUrl = POSTGRES.getJdbcUrl();

                        if (!expectedUrl.equals(actualUrl)) {

                                throw new IllegalStateException(
                                                "Database isolation verification failed: "
                                                                + "unexpected JDBC URL");
                        }

                } catch (SQLException exception) {

                        throw new IllegalStateException(
                                        "Unable to verify test database",
                                        exception);
                }

                String databaseName = new JdbcTemplate(dataSource)
                                .queryForObject(
                                                "SELECT current_database()",
                                                String.class);

                if (!"triage_test".equals(databaseName)) {

                        throw new IllegalStateException(
                                        "Database isolation verification failed: "
                                                        + "unexpected database name");
                }
        }
}

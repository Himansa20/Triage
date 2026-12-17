
package com.example.triage.support;

import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

import java.sql.Connection;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

class PostgreSQLContainerSmokeTest
        extends PostgreSQLIntegrationTestSupport {

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void shouldConnectToIsolatedPostgreSQLContainer()
            throws SQLException {

        assertThat(POSTGRES.isRunning())
                .isTrue();

        try (Connection connection = dataSource.getConnection()) {

            assertThat(
                    connection.getMetaData().getURL())
                    .isEqualTo(POSTGRES.getJdbcUrl());

            assertThat(
                    connection.getMetaData()
                            .getDatabaseProductName())
                    .isEqualTo("PostgreSQL");
        }

        String databaseName = jdbcTemplate.queryForObject(
                "SELECT current_database()",
                String.class);

        assertThat(databaseName)
                .isEqualTo("triage_test");

        String serverVersion = jdbcTemplate.queryForObject(
                "SHOW server_version",
                String.class);

        assertThat(serverVersion)
                .startsWith("16.");

        System.out.println(
                "Integration test database: "
                        + databaseName);

        System.out.println(
                "PostgreSQL version: "
                        + serverVersion);
    }

    @Test
    void shouldCreateRequiredDatabaseTables() {

        assertTableExists("users");

        assertTableExists("agent_profiles");

        assertTableExists("agent_expertise_categories");

        assertTableExists("tickets");

        assertTableExists("ticket_assignment_history");
    }

    private void assertTableExists(String tableName) {

        Boolean exists = jdbcTemplate.queryForObject(
                """
                        SELECT EXISTS (
                            SELECT 1
                            FROM information_schema.tables
                            WHERE table_schema = 'public'
                              AND table_name = ?
                        )
                        """,
                Boolean.class,
                tableName);

        assertThat(exists)
                .as("Required table: %s", tableName)
                .isTrue();
    }
}

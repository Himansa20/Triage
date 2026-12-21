
package com.example.triage;

import com.example.triage.support.PostgreSQLIntegrationTestSupport;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import javax.sql.DataSource;

class TriageApplicationTests
		extends PostgreSQLIntegrationTestSupport {

	@Autowired
	private DataSource dataSource;

	@Test
	void contextLoads() {

		verifyIsolatedDatabase(dataSource);
	}
}

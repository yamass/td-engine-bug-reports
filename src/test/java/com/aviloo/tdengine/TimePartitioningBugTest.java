package com.aviloo.tdengine;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.sql.*;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Testcontainers
public class TimePartitioningBugTest {

	@Container
	static GenericContainer<?> tdengine = new GenericContainer<>("tdengine/tdengine:3.3.6.13")
			.withExposedPorts(6030, 6041)
			.withEnv("TZ", "UTC");

	static HikariDataSource dataSource;

	@BeforeAll
	static void setup() throws SQLException {
		String host = tdengine.getHost();
		int port = tdengine.getMappedPort(6041);
		String url = "jdbc:TAOS-WS://" + host + ":" + port + "/?user=root&password=taosdata";

		try (Connection conn = DriverManager.getConnection(url);
		     Statement stmt = conn.createStatement()) {
			stmt.execute("CREATE DATABASE IF NOT EXISTS signaldb PRECISION 'us' KEEP 36500");
		}

		HikariConfig hikariConfig = new HikariConfig();
		hikariConfig.setJdbcUrl("jdbc:TAOS-WS://" + tdengine.getHost() + ":" + tdengine.getMappedPort(6041) + "/" + "signaldb?timezone=UTC");
		hikariConfig.setUsername("root");
		hikariConfig.setPassword("taosdata");
		dataSource = new HikariDataSource(hikariConfig);
	}

	@Test
	void testWithoutLast() throws Exception {
		createTable();
		insertData();

		try (Connection connection = dataSource.getConnection();
		     PreparedStatement preparedStatement = connection.prepareStatement(
				     "SELECT _WSTART, AVG(val), SUM(val) FROM my_table INTERVAL(1h)");
		     ResultSet rs = preparedStatement.executeQuery()) {
			rs.next();
			assertEquals(0L, rs.getLong(1));
			assertEquals(179.95d, rs.getDouble(2), 1e-7);
			assertEquals(647820.0d, (double) rs.getLong(3));
		}
	}

	@Test
	void testWithLast() throws Exception {
		createTable();
		insertData();

		try (Connection connection = dataSource.getConnection();
		     PreparedStatement preparedStatement = connection.prepareStatement(
				     "SELECT _WSTART, AVG(val), SUM(val), LAST(val) FROM my_table INTERVAL(1h)");
		     ResultSet rs = preparedStatement.executeQuery()) {
			rs.next();
			assertEquals(0L, rs.getLong(1));
			assertEquals(179.95d, rs.getDouble(2), 1e-7);
			assertEquals(647820.0d, (double) rs.getLong(3)); // FAILS!
		}
	}

	private void createTable() throws SQLException {
		try (Connection connection = dataSource.getConnection();
		     Statement statement = connection.createStatement()) {
			connection.setAutoCommit(false);
			statement.execute("CREATE TABLE IF NOT EXISTS my_table (ts TIMESTAMP, val DOUBLE)");
			connection.commit();
		}
	}

	private void insertData() throws SQLException {
		try (Connection connection = dataSource.getConnection();
		     PreparedStatement preparedStatement = connection.prepareStatement("INSERT INTO my_table (ts, val) VALUES (?,?)")) {

			long timestamp = 0;
			BigDecimal value = new BigDecimal("0.0");
			BigDecimal valueIncrement = new BigDecimal("0.1");
			for (int i = 0; i < 10_000; i++) {
				preparedStatement.setLong(1, timestamp);
				preparedStatement.setDouble(2, value.doubleValue());
				preparedStatement.addBatch();

				timestamp = timestamp + 1_000_000;
				value = value.add(valueIncrement);
			}

			preparedStatement.executeBatch();
		}
	}
}

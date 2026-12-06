package com.exchange.persistence;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;

import javax.sql.DataSource;

/**
 * Connection pool and schema migrations.
 *
 * <p>Why a pool: opening a MySQL connection costs a TCP handshake, authentication and session setup
 * (milliseconds). HikariCP keeps a fixed set open and lends them out. The pool size is deliberately small:
 * more connections than the database has cores mostly adds lock and context-switch contention.
 *
 * <p>Why plain JDBC instead of an ORM: every statement here is hand-written and visible, so isolation,
 * locking order and batching are explicit (and explainable in an interview).
 */
public final class Database implements AutoCloseable {

    public record Config(String jdbcUrl, String user, String password, int poolSize) {
        /** Reads EXCHANGE_DB_URL / EXCHANGE_DB_USER / EXCHANGE_DB_PASSWORD, with local defaults. */
        public static Config fromEnv(String defaultDb) {
            String url = System.getenv().getOrDefault("EXCHANGE_DB_URL",
                    "jdbc:mysql://localhost:3306/" + defaultDb);
            return new Config(url,
                    System.getenv().getOrDefault("EXCHANGE_DB_USER", "exchange"),
                    System.getenv().getOrDefault("EXCHANGE_DB_PASSWORD", "exchange"),
                    Integer.parseInt(System.getenv().getOrDefault("EXCHANGE_DB_POOL", "8")));
        }
    }

    private final HikariDataSource dataSource;

    public Database(Config config) {
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(config.jdbcUrl());
        hc.setUsername(config.user());
        hc.setPassword(config.password());
        hc.setMaximumPoolSize(config.poolSize());
        hc.setPoolName("exchange-db");
        // MySQL Connector/J: turn JDBC batches into multi-row INSERTs (one round trip instead of N)
        hc.addDataSourceProperty("rewriteBatchedStatements", "true");
        hc.addDataSourceProperty("cachePrepStmts", "true");
        hc.addDataSourceProperty("prepStmtCacheSize", "250");
        hc.addDataSourceProperty("useServerPrepStmts", "false");
        hc.addDataSourceProperty("allowPublicKeyRetrieval", "true");
        hc.addDataSourceProperty("useSSL", "false");
        hc.addDataSourceProperty("connectionTimeZone", "UTC");
        this.dataSource = new HikariDataSource(hc);
    }

    public DataSource dataSource() {
        return dataSource;
    }

    public void migrate() {
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration").load().migrate();
    }

    /** Drop everything and migrate again. Tests only. */
    public void resetForTests() {
        Flyway fw = Flyway.configure().dataSource(dataSource).locations("classpath:db/migration")
                .cleanDisabled(false).load();
        fw.clean();
        fw.migrate();
    }

    @Override
    public void close() {
        dataSource.close();
    }
}

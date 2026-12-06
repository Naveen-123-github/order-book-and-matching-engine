package com.exchange.persistence;

/** One shared pool for the MySQL tests, pointed at the exchange_test schema (override with EXCHANGE_DB_URL). */
final class TestDb {
    private static Database db;

    private TestDb() {
    }

    static synchronized Database get() {
        if (db == null) {
            db = new Database(Database.Config.fromEnv("exchange_test"));
        }
        return db;
    }
}

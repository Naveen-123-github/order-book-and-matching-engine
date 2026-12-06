package com.exchange.persistence;

import com.exchange.core.book.SymbolConfig;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Static data: instruments, assets and client accounts. */
public final class ReferenceData {
    private final DataSource ds;

    public ReferenceData(DataSource ds) {
        this.ds = ds;
    }

    public void upsertInstruments(List<SymbolConfig> symbols) throws SQLException {
        Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
            try (PreparedStatement ins = c.prepareStatement("""
                    INSERT INTO instruments (symbol_id, symbol, min_price_paise, max_price_paise) VALUES (?, ?, ?, ?)
                    ON DUPLICATE KEY UPDATE symbol = VALUES(symbol), min_price_paise = VALUES(min_price_paise),
                                            max_price_paise = VALUES(max_price_paise)""");
                 PreparedStatement asset = c.prepareStatement(
                         "INSERT IGNORE INTO assets (asset_code, symbol_id) VALUES (?, ?)")) {
                for (SymbolConfig s : symbols) {
                    ins.setInt(1, s.symbolId());
                    ins.setString(2, s.symbol());
                    ins.setLong(3, s.minPrice());
                    ins.setLong(4, s.maxPrice());
                    ins.addBatch();
                    asset.setString(1, s.symbol());
                    asset.setInt(2, s.symbolId());
                    asset.addBatch();
                }
                ins.executeBatch();
                asset.executeBatch();
            }
            return null;
        });
    }

    /** Create accounts 1..count (idempotent). */
    public void ensureAccounts(int count) throws SQLException {
        Jdbc.inTransaction(ds, Connection.TRANSACTION_READ_COMMITTED, c -> {
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT IGNORE INTO accounts (account_id, account_name) VALUES (?, ?)")) {
                for (int i = 1; i <= count; i++) {
                    ps.setLong(1, i);
                    ps.setString(2, "client-" + i);
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            return null;
        });
    }

    public Set<Long> accountIds() throws SQLException {
        Set<Long> ids = new HashSet<>();
        try (Connection c = ds.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT account_id FROM accounts WHERE account_id > 0");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) ids.add(rs.getLong(1));
        }
        return ids;
    }
}

package com.exchange.persistence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Read side used by the REST API. Every query here is backed by an index designed for it; see
 * {@code demo/IndexingDemo} and docs/phase-4 for the plans with and without those indexes.
 */
public final class QueryService {
    public static final String OPEN_ORDERS = """
            SELECT order_id, symbol_id, side, limit_price_paise, original_quantity, open_quantity, status
            FROM orders %s
            WHERE account_id = ? AND status IN ('OPEN','PARTIALLY_FILLED')
            ORDER BY order_id DESC LIMIT 50""";
    public static final String STATEMENT = """
            SELECT e.entry_id, e.txn_id, e.asset_code, e.amount
            FROM ledger_entries e %s
            WHERE e.account_id = ? AND e.asset_code = ?
            ORDER BY e.entry_id DESC LIMIT 50""";
    public static final String TRADES_OF_ORDER = """
            SELECT trade_id, price_paise, quantity, aggressor_side
            FROM trades %s
            WHERE buy_order_id = ? OR sell_order_id = ?""";
    public static final String PENDING_SETTLEMENT = """
            SELECT COUNT(*) FROM trades %s WHERE settlement_status = 'PENDING'""";
    public static final String RECENT_TRADES = """
            SELECT trade_id, symbol_id, price_paise, quantity, aggressor_side, executed_at
            FROM trades %s
            WHERE symbol_id = ? ORDER BY trade_id DESC LIMIT ?""";

    private final DataSource ds;

    public QueryService(DataSource ds) {
        this.ds = ds;
    }

    public List<Map<String, Object>> openOrders(long accountId) throws SQLException {
        return query(OPEN_ORDERS.formatted(""), accountId);
    }

    public List<Map<String, Object>> statement(long accountId, String asset) throws SQLException {
        return query(STATEMENT.formatted(""), accountId, asset);
    }

    public List<Map<String, Object>> tradesOfOrder(long orderId) throws SQLException {
        return query(TRADES_OF_ORDER.formatted(""), orderId, orderId);
    }

    public List<Map<String, Object>> recentTrades(int symbolId, int limit) throws SQLException {
        return query(RECENT_TRADES.formatted(""), symbolId, limit);
    }

    public List<Map<String, Object>> balances(long accountId) throws SQLException {
        return query("SELECT asset_code, amount, version FROM balances WHERE account_id = ? ORDER BY asset_code", accountId);
    }

    public List<Map<String, Object>> order(long orderId) throws SQLException {
        return query("""
                SELECT o.*, COALESCE((SELECT SUM(t.quantity) FROM trades t
                                      WHERE t.buy_order_id = o.order_id OR t.sell_order_id = o.order_id), 0) AS filled_quantity
                FROM orders o WHERE o.order_id = ?""", orderId);
    }

    public Map<String, Object> stats() throws SQLException {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("orders", query("SELECT COUNT(*) AS n FROM orders").get(0).get("n"));
        out.put("trades", query("SELECT COUNT(*) AS n FROM trades").get(0).get("n"));
        out.put("pendingSettlement", query(PENDING_SETTLEMENT.formatted("")).get(0).values().iterator().next());
        out.put("persistedSequence", query("SELECT engine_seq FROM persistence_watermark").get(0).get("engine_seq"));
        return out;
    }

    public List<Map<String, Object>> query(String sql, Object... params) throws SQLException {
        try (Connection c = ds.getConnection(); PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                List<Map<String, Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    for (int i = 1; i <= md.getColumnCount(); i++) row.put(md.getColumnLabel(i), rs.getObject(i));
                    rows.add(row);
                }
                return rows;
            }
        }
    }
}

package com.exchange.persistence.demo;

import com.exchange.persistence.QueryService;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Runs each API query twice, once as written and once with its index hidden ({@code IGNORE INDEX}), and
 * reports the plan (EXPLAIN) and the median time. Hiding an index per query lets us compare plans without
 * dropping indexes that foreign keys depend on.
 */
public final class IndexingDemo {
    private final DataSource ds;

    public IndexingDemo(DataSource ds) {
        this.ds = ds;
    }

    public record Case(String name, String sql, String ignoreHint, Object... params) {
    }

    public record Result(String name, String planWithIndex, double msWithIndex, String planWithout, double msWithout) {
        @Override
        public String toString() {
            return String.format("%-34s with index: %8.3f ms  [%s]%n%-34s without:    %8.3f ms  [%s]  -> %.0fx",
                    name, msWithIndex, planWithIndex, "", msWithout, planWithout, msWithout / Math.max(msWithIndex, 0.001));
        }
    }

    public List<Case> defaultCases(long accountId, long orderId) {
        return List.of(
                new Case("open orders of an account", QueryService.OPEN_ORDERS,
                        "IGNORE INDEX (idx_orders_account_status)", accountId),
                new Case("cash statement of an account", QueryService.STATEMENT,
                        "IGNORE INDEX (idx_ledger_account_asset)", accountId, "INR"),
                new Case("trades of one order (OR)", QueryService.TRADES_OF_ORDER,
                        "IGNORE INDEX (idx_trades_buy_order, idx_trades_sell_order)", orderId, orderId),
                new Case("count pending settlement", QueryService.PENDING_SETTLEMENT,
                        "IGNORE INDEX (idx_trades_settlement)"));
    }

    public List<Result> run(List<Case> cases, int repetitions) throws SQLException {
        List<Result> out = new ArrayList<>();
        try (Connection c = ds.getConnection()) {
            c.createStatement().execute("ANALYZE TABLE orders, trades, ledger_entries");
            for (Case k : cases) {
                String with = k.sql().formatted("");
                String without = k.sql().formatted(k.ignoreHint());
                out.add(new Result(k.name(), explain(c, with, k.params()), medianMs(c, with, repetitions, k.params()),
                        explain(c, without, k.params()), medianMs(c, without, repetitions, k.params())));
            }
        }
        return out;
    }

    /** Compact EXPLAIN: access type, chosen key, estimated rows, extra, per table. */
    public static String explain(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("EXPLAIN " + sql)) {
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            StringBuilder sb = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    if (!sb.isEmpty()) sb.append("; ");
                    sb.append("type=").append(rs.getString("type")).append(" key=").append(rs.getString("key"))
                            .append(" rows=").append(rs.getString("rows"));
                    String extra = rs.getString("Extra");
                    if (extra != null && !extra.isBlank()) sb.append(" (").append(extra).append(')');
                }
            }
            return sb.toString();
        }
    }

    public static String explainAnalyze(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("EXPLAIN ANALYZE " + sql)) {
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : "";
            }
        }
    }

    private static double medianMs(Connection c, String sql, int reps, Object... params) throws SQLException {
        double[] times = new double[reps];
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
            for (int r = 0; r < reps; r++) {
                long t0 = System.nanoTime();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        // consume
                    }
                }
                times[r] = (System.nanoTime() - t0) / 1e6;
            }
        }
        Arrays.sort(times);
        return times[reps / 2];
    }
}

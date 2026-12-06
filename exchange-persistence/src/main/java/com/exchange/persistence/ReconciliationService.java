package com.exchange.persistence;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Invariants that must hold at any committed state. Run them after load tests, in CI, or on a schedule in
 * production. Each query returns the rows that VIOLATE an invariant, so "no rows" means healthy.
 */
public final class ReconciliationService {
    private final DataSource ds;

    public ReconciliationService(DataSource ds) {
        this.ds = ds;
    }

    public record Check(String name, String sql) {
    }

    public static final List<Check> CHECKS = List.of(
            new Check("every ledger transaction sums to zero per asset", """
                    SELECT txn_id, asset_code, SUM(amount) AS total
                    FROM ledger_entries GROUP BY txn_id, asset_code HAVING SUM(amount) <> 0 LIMIT 10"""),
            new Check("cached balances equal the sum of the ledger", """
                    SELECT b.account_id, b.asset_code, b.amount, COALESCE(l.total, 0) AS ledger_total
                    FROM balances b
                    LEFT JOIN (SELECT account_id, asset_code, SUM(amount) AS total
                               FROM ledger_entries GROUP BY account_id, asset_code) l
                           ON l.account_id = b.account_id AND l.asset_code = b.asset_code
                    WHERE b.amount <> COALESCE(l.total, 0) LIMIT 10"""),
            new Check("every settled trade has exactly one ledger transaction", """
                    SELECT t.trade_id FROM trades t LEFT JOIN ledger_transactions x ON x.trade_id = t.trade_id
                    WHERE t.settlement_status = 'SETTLED' AND x.txn_id IS NULL LIMIT 10"""),
            new Check("no ledger transaction for an unsettled trade", """
                    SELECT x.trade_id FROM ledger_transactions x JOIN trades t ON t.trade_id = x.trade_id
                    WHERE t.settlement_status <> 'SETTLED' LIMIT 10"""),
            new Check("order status agrees with its open quantity", """
                    SELECT order_id, status, open_quantity FROM orders
                    WHERE (status IN ('FILLED','CANCELED') AND open_quantity <> 0)
                       OR (status IN ('OPEN','PARTIALLY_FILLED') AND open_quantity = 0) LIMIT 10"""),
            new Check("every FILLED or PARTIALLY_FILLED order has at least one trade", """
                    SELECT o.order_id FROM orders o
                    WHERE o.status IN ('FILLED','PARTIALLY_FILLED')
                      AND NOT EXISTS (SELECT 1 FROM trades t WHERE t.buy_order_id = o.order_id)
                      AND NOT EXISTS (SELECT 1 FROM trades t WHERE t.sell_order_id = o.order_id) LIMIT 10"""),
            new Check("every asset sums to zero across all accounts (the exchange account included)", """
                    SELECT asset_code, SUM(amount) FROM balances GROUP BY asset_code HAVING SUM(amount) <> 0"""));

    /** @return human-readable violations; empty means every invariant holds. */
    public List<String> run() throws SQLException {
        List<String> problems = new ArrayList<>();
        try (Connection c = ds.getConnection()) {
            // one consistent snapshot for all checks: REPEATABLE READ + read-only transaction
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            c.setAutoCommit(false);
            c.setReadOnly(true);
            for (Check check : CHECKS) {
                try (PreparedStatement ps = c.prepareStatement(check.sql()); ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        StringBuilder row = new StringBuilder(check.name()).append(": ");
                        for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                            row.append(rs.getMetaData().getColumnLabel(i)).append('=').append(rs.getString(i)).append(' ');
                        }
                        problems.add(row.toString());
                    }
                }
            }
            c.commit();
            c.setReadOnly(false);
            c.setAutoCommit(true);
        }
        return problems;
    }
}

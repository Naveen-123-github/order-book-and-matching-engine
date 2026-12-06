-- Range partitioning of historical trades by day (run manually: mysql exchange < docs/sql/partitioning.sql).
--
-- Why: old trades are only read for reports and audits. With one partition per day:
--   * queries with a date range touch only the matching partitions ("partition pruning", visible in EXPLAIN)
--   * dropping a day of data is ALTER TABLE ... DROP PARTITION: a metadata operation, not a huge DELETE that
--     floods the redo/undo logs and replication
--
-- InnoDB limitations you should be able to name in an interview:
--   * every UNIQUE key (including the PRIMARY KEY) must contain the partitioning column, hence (trade_date, trade_id)
--   * partitioned InnoDB tables cannot have FOREIGN KEYs, in either direction. That is why the live `trades` table
--     is not partitioned and this archive table is fed by a nightly job instead.

DROP TABLE IF EXISTS trades_archive;
CREATE TABLE trades_archive (
    trade_date     DATE                NOT NULL,
    trade_id       BIGINT              NOT NULL,
    symbol_id      INT                 NOT NULL,
    price_paise    BIGINT              NOT NULL,
    quantity       BIGINT              NOT NULL,
    aggressor_side ENUM ('BUY','SELL') NOT NULL,
    buy_order_id   BIGINT              NOT NULL,
    sell_order_id  BIGINT              NOT NULL,
    PRIMARY KEY (trade_date, trade_id),
    KEY idx_archive_symbol (symbol_id, trade_date)
) ENGINE = InnoDB
PARTITION BY RANGE COLUMNS (trade_date) (
    PARTITION p20261201 VALUES LESS THAN ('2026-12-02'),
    PARTITION p20261202 VALUES LESS THAN ('2026-12-03'),
    PARTITION p20261203 VALUES LESS THAN ('2026-12-04'),
    PARTITION p20261204 VALUES LESS THAN ('2026-12-05'),
    PARTITION p20261205 VALUES LESS THAN ('2026-12-06'),
    PARTITION pmax      VALUES LESS THAN (MAXVALUE)
);

-- spread the live trades over five days so there is something to prune
INSERT INTO trades_archive
SELECT DATE('2026-12-01') + INTERVAL (trade_id % 5) DAY, trade_id, symbol_id, price_paise, quantity, aggressor_side,
       buy_order_id, sell_order_id
FROM trades;

ANALYZE TABLE trades_archive;

-- only partition p20261203 is read: look at the `partitions` column
EXPLAIN SELECT symbol_id, SUM(price_paise * quantity) / SUM(quantity) AS vwap
FROM trades_archive WHERE trade_date = '2026-12-03' GROUP BY symbol_id;

-- no date predicate: every partition is read
EXPLAIN SELECT COUNT(*) FROM trades_archive WHERE symbol_id = 1;

SELECT PARTITION_NAME, TABLE_ROWS FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'trades_archive' ORDER BY PARTITION_ORDINAL_POSITION;

-- retention: dropping the oldest day is instant
ALTER TABLE trades_archive DROP PARTITION p20261201;

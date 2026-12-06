-- Exchange system of record (MySQL 8, InnoDB).
-- Money is stored as BIGINT paise (1 rupee = 100 paise): exact integer arithmetic, never FLOAT/DOUBLE.
-- Normal form: 3NF. Every non-key column depends on the key, the whole key, and nothing but the key.
-- Derived values (an order's filled quantity, an account's history) are computed from trades and the ledger.

CREATE TABLE accounts (
    account_id   BIGINT       NOT NULL,
    account_name VARCHAR(100) NOT NULL,
    created_at   TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (account_id)
) ENGINE = InnoDB;

CREATE TABLE instruments (
    symbol_id       INT         NOT NULL,
    symbol          VARCHAR(16) NOT NULL,
    min_price_paise BIGINT      NOT NULL,
    max_price_paise BIGINT      NOT NULL,
    PRIMARY KEY (symbol_id),
    UNIQUE KEY uq_instruments_symbol (symbol),
    CONSTRAINT chk_instruments_band CHECK (min_price_paise > 0 AND max_price_paise >= min_price_paise)
) ENGINE = InnoDB;

-- Assets an account can hold: cash ('INR') and one row per instrument. Lets the ledger reference either.
CREATE TABLE assets (
    asset_code VARCHAR(16) NOT NULL,
    symbol_id  INT         NULL,
    PRIMARY KEY (asset_code),
    UNIQUE KEY uq_assets_symbol (symbol_id),
    CONSTRAINT fk_assets_instrument FOREIGN KEY (symbol_id) REFERENCES instruments (symbol_id)
) ENGINE = InnoDB;

-- One row per order the engine ACCEPTED. Rows are written behind the engine (asynchronously, in batches).
-- last_seq = engine sequence of the newest event applied; updates only apply when they are not older,
-- which makes replaying events after a crash idempotent.
CREATE TABLE orders (
    order_id          BIGINT                                                               NOT NULL,
    account_id        BIGINT                                                               NOT NULL,
    symbol_id         INT                                                                  NOT NULL,
    side              ENUM ('BUY','SELL')                                                  NOT NULL,
    limit_price_paise BIGINT                                                               NOT NULL COMMENT '0 for market orders',
    original_quantity BIGINT                                                               NOT NULL,
    open_quantity     BIGINT                                                               NOT NULL,
    status            ENUM ('OPEN','PARTIALLY_FILLED','FILLED','CANCELED')                 NOT NULL,
    accepted_seq      BIGINT                                                               NOT NULL,
    last_seq          BIGINT                                                               NOT NULL,
    created_at        TIMESTAMP(6)                                                         NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at        TIMESTAMP(6)                                                         NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (order_id),
    -- "my open orders": equality on account_id and status, rows already ordered by order_id
    KEY idx_orders_account_status (account_id, status, order_id),
    KEY idx_orders_symbol_status (symbol_id, status),
    CONSTRAINT fk_orders_account FOREIGN KEY (account_id) REFERENCES accounts (account_id),
    CONSTRAINT fk_orders_instrument FOREIGN KEY (symbol_id) REFERENCES instruments (symbol_id),
    CONSTRAINT chk_orders_qty CHECK (original_quantity > 0 AND open_quantity >= 0)
) ENGINE = InnoDB;

-- Audit of rejected commands. No foreign keys on purpose: a reject may name an unknown symbol or order.
CREATE TABLE order_rejections (
    engine_seq BIGINT      NOT NULL,
    order_id   BIGINT      NOT NULL,
    symbol_id  INT         NOT NULL,
    reason     VARCHAR(32) NOT NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (engine_seq, order_id)
) ENGINE = InnoDB;

-- Executions. trade_id comes from the engine and is deterministic, so INSERT IGNORE on replay is idempotent.
-- Buyer/seller accounts are NOT copied here: they are facts about the orders (3NF); join orders to get them.
CREATE TABLE trades (
    trade_id          BIGINT                       NOT NULL,
    engine_seq        BIGINT                       NOT NULL,
    symbol_id         INT                          NOT NULL,
    price_paise       BIGINT                       NOT NULL,
    quantity          BIGINT                       NOT NULL,
    aggressor_side    ENUM ('BUY','SELL')          NOT NULL,
    buy_order_id      BIGINT                       NOT NULL,
    sell_order_id     BIGINT                       NOT NULL,
    settlement_status ENUM ('PENDING','SETTLED')   NOT NULL DEFAULT 'PENDING',
    executed_at       TIMESTAMP(6)                 NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    settled_at        TIMESTAMP(6)                 NULL,
    PRIMARY KEY (trade_id),
    KEY idx_trades_symbol (symbol_id, trade_id),
    KEY idx_trades_buy_order (buy_order_id),
    KEY idx_trades_sell_order (sell_order_id),
    -- the settlement workers' queue: pending trades in id order
    KEY idx_trades_settlement (settlement_status, trade_id),
    CONSTRAINT fk_trades_instrument FOREIGN KEY (symbol_id) REFERENCES instruments (symbol_id),
    CONSTRAINT fk_trades_buy_order FOREIGN KEY (buy_order_id) REFERENCES orders (order_id),
    CONSTRAINT fk_trades_sell_order FOREIGN KEY (sell_order_id) REFERENCES orders (order_id),
    CONSTRAINT chk_trades_positive CHECK (price_paise > 0 AND quantity > 0)
) ENGINE = InnoDB;

-- Double-entry ledger. Every movement of value is one ledger_transaction with two or more entries whose
-- amounts sum to zero per asset. Nothing is ever updated or deleted: corrections are new transactions.
CREATE TABLE ledger_transactions (
    txn_id          BIGINT                                   NOT NULL AUTO_INCREMENT,
    txn_type        ENUM ('DEPOSIT','WITHDRAWAL','TRADE')    NOT NULL,
    idempotency_key VARCHAR(64)                              NOT NULL COMMENT 'e.g. trade:123; a retry cannot post twice',
    trade_id        BIGINT                                   NULL,
    created_at      TIMESTAMP(6)                             NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (txn_id),
    UNIQUE KEY uq_ledger_txn_idempotency (idempotency_key),
    UNIQUE KEY uq_ledger_txn_trade (trade_id),
    CONSTRAINT fk_ledger_txn_trade FOREIGN KEY (trade_id) REFERENCES trades (trade_id)
) ENGINE = InnoDB;

CREATE TABLE ledger_entries (
    entry_id   BIGINT      NOT NULL AUTO_INCREMENT,
    txn_id     BIGINT      NOT NULL,
    account_id BIGINT      NOT NULL,
    asset_code VARCHAR(16) NOT NULL,
    amount     BIGINT      NOT NULL COMMENT 'signed: + increases the holding, - decreases it',
    PRIMARY KEY (entry_id),
    UNIQUE KEY uq_ledger_entry (txn_id, account_id, asset_code),
    -- account statement: WHERE account_id=? AND asset_code=? ORDER BY entry_id DESC, no filesort
    KEY idx_ledger_account_asset (account_id, asset_code, entry_id),
    CONSTRAINT fk_ledger_entry_txn FOREIGN KEY (txn_id) REFERENCES ledger_transactions (txn_id),
    CONSTRAINT fk_ledger_entry_account FOREIGN KEY (account_id) REFERENCES accounts (account_id),
    CONSTRAINT fk_ledger_entry_asset FOREIGN KEY (asset_code) REFERENCES assets (asset_code),
    CONSTRAINT chk_ledger_nonzero CHECK (amount <> 0)
) ENGINE = InnoDB;

-- Current holdings. Strictly these are derivable from the ledger (a deliberate, documented denormalization):
-- reading SUM(amount) over the whole ledger on every request would be too slow, so we keep running totals and
-- update them in the SAME transaction as the ledger entries. ReconciliationService proves they agree.
-- version supports optimistic concurrency control (see IsolationDemo).
CREATE TABLE balances (
    account_id BIGINT      NOT NULL,
    asset_code VARCHAR(16) NOT NULL,
    amount     BIGINT      NOT NULL DEFAULT 0,
    version    BIGINT      NOT NULL DEFAULT 0,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (account_id, asset_code),
    CONSTRAINT fk_balances_account FOREIGN KEY (account_id) REFERENCES accounts (account_id),
    CONSTRAINT fk_balances_asset FOREIGN KEY (asset_code) REFERENCES assets (asset_code)
) ENGINE = InnoDB;

-- How far the write-behind persister has got, updated in the same transaction as each batch.
CREATE TABLE persistence_watermark (
    id         TINYINT      NOT NULL,
    engine_seq BIGINT       NOT NULL,
    updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    CONSTRAINT chk_watermark_singleton CHECK (id = 1)
) ENGINE = InnoDB;

INSERT INTO persistence_watermark (id, engine_seq) VALUES (1, 0);

-- Events that could not be stored even one by one (poison messages), kept for a human instead of
-- blocking the whole stream.
CREATE TABLE dead_letters (
    dead_letter_id BIGINT       NOT NULL AUTO_INCREMENT,
    engine_seq     BIGINT       NOT NULL,
    event          VARCHAR(512) NOT NULL,
    error          VARCHAR(1024) NOT NULL,
    created_at     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (dead_letter_id)
) ENGINE = InnoDB;

-- The exchange's own account: counterparty of deposits and withdrawals, so the ledger always balances.
INSERT INTO accounts (account_id, account_name) VALUES (0, 'EXCHANGE');
INSERT INTO assets (asset_code, symbol_id) VALUES ('INR', NULL);

-- symbol_master
CREATE TABLE IF NOT EXISTS symbol_master (
    symbol          VARCHAR(20)  PRIMARY KEY,
    isin            VARCHAR(12),
    company_name    VARCHAR(200),
    series          VARCHAR(10),
    industry        VARCHAR(100),
    macro_sector    VARCHAR(100),
    sector          VARCHAR(100),
    basic_industry  VARCHAR(100),
    date_of_listing DATE,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    delisting_date  DATE,
    in_nifty50      BOOLEAN      NOT NULL DEFAULT FALSE,
    in_nifty100     BOOLEAN      NOT NULL DEFAULT FALSE,
    in_nifty500     BOOLEAN      NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_symbol_master_isin         ON symbol_master(isin);
CREATE INDEX IF NOT EXISTS ix_symbol_master_company_name ON symbol_master(company_name);

-- ohlcv_daily
CREATE TABLE IF NOT EXISTS ohlcv_daily (
    symbol              VARCHAR(20)    NOT NULL,
    trade_date          DATE           NOT NULL,
    open                NUMERIC(18,4)  NOT NULL,
    high                NUMERIC(18,4)  NOT NULL,
    low                 NUMERIC(18,4)  NOT NULL,
    close               NUMERIC(18,4)  NOT NULL,
    prev_close          NUMERIC(18,4),
    volume              BIGINT         NOT NULL,
    traded_value        NUMERIC(24,4),
    series              VARCHAR(10),
    isin                VARCHAR(12),
    number_of_trades    BIGINT,
    deliverable_volume  BIGINT,
    delivery_pct        NUMERIC(6,2),
    ingested_at         TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, trade_date),
    CONSTRAINT uq_ohlcv_daily_symbol_trade_date UNIQUE (symbol, trade_date)
);
CREATE INDEX IF NOT EXISTS ix_ohlcv_daily_trade_date ON ohlcv_daily(trade_date);
CREATE INDEX IF NOT EXISTS ix_ohlcv_daily_isin       ON ohlcv_daily(isin);

-- corporate_action_type enum (PostgreSQL)
DO $$ BEGIN
    CREATE TYPE corporate_action_type AS ENUM (
        'DIVIDEND','BONUS','SPLIT','RIGHTS','MERGER','DEMERGER','NAME_CHANGE','OTHER'
    );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

-- corporate_actions
CREATE TABLE IF NOT EXISTS corporate_actions (
    id                 SERIAL         PRIMARY KEY,
    symbol             VARCHAR(20)    NOT NULL,
    isin               VARCHAR(12),
    series             VARCHAR(10),
    action_type        corporate_action_type NOT NULL,
    ex_date            DATE           NOT NULL,
    record_date        DATE,
    payment_date       DATE,
    ratio_numerator    NUMERIC(18,6),
    ratio_denominator  NUMERIC(18,6),
    dividend_amount    NUMERIC(18,4),
    remarks            TEXT,
    ingested_at        TIMESTAMPTZ    NOT NULL DEFAULT now(),
    CONSTRAINT uq_corporate_actions_symbol_type_exdate
        UNIQUE (symbol, action_type, ex_date)
);
CREATE INDEX IF NOT EXISTS ix_corporate_actions_symbol  ON corporate_actions(symbol);
CREATE INDEX IF NOT EXISTS ix_corporate_actions_ex_date ON corporate_actions(ex_date);
CREATE INDEX IF NOT EXISTS ix_corporate_actions_isin    ON corporate_actions(isin);

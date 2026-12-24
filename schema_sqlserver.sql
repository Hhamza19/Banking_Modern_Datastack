USE Banking;
GO

IF OBJECT_ID('dbo.customers', 'U') IS NULL
CREATE TABLE dbo.customers (
    id          INT IDENTITY(1,1) NOT NULL,
    first_name  VARCHAR(100)      NOT NULL,
    last_name   VARCHAR(100)      NOT NULL,
    email       VARCHAR(255)      NOT NULL,
    created_at  DATETIMEOFFSET    NOT NULL DEFAULT SYSDATETIMEOFFSET(),
    CONSTRAINT PK_customers PRIMARY KEY (id),
    CONSTRAINT UQ_customers_email UNIQUE (email)
);
GO

IF OBJECT_ID('dbo.accounts', 'U') IS NULL
CREATE TABLE dbo.accounts (
    id            INT IDENTITY(1,1) NOT NULL,
    customer_id   INT           NOT NULL,
    account_type  VARCHAR(50)   NOT NULL,
    balance       DECIMAL(18,2) NOT NULL DEFAULT 0,
    currency      CHAR(3)       NOT NULL DEFAULT 'USD',
    created_at    DATETIMEOFFSET NOT NULL DEFAULT SYSDATETIMEOFFSET(),
    CONSTRAINT PK_accounts PRIMARY KEY (id),
    CONSTRAINT FK_accounts_customers FOREIGN KEY (customer_id)
        REFERENCES dbo.customers(id) ON DELETE CASCADE,
    CONSTRAINT CK_accounts_balance CHECK (balance >= 0)
);
GO

IF OBJECT_ID('dbo.transactions', 'U') IS NULL
CREATE TABLE dbo.transactions (
    id                  BIGINT IDENTITY(1,1) NOT NULL,
    account_id          INT           NOT NULL,
    txn_type            VARCHAR(50)   NOT NULL,  -- DEPOSIT | WITHDRAWAL | TRANSFER
    amount              DECIMAL(18,2) NOT NULL,
    related_account_id  INT           NULL,      -- for transfers
    status              VARCHAR(20)   NOT NULL DEFAULT 'COMPLETED',
    created_at          DATETIMEOFFSET NOT NULL DEFAULT SYSDATETIMEOFFSET(),
    CONSTRAINT PK_transactions PRIMARY KEY (id),
    CONSTRAINT FK_transactions_accounts FOREIGN KEY (account_id)
        REFERENCES dbo.accounts(id) ON DELETE CASCADE,
    CONSTRAINT CK_transactions_amount CHECK (amount > 0)
);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = 'idx_transactions_account_created'
      AND object_id = OBJECT_ID('dbo.transactions')
)
CREATE INDEX idx_transactions_account_created
    ON dbo.transactions(account_id, created_at);
GO
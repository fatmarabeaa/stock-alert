-- Idempotent schema for the StockAlert database. Run by the db-init service on every `docker compose up`.
-- Idempotent schema for the StockAlert database. Run by the db-init service on every docker compose up.
-- Filtered indexes need QUOTED_IDENTIFIER ON; sqlcmd turns it OFF by default.
SET QUOTED_IDENTIFIER ON;
SET ANSI_NULLS ON;
GO
IF DB_ID('StockAlert') IS NULL CREATE DATABASE StockAlert;
GO
USE StockAlert;
GO

IF OBJECT_ID('dbo.alerts') IS NULL
CREATE TABLE dbo.alerts (
    id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    user_id         BIGINT         NOT NULL,
    symbol          VARCHAR(16)    NOT NULL,
    target_price    DECIMAL(18,4)  NOT NULL,
    direction       VARCHAR(5)     NOT NULL CHECK (direction IN ('above','below')),
    status          VARCHAR(10)    NOT NULL DEFAULT 'active' CHECK (status IN ('active','triggered')),
    idempotency_key VARCHAR(100)   NULL,
    created_at      DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
    triggered_at    DATETIME2(3)   NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_alerts_symbol_status')
    CREATE INDEX IX_alerts_symbol_status ON dbo.alerts(symbol, status);
GO
-- Client retries with the same Idempotency-Key map to one alert (outbox mode).
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'UX_alerts_idempotency_key')
    CREATE UNIQUE INDEX UX_alerts_idempotency_key ON dbo.alerts(idempotency_key) WHERE idempotency_key IS NOT NULL;
GO

IF OBJECT_ID('dbo.outbox') IS NULL
CREATE TABLE dbo.outbox (
    id           BIGINT IDENTITY(1,1) PRIMARY KEY,
    alert_id     BIGINT         NOT NULL REFERENCES dbo.alerts(id),
    payload      NVARCHAR(400)  NOT NULL,
    created_at   DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
    processed_at DATETIME2(3)   NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_outbox_unprocessed')
    CREATE INDEX IX_outbox_unprocessed ON dbo.outbox(id) WHERE processed_at IS NULL;
GO

IF OBJECT_ID('dbo.notifications') IS NULL
CREATE TABLE dbo.notifications (
    id          BIGINT IDENTITY(1,1) PRIMARY KEY,
    alert_id    BIGINT         NOT NULL REFERENCES dbo.alerts(id),
    user_id     BIGINT         NOT NULL,
    price       DECIMAL(18,4)  NOT NULL,
    price_ts_ms BIGINT         NOT NULL,          -- simulator timestamp of the crossing price
    created_at  DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME(),
    sent_at     DATETIME2(3)   NULL,
    latency_ms  INT            NULL,              -- price_ts -> sent
    CONSTRAINT UX_notifications_alert UNIQUE (alert_id)
);
GO

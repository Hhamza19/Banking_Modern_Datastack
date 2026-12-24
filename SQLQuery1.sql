USE master;
GRANT VIEW SERVER STATE TO [debezium];
GO

USE Banking;
GO

IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id = DB_ID()) = 0
    EXEC sys.sp_cdc_enable_db;
GO

IF DATABASE_PRINCIPAL_ID(N'debezium_cdc_reader') IS NULL
    CREATE ROLE [debezium_cdc_reader];
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.database_role_members
    WHERE role_principal_id = DATABASE_PRINCIPAL_ID(N'debezium_cdc_reader')
      AND member_principal_id = DATABASE_PRINCIPAL_ID(N'debezium')
)
    ALTER ROLE [debezium_cdc_reader] ADD MEMBER [debezium];
GO

GRANT SELECT ON OBJECT::dbo.customers TO [debezium];
GRANT SELECT ON OBJECT::dbo.accounts TO [debezium];
GRANT SELECT ON OBJECT::dbo.transactions TO [debezium];
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.customers') AND is_tracked_by_cdc = 1)
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'customers', @role_name=N'debezium_cdc_reader', @supports_net_changes=0;
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.accounts') AND is_tracked_by_cdc = 1)
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'accounts', @role_name=N'debezium_cdc_reader', @supports_net_changes=0;
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.transactions') AND is_tracked_by_cdc = 1)
    EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'transactions', @role_name=N'debezium_cdc_reader', @supports_net_changes=0;
GO
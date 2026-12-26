-- Keep VARCHAR data in its original code page.
IF EXISTS (
    SELECT 1 FROM sys.columns
    WHERE object_id = OBJECT_ID(N'dbo.dsh_session_archives')
      AND name IN (N'scope', N'session_id')
      AND COLLATIONPROPERTY(collation_name, 'CodePage') <> COLLATIONPROPERTY('Latin1_General_100_BIN2', 'CodePage')
)
    THROW 50001, 'Choose a BIN2 collation matching the existing archive key code page.', 1;

BEGIN TRY
    BEGIN TRANSACTION;
    ALTER TABLE dbo.dsh_session_archives DROP CONSTRAINT uq_dsh_session_archive_scope_session;
    DROP INDEX idx_dsh_session_archive_session ON dbo.dsh_session_archives;
    ALTER TABLE dbo.dsh_session_archives ALTER COLUMN [scope] VARCHAR(191) COLLATE Latin1_General_100_BIN2 NOT NULL;
    ALTER TABLE dbo.dsh_session_archives ALTER COLUMN session_id VARCHAR(100) COLLATE Latin1_General_100_BIN2 NOT NULL;
    ALTER TABLE dbo.dsh_session_archives ADD CONSTRAINT uq_dsh_session_archive_scope_session UNIQUE NONCLUSTERED ([scope], session_id);
    CREATE NONCLUSTERED INDEX idx_dsh_session_archive_session ON dbo.dsh_session_archives (session_id);
    COMMIT TRANSACTION;
END TRY
BEGIN CATCH
    IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
    THROW;
END CATCH;

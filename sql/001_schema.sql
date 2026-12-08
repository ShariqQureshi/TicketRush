-- TicketRush schema. Idempotent: safe to run on every start.
-- Batches are separated by lines containing only GO.

IF OBJECT_ID(N'dbo.Shows', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Shows
    (
        Id              INT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Shows PRIMARY KEY,
        Artist          NVARCHAR(100)     NOT NULL,
        Venue           NVARCHAR(100)     NOT NULL,
        City            NVARCHAR(60)      NOT NULL,
        StartsAtUtc     DATETIME2(0)      NOT NULL,
        Capacity        INT               NOT NULL,
        AvailableSeats  INT               NOT NULL,
        MaxSeatsPerFan  INT               NOT NULL CONSTRAINT DF_Shows_MaxSeatsPerFan DEFAULT (4),
        UpdatedAtUtc    DATETIME2(3)      NOT NULL CONSTRAINT DF_Shows_UpdatedAtUtc DEFAULT (SYSUTCDATETIME()),
        RowVer          ROWVERSION        NOT NULL,
        -- Last line of defence: even a buggy worker can never oversell a show.
        CONSTRAINT CK_Shows_Seats CHECK (AvailableSeats >= 0 AND AvailableSeats <= Capacity),
        CONSTRAINT CK_Shows_MaxSeatsPerFan CHECK (MaxSeatsPerFan BETWEEN 1 AND 20)
    );
END
GO

IF OBJECT_ID(N'dbo.Reservations', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Reservations
    (
        Id             BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT PK_Reservations PRIMARY KEY,
        RequestId      UNIQUEIDENTIFIER     NOT NULL,
        FanId          NVARCHAR(64)         NOT NULL,
        ShowId         INT                  NOT NULL,
        Seats          INT                  NOT NULL,
        State          VARCHAR(16)          NOT NULL,   -- Confirmed | Rejected
        Reason         VARCHAR(32)          NULL,
        ReceivedAtUtc  DATETIME2(3)         NOT NULL,
        ProcessedAtUtc DATETIME2(3)         NOT NULL CONSTRAINT DF_Reservations_ProcessedAtUtc DEFAULT (SYSUTCDATETIME()),
        -- Idempotency: a redelivered message can never create a second reservation.
        CONSTRAINT UX_Reservations_RequestId UNIQUE (RequestId),
        CONSTRAINT CK_Reservations_Seats CHECK (Seats BETWEEN 1 AND 20),
        CONSTRAINT CK_Reservations_State CHECK (State IN ('Confirmed', 'Rejected'))
    );

    -- Supports the per-fan limit check.
    CREATE INDEX IX_Reservations_Fan_Show ON dbo.Reservations (FanId, ShowId) INCLUDE (Seats, State);
END
GO

-- Demo data: fictional artists and venues.
IF NOT EXISTS (SELECT 1 FROM dbo.Shows)
BEGIN
    INSERT INTO dbo.Shows (Artist, Venue, City, StartsAtUtc, Capacity, AvailableSeats, MaxSeatsPerFan)
    VALUES
        (N'The Midnight Owls', N'Harbor Arena',      N'Karachi',   DATEADD(DAY, 30, SYSUTCDATETIME()), 50000, 50000, 4),
        (N'Neon Rivers',       N'Lakeside Stadium',  N'Lahore',    DATEADD(DAY, 45, SYSUTCDATETIME()), 25000, 25000, 4),
        (N'Paper Comets',      N'Old Fort Theatre',  N'Islamabad', DATEADD(DAY, 60, SYSUTCDATETIME()),  1000,  1000, 2),
        (N'Velvet Static',     N'Cliffside Club',    N'Karachi',   DATEADD(DAY, 10, SYSUTCDATETIME()),   100,   100, 2),
        (N'Glass Orchard',     N'Garden Hall',       N'Lahore',    DATEADD(DAY, -1, SYSUTCDATETIME()),   500,   500, 4);
END
GO

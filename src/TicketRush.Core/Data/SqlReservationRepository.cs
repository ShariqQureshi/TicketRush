using System.Data;
using Microsoft.Data.SqlClient;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;

namespace TicketRush.Core.Data;

/// <summary>
/// Set-based batch processing: one transaction per batch of up to a few thousand reservations.
///
///  1. Bulk-copy the batch into a temp table (one round-trip instead of N inserts).
///  2. Take UPDLOCKs on the affected shows. Workers touching the same show queue up here,
///     so seat counts and per-fan totals read afterwards are stable.
///  3. Read duplicates (redelivered messages) and seats each fan already holds.
///  4. Decide in C# (<see cref="TicketAllocator"/>), bulk-insert decisions, update seat counts.
///  5. Commit and return the updated shows so the cache can be refreshed immediately.
/// </summary>
public sealed class SqlReservationRepository : IReservationRepository
{
    private readonly SqlConnectionFactory _factory;
    private readonly TimeProvider _time;

    public SqlReservationRepository(SqlConnectionFactory factory, TimeProvider time)
    {
        _factory = factory;
        _time = time;
    }

    public async Task<BatchOutcome> ProcessBatchAsync(IReadOnlyList<ReservationMessage> requests, CancellationToken ct)
    {
        var batch = requests.GroupBy(r => r.RequestId).Select(g => g.First()).ToList();
        if (batch.Count == 0)
            return new BatchOutcome([], []);

        await using var connection = await _factory.OpenAsync(ct).ConfigureAwait(false);
        await using var tx = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);

        await ExecAsync(connection, tx, """
            CREATE TABLE #Incoming (
                RequestId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
                FanId NVARCHAR(64) NOT NULL,
                ShowId INT NOT NULL,
                Seats INT NOT NULL,
                ReceivedAtUtc DATETIME2(3) NOT NULL);
            """, ct).ConfigureAwait(false);
        using (var incoming = IncomingTable(batch))
            await BulkCopyAsync(connection, tx, "#Incoming", incoming, ct).ConfigureAwait(false);

        var shows = new Dictionary<int, ShowInventory>();
        var duplicates = new Dictionary<Guid, ReservationStatus>();
        var held = new Dictionary<(string, int), int>();

        const string readSql = """
            SELECT s.Id, s.AvailableSeats, s.MaxSeatsPerFan, s.StartsAtUtc
              FROM dbo.Shows s WITH (UPDLOCK, ROWLOCK)
             WHERE s.Id IN (SELECT DISTINCT ShowId FROM #Incoming)
             ORDER BY s.Id;

            SELECT r.RequestId, r.State, r.Reason, r.ShowId, r.Seats, r.ProcessedAtUtc
              FROM dbo.Reservations r
              JOIN #Incoming i ON i.RequestId = r.RequestId;

            SELECT r.FanId, r.ShowId, SUM(r.Seats)
              FROM dbo.Reservations r
              JOIN (SELECT DISTINCT FanId, ShowId FROM #Incoming) f ON f.FanId = r.FanId AND f.ShowId = r.ShowId
             WHERE r.State = 'Confirmed'
             GROUP BY r.FanId, r.ShowId;
            """;
        await using (var command = _factory.Command(connection, readSql, tx))
        await using (var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                shows[reader.GetInt32(0)] = new ShowInventory(reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2), DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc));

            await reader.NextResultAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                var id = reader.GetGuid(0);
                duplicates[id] = new ReservationStatus(
                    id,
                    Enum.Parse<ReservationState>(reader.GetString(1)),
                    DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.GetInt32(3),
                    reader.GetInt32(4));
            }

            await reader.NextResultAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
                held[(TicketAllocator.NormalizeFan(reader.GetString(0)), reader.GetInt32(1))] = reader.GetInt32(2);
        }

        var now = _time.GetUtcNow().UtcDateTime;
        var fresh = batch.Where(r => !duplicates.ContainsKey(r.RequestId)).ToList();
        var (decisions, taken) = TicketAllocator.Allocate(fresh, shows, held, now);

        var changedShows = new List<Show>();
        if (decisions.Count > 0)
        {
            await ExecAsync(connection, tx, """
                CREATE TABLE #Decided (
                    RequestId UNIQUEIDENTIFIER NOT NULL PRIMARY KEY,
                    FanId NVARCHAR(64) NOT NULL,
                    ShowId INT NOT NULL,
                    Seats INT NOT NULL,
                    State VARCHAR(16) NOT NULL,
                    Reason VARCHAR(32) NULL,
                    ReceivedAtUtc DATETIME2(3) NOT NULL);
                """, ct).ConfigureAwait(false);
            using (var decided = DecidedTable(decisions))
                await BulkCopyAsync(connection, tx, "#Decided", decided, ct).ConfigureAwait(false);

            await ExecAsync(connection, tx, """
                INSERT INTO dbo.Reservations (RequestId, FanId, ShowId, Seats, State, Reason, ReceivedAtUtc)
                SELECT RequestId, FanId, ShowId, Seats, State, Reason, ReceivedAtUtc FROM #Decided;
                """, ct).ConfigureAwait(false);

            if (taken.Count > 0)
            {
                // The CHECK constraint (AvailableSeats >= 0) makes overselling impossible even if this logic had a bug.
                const string updateSql = """
                    UPDATE s
                       SET s.AvailableSeats = s.AvailableSeats - d.Taken,
                           s.UpdatedAtUtc = SYSUTCDATETIME()
                    OUTPUT inserted.Id, inserted.Artist, inserted.Venue, inserted.City, inserted.StartsAtUtc, inserted.Capacity,
                           inserted.AvailableSeats, inserted.MaxSeatsPerFan, inserted.UpdatedAtUtc, CAST(inserted.RowVer AS BIGINT)
                      FROM dbo.Shows s
                      JOIN (SELECT ShowId, SUM(Seats) AS Taken FROM #Decided WHERE State = 'Confirmed' GROUP BY ShowId) d
                        ON d.ShowId = s.Id;
                    """;
                await using var update = _factory.Command(connection, updateSql, tx);
                await using var reader = await update.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    changedShows.Add(SqlShowRepository.Read(reader));
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        var statuses = decisions
            .Select(d => new ReservationStatus(d.Request.RequestId, d.State, now, d.Reason, d.Request.ShowId, d.Request.Seats))
            .Concat(duplicates.Values)
            .ToList();
        return new BatchOutcome(statuses, changedShows);
    }

    public async Task<ReservationStatus?> GetStatusAsync(Guid requestId, CancellationToken ct)
    {
        await using var connection = await _factory.OpenAsync(ct).ConfigureAwait(false);
        await using var command = _factory.Command(
            connection,
            "SELECT State, Reason, ShowId, Seats, ProcessedAtUtc FROM dbo.Reservations WHERE RequestId = @id");
        command.Parameters.Add(new SqlParameter("@id", SqlDbType.UniqueIdentifier) { Value = requestId });
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            return null;
        return new ReservationStatus(
            requestId,
            Enum.Parse<ReservationState>(reader.GetString(0)),
            DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc),
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.GetInt32(2),
            reader.GetInt32(3));
    }

    private async Task ExecAsync(SqlConnection connection, SqlTransaction tx, string sql, CancellationToken ct)
    {
        await using var command = _factory.Command(connection, sql, tx);
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private async Task BulkCopyAsync(SqlConnection connection, SqlTransaction tx, string table, DataTable data, CancellationToken ct)
    {
        using var bulk = new SqlBulkCopy(connection, SqlBulkCopyOptions.CheckConstraints, tx)
        {
            DestinationTableName = table,
            BulkCopyTimeout = _factory.CommandTimeout,
        };
        foreach (DataColumn column in data.Columns)
            bulk.ColumnMappings.Add(column.ColumnName, column.ColumnName);
        await bulk.WriteToServerAsync(data, ct).ConfigureAwait(false);
    }

    private static DataTable IncomingTable(IEnumerable<ReservationMessage> rows)
    {
        var table = new DataTable();
        table.Columns.Add("RequestId", typeof(Guid));
        table.Columns.Add("FanId", typeof(string));
        table.Columns.Add("ShowId", typeof(int));
        table.Columns.Add("Seats", typeof(int));
        table.Columns.Add("ReceivedAtUtc", typeof(DateTime));
        foreach (var r in rows)
            table.Rows.Add(r.RequestId, r.FanId, r.ShowId, r.Seats, r.ReceivedAtUtc);
        return table;
    }

    private static DataTable DecidedTable(IEnumerable<AllocationDecision> decisions)
    {
        var table = new DataTable();
        table.Columns.Add("RequestId", typeof(Guid));
        table.Columns.Add("FanId", typeof(string));
        table.Columns.Add("ShowId", typeof(int));
        table.Columns.Add("Seats", typeof(int));
        table.Columns.Add("State", typeof(string));
        table.Columns.Add("Reason", typeof(string));
        table.Columns.Add("ReceivedAtUtc", typeof(DateTime));
        foreach (var d in decisions)
        {
            var r = d.Request;
            table.Rows.Add(r.RequestId, r.FanId, r.ShowId, r.Seats, d.State.ToString(), (object?)d.Reason ?? DBNull.Value, r.ReceivedAtUtc);
        }

        return table;
    }
}

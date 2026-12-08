using System.Data;
using Microsoft.Data.SqlClient;
using TicketRush.Core.Abstractions;
using TicketRush.Core.Domain;

namespace TicketRush.Core.Data;

public sealed class SqlShowRepository : IShowRepository
{
    internal const string Columns =
        "Id, Artist, Venue, City, StartsAtUtc, Capacity, AvailableSeats, MaxSeatsPerFan, UpdatedAtUtc, CAST(RowVer AS BIGINT) AS Version";

    private readonly SqlConnectionFactory _factory;

    public SqlShowRepository(SqlConnectionFactory factory) => _factory = factory;

    public async Task<Show?> GetAsync(int id, CancellationToken ct)
    {
        await using var connection = await _factory.OpenAsync(ct).ConfigureAwait(false);
        await using var command = _factory.Command(connection, $"SELECT {Columns} FROM dbo.Shows WHERE Id = @id");
        command.Parameters.Add(new SqlParameter("@id", SqlDbType.Int) { Value = id });
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? Read(reader) : null;
    }

    public async Task<Show?> AddSeatsAsync(int id, int seats, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(seats, 1);
        const string sql = """
            UPDATE dbo.Shows
               SET Capacity = Capacity + @seats,
                   AvailableSeats = AvailableSeats + @seats,
                   UpdatedAtUtc = SYSUTCDATETIME()
            OUTPUT inserted.Id, inserted.Artist, inserted.Venue, inserted.City, inserted.StartsAtUtc, inserted.Capacity,
                   inserted.AvailableSeats, inserted.MaxSeatsPerFan, inserted.UpdatedAtUtc, CAST(inserted.RowVer AS BIGINT)
             WHERE Id = @id;
            """;
        await using var connection = await _factory.OpenAsync(ct).ConfigureAwait(false);
        await using var command = _factory.Command(connection, sql);
        command.Parameters.Add(new SqlParameter("@id", SqlDbType.Int) { Value = id });
        command.Parameters.Add(new SqlParameter("@seats", SqlDbType.Int) { Value = seats });
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? Read(reader) : null;
    }

    internal static Show Read(SqlDataReader r) => new(
        r.GetInt32(0),
        r.GetString(1),
        r.GetString(2),
        r.GetString(3),
        DateTime.SpecifyKind(r.GetDateTime(4), DateTimeKind.Utc),
        r.GetInt32(5),
        r.GetInt32(6),
        r.GetInt32(7),
        DateTime.SpecifyKind(r.GetDateTime(8), DateTimeKind.Utc),
        r.GetInt64(9));
}

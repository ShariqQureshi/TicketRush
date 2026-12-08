using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;
using TicketRush.Core.Options;

namespace TicketRush.Core.Data;

public sealed class SqlConnectionFactory
{
    private readonly SqlOptions _options;

    public SqlConnectionFactory(IOptions<SqlOptions> options) => _options = options.Value;

    public int CommandTimeout => _options.CommandTimeoutSeconds;

    public string ConnectionString => _options.ConnectionString;

    public async Task<SqlConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new SqlConnection(_options.ConnectionString);
        try
        {
            await connection.OpenAsync(ct).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    public SqlCommand Command(SqlConnection connection, string sql, SqlTransaction? transaction = null) =>
        new(sql, connection, transaction) { CommandTimeout = _options.CommandTimeoutSeconds };
}

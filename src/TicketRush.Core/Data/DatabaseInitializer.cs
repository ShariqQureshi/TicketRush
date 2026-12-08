using System.Reflection;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace TicketRush.Core.Data;

/// <summary>Creates the database (if missing) and applies the idempotent schema script.</summary>
public sealed partial class DatabaseInitializer
{
    private readonly SqlConnectionFactory _factory;
    private readonly ILogger<DatabaseInitializer> _logger;

    public DatabaseInitializer(SqlConnectionFactory factory, ILogger<DatabaseInitializer> logger)
    {
        _factory = factory;
        _logger = logger;
    }

    [GeneratedRegex(@"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase)]
    private static partial Regex GoSeparator();

    [GeneratedRegex("^[A-Za-z0-9_]{1,64}$")]
    private static partial Regex SafeDatabaseName();

    public async Task InitializeAsync(CancellationToken ct)
    {
        var target = new SqlConnectionStringBuilder(_factory.ConnectionString);
        var database = target.InitialCatalog;
        if (!SafeDatabaseName().IsMatch(database))
            throw new InvalidOperationException("Database name must be 1-64 letters, digits or '_'.");

        // SQL Server in Docker needs a while to start: retry for up to ~2 minutes.
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await CreateDatabaseIfMissingAsync(target, database, ct).ConfigureAwait(false);
                break;
            }
            catch (SqlException ex) when (attempt < 24)
            {
                _logger.LogInformation("SQL Server not ready yet (attempt {Attempt}): {Message}", attempt, ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
        }

        await using var connection = await _factory.OpenAsync(ct).ConfigureAwait(false);
        foreach (var batch in GoSeparator().Split(LoadSchema()).Where(b => !string.IsNullOrWhiteSpace(b)))
        {
            await using var command = _factory.Command(connection, batch);
            await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        _logger.LogInformation("Database {Database} is ready", database);
    }

    private async Task CreateDatabaseIfMissingAsync(SqlConnectionStringBuilder target, string database, CancellationToken ct)
    {
        var master = new SqlConnectionStringBuilder(target.ConnectionString) { InitialCatalog = "master" };
        await using var connection = new SqlConnection(master.ConnectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);

        // The name is validated above AND passed as a parameter + QUOTENAME: no SQL injection possible.
        const string sql = """
            IF DB_ID(@name) IS NULL
            BEGIN
                DECLARE @stmt NVARCHAR(200) = N'CREATE DATABASE ' + QUOTENAME(@name);
                EXEC (@stmt);
            END
            """;
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = _factory.CommandTimeout };
        command.Parameters.Add(new SqlParameter("@name", System.Data.SqlDbType.NVarChar, 128) { Value = database });
        await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static string LoadSchema()
    {
        using var stream = Assembly.GetExecutingAssembly().GetManifestResourceStream("TicketRush.Schema.sql")
            ?? throw new InvalidOperationException("Embedded schema script not found.");
        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}

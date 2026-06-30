using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Npgsql;

/*
 * DB-to-DB sync: streams rows from a SQL Server source table into a PostgreSQL
 * destination in batches, using an "upsert" so the job is safely re-runnable.
 *
 * Designed for large tables: reads with a forward-only DataReader (no loading the
 * whole table into memory) and writes in configurable batches inside a transaction.
 */

var config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json")
    .Build();

string sqlConn = config.GetConnectionString("SqlServer")!;
string pgConn  = config.GetConnectionString("Postgres")!;
int batchSize  = int.Parse(config["BatchSize"] ?? "1000");

Console.WriteLine("Starting Customers sync: SQL Server -> PostgreSQL");
int total = await SyncCustomersAsync(sqlConn, pgConn, batchSize);
Console.WriteLine($"Done. {total} rows synced.");

static async Task<int> SyncCustomersAsync(string sqlConn, string pgConn, int batchSize)
{
    await using var src = new SqlConnection(sqlConn);
    await using var dst = new NpgsqlConnection(pgConn);
    await src.OpenAsync();
    await dst.OpenAsync();

    await EnsureDestinationTableAsync(dst);

    const string readSql = "SELECT CustomerId, FullName, Email, City FROM dbo.Customers ORDER BY CustomerId";
    await using var cmd = new SqlCommand(readSql, src);
    await using var reader = await cmd.ExecuteReaderAsync();

    int count = 0, inBatch = 0;
    var tx = await dst.BeginTransactionAsync();

    while (await reader.ReadAsync())
    {
        await UpsertAsync(dst, tx,
            reader.GetInt32(0),
            reader.GetString(1),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetString(3));

        count++; inBatch++;
        if (inBatch >= batchSize)
        {
            await tx.CommitAsync();
            tx = await dst.BeginTransactionAsync();
            inBatch = 0;
            Console.WriteLine($"  committed {count} rows...");
        }
    }
    await tx.CommitAsync();
    return count;
}

static async Task EnsureDestinationTableAsync(NpgsqlConnection dst)
{
    const string ddl = @"
        CREATE TABLE IF NOT EXISTS customers (
            customer_id INT PRIMARY KEY,
            full_name   TEXT NOT NULL,
            email       TEXT NOT NULL,
            city        TEXT
        );";
    await using var cmd = new NpgsqlCommand(ddl, dst);
    await cmd.ExecuteNonQueryAsync();
}

static async Task UpsertAsync(NpgsqlConnection dst, NpgsqlTransaction tx,
    int id, string name, string email, string? city)
{
    const string sql = @"
        INSERT INTO customers (customer_id, full_name, email, city)
        VALUES (@id, @name, @email, @city)
        ON CONFLICT (customer_id)
        DO UPDATE SET full_name = EXCLUDED.full_name,
                      email     = EXCLUDED.email,
                      city      = EXCLUDED.city;";
    await using var cmd = new NpgsqlCommand(sql, dst, tx);
    cmd.Parameters.AddWithValue("id", id);
    cmd.Parameters.AddWithValue("name", name);
    cmd.Parameters.AddWithValue("email", email);
    cmd.Parameters.AddWithValue("city", (object?)city ?? DBNull.Value);
    await cmd.ExecuteNonQueryAsync();
}

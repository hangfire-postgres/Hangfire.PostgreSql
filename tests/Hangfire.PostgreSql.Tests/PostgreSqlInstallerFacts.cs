using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Hangfire.PostgreSql.Tests.Utils;
using Npgsql;
using Xunit;

namespace Hangfire.PostgreSql.Tests
{
  public class PostgreSqlInstallerFacts
  {
    private const int ExpectedSchemaVersion = 24;

    [Fact]
    public void InstallingSchemaConcurrentlyShouldNotThrowAnException()
    {
      const int installerCount = 8;
      string schemaName = "hangfire_tests_" + Guid.NewGuid().ToString().Replace("-", "_").ToLower(CultureInfo.InvariantCulture);
      using Barrier barrier = new(installerCount);
      Task<Exception>[] installers = new Task<Exception>[installerCount];

      try
      {
        for (int i = 0; i < installerCount; i++)
        {
          installers[i] = Task.Factory.StartNew(() => Record.Exception(() => {
            using NpgsqlConnection connection = ConnectionUtils.CreateConnection();
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(30)));
            PostgreSqlObjectsInstaller.Install(connection, schemaName);
          }), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        Task.WaitAll(installers);
        Assert.All(installers, installer => Assert.Null(installer.Result));

        UseConnection(connection => {
          int lastVersion = connection.QuerySingle<int>($@"SELECT version FROM ""{schemaName}"".""schema""");
          Assert.Equal(ExpectedSchemaVersion, lastVersion);
        });
      }
      finally
      {
        UseConnection(connection => connection.Execute($@"DROP SCHEMA IF EXISTS ""{schemaName}"" CASCADE;"));
      }
    }

    [Fact]
    public void InstallingSchemaUpdatesVersionAndShouldNotThrowAnException()
    {
      Exception ex = Record.Exception(() => {
        UseConnection(connection => {
          string schemaName = "hangfire_tests_" + Guid.NewGuid().ToString().Replace("-", "_").ToLower(CultureInfo.InvariantCulture);

          PostgreSqlObjectsInstaller.Install(connection, schemaName);

          int lastVersion = connection.QuerySingle<int>($@"SELECT version FROM ""{schemaName}"".""schema""");
          Assert.Equal(ExpectedSchemaVersion, lastVersion);

          connection.Execute($@"DROP SCHEMA ""{schemaName}"" CASCADE;");
        });
      });

      Assert.Null(ex);
    }

    [Fact]
    public void InstallingSchemaWithCapitalsUpdatesVersionAndShouldNotThrowAnException()
    {
      Exception ex = Record.Exception(() => {
        UseConnection(connection => {
          string schemaName = "Hangfire_Tests_" + Guid.NewGuid().ToString().Replace("-", "_").ToLower(CultureInfo.InvariantCulture);

          PostgreSqlObjectsInstaller.Install(connection, schemaName);

          int lastVersion = connection.QuerySingle<int>($@"SELECT version FROM ""{schemaName}"".""schema""");
          Assert.Equal(ExpectedSchemaVersion, lastVersion);

          connection.Execute($@"DROP SCHEMA ""{schemaName}"" CASCADE;");
        });
      });

      Assert.Null(ex);
    }

    [Fact]
    public void InstallingSchemaTwiceKeepsVersionAndShouldNotThrowAnException()
    {
      UseSchema((connection, schemaName) => {
        PostgreSqlObjectsInstaller.Install(connection, schemaName);

        Exception ex = Record.Exception(() => PostgreSqlObjectsInstaller.Install(connection, schemaName));

        Assert.Null(ex);
        Assert.Equal(ExpectedSchemaVersion, GetSchemaVersion(connection, schemaName));
      });
    }

    // Reproduces 'column "updatecount" of relation "lock" already exists' (SqlState 42701): when the
    // recorded schema version lags behind the objects that are actually present, the migration scripts
    // are executed again, so they must not fail on objects that already exist.
    [Fact]
    public void InstallingSchemaWithStaleVersionRowShouldNotThrowAnExceptionAndShouldUpdateVersion()
    {
      UseSchema((connection, schemaName) => {
        PostgreSqlObjectsInstaller.Install(connection, schemaName);
        connection.Execute($@"UPDATE ""{schemaName}"".""schema"" SET ""version"" = 3");

        Exception ex = Record.Exception(() => PostgreSqlObjectsInstaller.Install(connection, schemaName));

        Assert.Null(ex);
        Assert.Equal(ExpectedSchemaVersion, GetSchemaVersion(connection, schemaName));
      });
    }

    [Fact]
    public void InstallingSchemaWithoutVersionRowShouldNotThrowAnExceptionAndShouldUpdateVersion()
    {
      UseSchema((connection, schemaName) => {
        PostgreSqlObjectsInstaller.Install(connection, schemaName);
        connection.Execute($@"DELETE FROM ""{schemaName}"".""schema""");

        Exception ex = Record.Exception(() => PostgreSqlObjectsInstaller.Install(connection, schemaName));

        Assert.Null(ex);
        Assert.Equal(ExpectedSchemaVersion, GetSchemaVersion(connection, schemaName));
      });
    }

    [Fact]
    public void InstallingSchemaWithStaleVersionRowShouldProduceTheSameObjectsAsAFreshInstall()
    {
      UseConnection(connection => {
        string freshSchemaName = CreateSchemaName();
        string replayedSchemaName = CreateSchemaName();
        try
        {
          PostgreSqlObjectsInstaller.Install(connection, freshSchemaName);
          List<string> expectedColumns = GetColumns(connection, freshSchemaName);
          List<string> expectedIndexes = GetIndexes(connection, freshSchemaName);

          PostgreSqlObjectsInstaller.Install(connection, replayedSchemaName);

          // Every migration has to be replayable: no matter which version is recorded, running the
          // installer again has to bring the schema up to the latest version without failing on the
          // objects that are already there.
          for (int staleVersion = 3; staleVersion < ExpectedSchemaVersion; staleVersion++)
          {
            connection.Execute($@"UPDATE ""{replayedSchemaName}"".""schema"" SET ""version"" = @Version",
              new { Version = staleVersion });

            PostgreSqlObjectsInstaller.Install(connection, replayedSchemaName);

            Assert.Equal(ExpectedSchemaVersion, GetSchemaVersion(connection, replayedSchemaName));
            Assert.Equal(expectedColumns, GetColumns(connection, replayedSchemaName));
            Assert.Equal(expectedIndexes, GetIndexes(connection, replayedSchemaName));
          }
        }
        finally
        {
          DropSchema(connection, freshSchemaName);
          DropSchema(connection, replayedSchemaName);
        }
      });
    }

    [Fact]
    public void InstallingSchemaShouldCreateIndexOnSetKeyAndId()
    {
      UseSchema((connection, schemaName) => {
        PostgreSqlObjectsInstaller.Install(connection, schemaName);

        Assert.Contains("set.ix_hangfire_set_key_id CREATE INDEX ix_hangfire_set_key_id ON set USING btree (key, id)",
          GetIndexes(connection, schemaName));
      });
    }

    private static int GetSchemaVersion(NpgsqlConnection connection, string schemaName)
    {
      return connection.QuerySingle<int>($@"SELECT ""version"" FROM ""{schemaName}"".""schema""");
    }

    private static List<string> GetColumns(NpgsqlConnection connection, string schemaName)
    {
      string query = @"
        SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable
        FROM information_schema.columns
        WHERE table_schema = @SchemaName
        ORDER BY 1
      ";

      return new List<string>(connection.Query<string>(query, new { SchemaName = schemaName }));
    }

    private static List<string> GetIndexes(NpgsqlConnection connection, string schemaName)
    {
      string query = @"
        SELECT tablename || '.' || indexname || ' ' || replace(indexdef, quote_ident(schemaname) || '.', '')
        FROM pg_indexes
        WHERE schemaname = @SchemaName
        ORDER BY 1
      ";

      return new List<string>(connection.Query<string>(query, new { SchemaName = schemaName }));
    }

    private static string CreateSchemaName()
    {
      return "hangfire_tests_" + Guid.NewGuid().ToString().Replace("-", "_").ToLower(CultureInfo.InvariantCulture);
    }

    private static void DropSchema(NpgsqlConnection connection, string schemaName)
    {
      connection.Execute($@"DROP SCHEMA IF EXISTS ""{schemaName}"" CASCADE;");
    }

    private static void UseSchema(Action<NpgsqlConnection, string> action)
    {
      UseConnection(connection => {
        string schemaName = CreateSchemaName();
        try
        {
          action(connection, schemaName);
        }
        finally
        {
          DropSchema(connection, schemaName);
        }
      });
    }

    private static void UseConnection(Action<NpgsqlConnection> action)
    {
      using NpgsqlConnection connection = ConnectionUtils.CreateConnection();
      action(connection);
    }
  }
}

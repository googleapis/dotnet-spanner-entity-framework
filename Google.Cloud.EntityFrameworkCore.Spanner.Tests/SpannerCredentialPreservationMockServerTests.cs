// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using Google.Cloud.EntityFrameworkCore.Spanner.Extensions;
using Google.Cloud.EntityFrameworkCore.Spanner.Extensions.Internal;
using Google.Cloud.EntityFrameworkCore.Spanner.Storage.Internal;
using Google.Cloud.Spanner.Admin.Database.V1;
using Google.Cloud.Spanner.Data;
using Google.Cloud.Spanner.V1;
using Grpc.Core;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;
using Xunit;
using TypeCode = Google.Cloud.Spanner.V1.TypeCode;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Tests
{
#pragma warning disable EF1001
    [CollectionDefinition(nameof(SpannerCredentialPreservationTestCollection), DisableParallelization = true)]
    public class SpannerCredentialPreservationTestCollection
    {
    }

    /// <summary>
    /// Mock-server tests verifying that caller-supplied credentials on <see cref="SpannerConnection"/>
    /// are preserved during database creation/deletion (EnsureCreated/EnsureDeleted) and that database
    /// model validation never silently falls back to Application Default Credentials (ADC).
    /// These tests run in a non-parallel collection because they toggle the process-wide
    /// <see cref="SpannerModelValidationConnectionProvider.Instance"/> singleton.
    /// </summary>
    [Collection(nameof(SpannerCredentialPreservationTestCollection))]
    public class SpannerCredentialPreservationMockServerTests : IClassFixture<SpannerMockServerFixture>, IDisposable
    {
        private readonly SpannerMockServerFixture _fixture;
        private readonly bool _previousValidationEnabled;

        public SpannerCredentialPreservationMockServerTests(SpannerMockServerFixture fixture)
        {
            _fixture = fixture;
            _fixture.SpannerMock.Reset();
            _fixture.DatabaseAdminMock.Reset();
            _previousValidationEnabled = SpannerModelValidationConnectionProvider.Instance.IsDatabaseModelValidationEnabled;
            SpannerModelValidationConnectionProvider.Instance.Reset();
            SpannerModelValidationConnectionProvider.Instance.EnableDatabaseModelValidation(true);
        }

        public void Dispose()
        {
            SpannerModelValidationConnectionProvider.Instance.Reset();
            SpannerModelValidationConnectionProvider.Instance.EnableDatabaseModelValidation(_previousValidationEnabled);
        }

        private string ConnectionString => $"Data Source=projects/p1/instances/i1/databases/d1;Host={_fixture.Host};Port={_fixture.Port}";

        public class SampleEntity
        {
            public long Id { get; set; }
            public string Name { get; set; }
        }

        private sealed class SampleTestDbContext : DbContext
        {
            public SampleTestDbContext(DbContextOptions options)
                : base(options)
            {
            }

            public DbSet<SampleEntity> Items { get; set; }
        }

        private static ServiceProvider CreateFreshServiceProvider()
            => new ServiceCollection().AddEntityFrameworkSpanner().BuildServiceProvider();

        [Fact]
        public void EnsureCreatedAndEnsureDeleted_WithSpannerConnectionAndChannelCredentials_UseCallerCredentials()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            using var db = new SampleTestDbContext(options);
            Assert.True(db.Database.EnsureCreated());

            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<CreateDatabaseRequest>(request),
                request =>
                {
                    var update = Assert.IsType<UpdateDatabaseDdlRequest>(request);
                    Assert.Single(update.Statements);
                });

            // Verify the caller's connection remains usable for subsequent queries.
            _fixture.SpannerMock.AddOrUpdateStatementResult(
                $"SELECT `i`.`Id`, `i`.`Name`{Environment.NewLine}FROM `Items` AS `i`",
                StatementResult.CreateResultSet(
                    new List<Tuple<TypeCode, string>>
                    {
                        Tuple.Create(TypeCode.Int64, "Id"),
                        Tuple.Create(TypeCode.String, "Name"),
                    },
                    new List<object[]>()));
            Assert.Empty(db.Items.ToList());

            _fixture.DatabaseAdminMock.Reset();
            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());

            Assert.True(db.Database.EnsureDeleted());
            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<DropDatabaseRequest>(request));
        }

        [Fact]
        public async Task EnsureCreatedAsyncAndEnsureDeletedAsync_WithSpannerConnectionAndChannelCredentials_UseCallerCredentials()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            await using var db = new SampleTestDbContext(options);
            Assert.True(await db.Database.EnsureCreatedAsync(cancellationToken));

            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<CreateDatabaseRequest>(request),
                request =>
                {
                    var update = Assert.IsType<UpdateDatabaseDdlRequest>(request);
                    Assert.Single(update.Statements);
                });

            // Verify the caller's connection remains usable for subsequent queries.
            _fixture.SpannerMock.AddOrUpdateStatementResult(
                $"SELECT `i`.`Id`, `i`.`Name`{Environment.NewLine}FROM `Items` AS `i`",
                StatementResult.CreateResultSet(
                    new List<Tuple<TypeCode, string>>
                    {
                        Tuple.Create(TypeCode.Int64, "Id"),
                        Tuple.Create(TypeCode.String, "Name"),
                    },
                    new List<object[]>()));
            Assert.Empty(await db.Items.ToListAsync(cancellationToken));

            _fixture.DatabaseAdminMock.Reset();
            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());

            Assert.True(await db.Database.EnsureDeletedAsync(cancellationToken));
            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<DropDatabaseRequest>(request));
        }

        [Fact]
        public void EnsureCreatedAndEnsureDeleted_WithConnectionStringAndChannelCredentials_UseCallerCredentials()
        {
            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            using var db = new SampleTestDbContext(options);
            Assert.True(db.Database.EnsureCreated());

            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<CreateDatabaseRequest>(request),
                request =>
                {
                    var update = Assert.IsType<UpdateDatabaseDdlRequest>(request);
                    Assert.Single(update.Statements);
                });

            _fixture.DatabaseAdminMock.Reset();
            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());

            Assert.True(db.Database.EnsureDeleted());
            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<DropDatabaseRequest>(request));
        }

        [Fact]
        public async Task EnsureCreatedAsyncAndEnsureDeletedAsync_WithConnectionStringAndChannelCredentials_UseCallerCredentials()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            await using var db = new SampleTestDbContext(options);
            Assert.True(await db.Database.EnsureCreatedAsync(cancellationToken));

            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<CreateDatabaseRequest>(request),
                request =>
                {
                    var update = Assert.IsType<UpdateDatabaseDdlRequest>(request);
                    Assert.Single(update.Statements);
                });

            _fixture.DatabaseAdminMock.Reset();
            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());

            Assert.True(await db.Database.EnsureDeletedAsync(cancellationToken));
            Assert.Collection(
                _fixture.DatabaseAdminMock.Requests,
                request => Assert.IsType<DropDatabaseRequest>(request));
        }

        [Fact]
        public void ModelValidation_WithSpannerConnectionAndChannelCredentials_SkipsDatabaseValidation()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            using var validationConnection = SpannerModelValidationConnectionProvider.Instance.GetConnection();
            Assert.Null(validationConnection);

            using var db = new SampleTestDbContext(options);
            var entityType = db.Model.FindEntityType(typeof(SampleEntity));
            Assert.NotNull(entityType);

            var executeSqlRequests = _fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
            Assert.Empty(executeSqlRequests);
        }

        [Fact]
        public void ModelValidation_WithConnectionStringThenSpannerConnection_InvalidatesValidationProvider()
        {
            using var serviceProvider1 = CreateFreshServiceProvider();
            new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider1)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure);

            using (var initialValidationConnection = SpannerModelValidationConnectionProvider.Instance.GetConnection())
            {
                Assert.NotNull(initialValidationConnection);
            }

            using var externalConnection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            using var serviceProvider2 = CreateFreshServiceProvider();
            var options2 = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider2)
                .UseSpanner(externalConnection)
                .Options;

            using var postExternalValidationConnection = SpannerModelValidationConnectionProvider.Instance.GetConnection();
            Assert.Null(postExternalValidationConnection);

            using var db = new SampleTestDbContext(options2);
            var entityType = db.Model.FindEntityType(typeof(SampleEntity));
            Assert.NotNull(entityType);

            var executeSqlRequests = _fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
            Assert.Empty(executeSqlRequests);
        }

        [Fact]
        public void ModelValidation_WithConnectionStringAndChannelCredentials_QueriesDatabaseWithProvidedCredentials()
        {
            var validationQuery = @"SELECT I.TABLE_NAME, I.INDEX_NAME, C.COLUMN_NAME 
                                    FROM INFORMATION_SCHEMA.INDEXES I
                                    INNER JOIN INFORMATION_SCHEMA.INDEX_COLUMNS C ON
		                                    I.TABLE_CATALOG = C.TABLE_CATALOG AND
		                                    I.TABLE_SCHEMA = C.TABLE_SCHEMA AND
		                                    I.TABLE_NAME = C.TABLE_NAME AND
		                                    I.INDEX_NAME = C.INDEX_NAME
                                    WHERE I.TABLE_CATALOG = ''
                                      AND I.TABLE_SCHEMA = ''
                                      AND I.IS_UNIQUE = TRUE
                                      AND I.IS_NULL_FILTERED = FALSE
                                    ORDER BY I.TABLE_CATALOG, I.TABLE_SCHEMA, I.TABLE_NAME, I.INDEX_NAME, C.ORDINAL_POSITION";
            _fixture.SpannerMock.AddOrUpdateStatementResult(
                validationQuery,
                StatementResult.CreateResultSet(
                    new List<Tuple<TypeCode, string>>
                    {
                        Tuple.Create(TypeCode.String, "TABLE_NAME"),
                        Tuple.Create(TypeCode.String, "INDEX_NAME"),
                        Tuple.Create(TypeCode.String, "COLUMN_NAME"),
                    },
                    new List<object[]>
                    {
                        new object[] { "Items", "PRIMARY_KEY", "Id" },
                    }));

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure)
                .Options;

            using var db = new SampleTestDbContext(options);
            var entityType = db.Model.FindEntityType(typeof(SampleEntity));
            Assert.NotNull(entityType);

            var validationRequest = Assert.Single(
                _fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>(),
                request => request.Sql.Contains("INFORMATION_SCHEMA.INDEXES", StringComparison.Ordinal));
            Assert.Equal(validationQuery, validationRequest.Sql);
        }

        [Fact]
        public void ModelValidation_WithConflictingHostsOnSameDatabase_SkipsDatabaseValidation()
        {
            using var serviceProvider1 = CreateFreshServiceProvider();
            new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider1)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure);

            using var serviceProvider2 = CreateFreshServiceProvider();
            var conflictingConnectionString = $"Data Source=projects/p1/instances/i1/databases/d1;Host=otherhost;Port={_fixture.Port}";
            var options2 = new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider2)
                .UseSpanner(conflictingConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure)
                .Options;

            using var validationConnection = SpannerModelValidationConnectionProvider.Instance.GetConnection();
            Assert.Null(validationConnection);

            using var db = new SampleTestDbContext(options2);
            var entityType = db.Model.FindEntityType(typeof(SampleEntity));
            Assert.NotNull(entityType);

            var executeSqlRequests = _fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
            Assert.Empty(executeSqlRequests);
        }

        [Fact]
        public void ModelValidation_WithConflictingCredentialsOnSameDatabase_SkipsDatabaseValidation()
        {
            using var serviceProvider1 = CreateFreshServiceProvider();
            new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider1)
                .UseSpanner(ConnectionString, spannerOptionsAction: null, ChannelCredentials.Insecure);

            using var serviceProvider2 = CreateFreshServiceProvider();
            var options2 = new DbContextOptionsBuilder()
                .UseInternalServiceProvider(serviceProvider2)
                .UseSpanner(ConnectionString)
                .Options;

            using var validationConnection = SpannerModelValidationConnectionProvider.Instance.GetConnection();
            Assert.Null(validationConnection);

            using var db = new SampleTestDbContext(options2);
            var entityType = db.Model.FindEntityType(typeof(SampleEntity));
            Assert.NotNull(entityType);

            var executeSqlRequests = _fixture.SpannerMock.Requests.OfType<ExecuteSqlRequest>().ToList();
            Assert.Empty(executeSqlRequests);
        }

        [Fact]
        public void EnsureCreatedAndEnsureDeleted_WithAlreadyOpenSpannerConnection_PreservesOpenState()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            connection.Open();
            Assert.Equal(ConnectionState.Open, connection.State);

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            using var db = new SampleTestDbContext(options);
            Assert.True(db.Database.EnsureCreated());
            Assert.Equal(ConnectionState.Open, connection.State);

            using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                Assert.Same(connection, Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection).SpannerConnection);
                masterConnection.Open();
                masterConnection.Close();
            }
            Assert.Equal(ConnectionState.Open, connection.State);

            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());
            Assert.True(db.Database.EnsureDeleted());
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public async Task EnsureCreatedAsyncAndEnsureDeletedAsync_WithAlreadyOpenSpannerConnection_PreservesOpenState()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            await connection.OpenAsync(cancellationToken);
            Assert.Equal(ConnectionState.Open, connection.State);

            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            _fixture.SpannerMock.AddOrUpdateStatementResult(
                "SELECT 1",
                StatementResult.CreateException(MockSpannerService.CreateDatabaseNotFoundException("d1")));

            await using var db = new SampleTestDbContext(options);
            Assert.True(await db.Database.EnsureCreatedAsync(cancellationToken));
            Assert.Equal(ConnectionState.Open, connection.State);

            await using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                Assert.Same(connection, Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection).SpannerConnection);
                await masterConnection.OpenAsync(cancellationToken);
                await masterConnection.CloseAsync();
            }
            Assert.Equal(ConnectionState.Open, connection.State);

            _fixture.SpannerMock.AddOrUpdateStatementResult("SELECT 1", StatementResult.CreateSelect1ResultSet());
            Assert.True(await db.Database.EnsureDeletedAsync(cancellationToken));
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public void CreateMasterConnection_WhenClosedSharedConnectionOpenedByMaster_ClosesOnDispose()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection;
            using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                masterConnection.Open();
                Assert.Equal(ConnectionState.Open, connection.State);
            }

            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Closed, connection.State);
        }

        [Fact]
        public async Task CreateMasterConnection_WhenClosedSharedConnectionOpenedByMaster_ClosesOnDisposeAsync()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            await using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection;
            await using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                await masterConnection.OpenAsync(cancellationToken);
                Assert.Equal(ConnectionState.Open, connection.State);
            }

            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Closed, connection.State);
        }

        [Fact]
        public void CreateMasterConnection_WhenClosedSharedConnectionOpenedAndClosedByMasterThenOpenedExternally_PreservesOpenStateOnDispose()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection;
            using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                masterConnection.Open();
                Assert.Equal(ConnectionState.Open, connection.State);

                masterConnection.Close();
                Assert.Equal(ConnectionState.Closed, connection.State);

                connection.Open();
                Assert.Equal(ConnectionState.Open, connection.State);
            }

            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public async Task CreateMasterConnection_WhenClosedSharedConnectionOpenedAndClosedByMasterThenOpenedExternally_PreservesOpenStateOnDisposeAsync()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            await using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection;
            await using (var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection())
            {
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                await masterConnection.OpenAsync(cancellationToken);
                Assert.Equal(ConnectionState.Open, connection.State);

                await masterConnection.CloseAsync();
                Assert.Equal(ConnectionState.Closed, connection.State);

                await connection.OpenAsync(cancellationToken);
                Assert.Equal(ConnectionState.Open, connection.State);
            }

            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public void CreateMasterConnection_WithAlreadyOpenSpannerConnection_PreservesOpenStateOnException()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            connection.Open();
            Assert.Equal(ConnectionState.Open, connection.State);

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection = null;

            void Execute()
            {
                using var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection();
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                masterConnection.Open();
                throw new InvalidOperationException("Simulated failure");
            }

            Assert.Throws<InvalidOperationException>(Execute);

            Assert.NotNull(masterDbConnection);
            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public async Task CreateMasterConnection_WithAlreadyOpenSpannerConnection_PreservesOpenStateOnExceptionAsync()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            await connection.OpenAsync(cancellationToken);
            Assert.Equal(ConnectionState.Open, connection.State);

            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            await using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection = null;

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await using var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection();
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                await masterConnection.OpenAsync(cancellationToken);
                throw new InvalidOperationException("Simulated failure");
            });

            Assert.NotNull(masterDbConnection);
            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
        }

        [Fact]
        public void CreateMasterConnection_WhenClosedSharedConnectionOpenedByMaster_ClosesOnException()
        {
            using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection = null;

            void Execute()
            {
                using var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection();
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                masterConnection.Open();
                Assert.Equal(ConnectionState.Open, connection.State);
                throw new InvalidOperationException("Simulated failure");
            }

            Assert.Throws<InvalidOperationException>(Execute);

            Assert.NotNull(masterDbConnection);
            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Closed, connection.State);
        }

        [Fact]
        public async Task CreateMasterConnection_WhenClosedSharedConnectionOpenedByMaster_ClosesOnExceptionAsync()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var connection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            Assert.Equal(ConnectionState.Closed, connection.State);

            await using var serviceProvider = CreateFreshServiceProvider();
            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseInternalServiceProvider(serviceProvider)
                .UseSpanner(connection)
                .Options;

            await using var db = new SampleTestDbContext(options);
            SpannerRetriableConnection masterDbConnection = null;

            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await using var masterConnection = db.GetService<ISpannerRelationalConnection>().CreateMasterConnection();
                masterDbConnection = Assert.IsType<SpannerRetriableConnection>(masterConnection.DbConnection);
                await masterConnection.OpenAsync(cancellationToken);
                Assert.Equal(ConnectionState.Open, connection.State);
                throw new InvalidOperationException("Simulated failure");
            });

            Assert.NotNull(masterDbConnection);
            Assert.True(masterDbConnection.IsDisposed);
            Assert.Equal(ConnectionState.Closed, connection.State);
        }

        [Fact]
        public void SpannerRetriableConnection_OwnsConnectionDeterminesUnderlyingCloseOnDispose()
        {
            using var callerOwnedConnection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            callerOwnedConnection.Open();
            Assert.Equal(ConnectionState.Open, callerOwnedConnection.State);

            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseSpanner(callerOwnedConnection)
                .Options;
            using (var db = new SampleTestDbContext(options))
            {
                var dbConnection = Assert.IsType<SpannerRetriableConnection>(db.Database.GetDbConnection());
                dbConnection.Dispose();
                Assert.True(dbConnection.IsDisposed);
                Assert.Equal(ConnectionState.Open, callerOwnedConnection.State);
            }

            using var ownedInnerConnection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            ownedInnerConnection.Open();
            Assert.Equal(ConnectionState.Open, ownedInnerConnection.State);

            var owningWrapper = new SpannerRetriableConnection(ownedInnerConnection);
            owningWrapper.Dispose();
            Assert.True(owningWrapper.IsDisposed);
            Assert.Equal(ConnectionState.Closed, ownedInnerConnection.State);
        }

        [Fact]
        public async Task SpannerRetriableConnection_OwnsConnectionDeterminesUnderlyingCloseOnDisposeAsync()
        {
            var cancellationToken = TestContext.Current.CancellationToken;
            await using var callerOwnedConnection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            await callerOwnedConnection.OpenAsync(cancellationToken);
            Assert.Equal(ConnectionState.Open, callerOwnedConnection.State);

            var options = new DbContextOptionsBuilder<SampleTestDbContext>()
                .UseSpanner(callerOwnedConnection)
                .Options;
            await using (var db = new SampleTestDbContext(options))
            {
                var dbConnection = Assert.IsType<SpannerRetriableConnection>(db.Database.GetDbConnection());
                await dbConnection.DisposeAsync();
                Assert.True(dbConnection.IsDisposed);
                Assert.Equal(ConnectionState.Open, callerOwnedConnection.State);
            }

            await using var ownedInnerConnection = new SpannerConnection(ConnectionString, ChannelCredentials.Insecure);
            await ownedInnerConnection.OpenAsync(cancellationToken);
            Assert.Equal(ConnectionState.Open, ownedInnerConnection.State);

            var owningWrapper = new SpannerRetriableConnection(ownedInnerConnection);
            await owningWrapper.DisposeAsync();
            Assert.True(owningWrapper.IsDisposed);
            Assert.Equal(ConnectionState.Closed, ownedInnerConnection.State);
        }
    }
#pragma warning restore EF1001
}

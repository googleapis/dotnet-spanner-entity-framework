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

using Google.Cloud.EntityFrameworkCore.Spanner.Extensions.Internal;
using Google.Cloud.Spanner.Data;
using Grpc.Core;
using System;
using Xunit;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Tests.Extensions
{
#pragma warning disable EF1001
    /// <summary>
    /// Unit tests for <see cref="SpannerModelValidationConnectionProvider"/> verifying that database
    /// model validation only stays active when all registered contexts use the same database,
    /// equivalent connection settings, and matching <see cref="ChannelCredentials"/>, and safely
    /// invalidates otherwise (or when an external <see cref="SpannerConnection"/> is used) to
    /// prevent credential confusion across contexts.
    /// </summary>
    public class SpannerModelValidationConnectionProviderTest
    {
        private const string BaseConnectionString = "Data Source=projects/p1/instances/i1/databases/d1";
        private const string NormalizedBaseConnectionString = "data source=projects/p1/instances/i1/databases/d1";

        [Fact]
        public void GetConnection_BeforeRegistration_ReturnsNull()
        {
            var provider = new SpannerModelValidationConnectionProvider();

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_SameDatabaseAndCredentials_PreservesConnection()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.NotNull(connection);
            Assert.Equal(NormalizedBaseConnectionString, connection.ConnectionString);
            Assert.Equal("d1", connection.Database);
        }

        [Fact]
        public void SetConnectionString_EquivalentConnectionStringWithReorderedKeys_PreservesConnection()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString($"{BaseConnectionString};Host=localhost;Port=9010", ChannelCredentials.Insecure);
            provider.SetConnectionString($"{BaseConnectionString};Port=9010;Host=localhost", ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.NotNull(connection);
            Assert.Equal("data source=projects/p1/instances/i1/databases/d1;host=localhost;port=9010", connection.ConnectionString);
        }

        [Fact]
        public void SetConnectionString_DifferentDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            provider.SetConnectionString("Data Source=projects/p1/instances/i1/databases/d2", ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_DifferentChannelCredentialsOnSameDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            provider.SetConnectionString(BaseConnectionString, channelCredentials: null);

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_NullThenNonNullChannelCredentialsOnSameDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, channelCredentials: null);
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_DistinctChannelCredentialInstancesOnSameDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, new SslCredentials());
            provider.SetConnectionString(BaseConnectionString, new SslCredentials());

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_DifferentHostOnSameDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString($"{BaseConnectionString};Host=localhost;Port=9010", ChannelCredentials.Insecure);
            provider.SetConnectionString($"{BaseConnectionString};Host=otherhost;Port=9010", ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_DifferentCredentialFileOnSameDatabase_Invalidates()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString($"{BaseConnectionString};CredentialFile=/path/one.json");
            provider.SetConnectionString($"{BaseConnectionString};CredentialFile=/path/two.json");

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void SetConnectionString_MissingDatabaseInitially_DoesNotPreventValidRegistration()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString("Data Source=projects/p1/instances/i1");
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);

            using var connection = provider.GetConnection();
            Assert.NotNull(connection);
            Assert.Equal(NormalizedBaseConnectionString, connection.ConnectionString);
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        [InlineData("Data Source=projects/p1/instances/i1")]
        public void SetConnectionString_MissingDatabaseAfterValidRegistration_Invalidates(string connectionString)
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            provider.SetConnectionString(connectionString);

            using var connection = provider.GetConnection();
            Assert.Null(connection);
        }

        [Fact]
        public void EnableDatabaseModelValidation_ToggleControlsGetConnection_AndResetPreservesDisabledState()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);

            provider.EnableDatabaseModelValidation(false);
            using (var disabledConnection = provider.GetConnection())
            {
                Assert.Null(disabledConnection);
            }

            provider.EnableDatabaseModelValidation(true);
            using (var reenabledConnection = provider.GetConnection())
            {
                Assert.NotNull(reenabledConnection);
            }

            provider.EnableDatabaseModelValidation(false);
            provider.Reset();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            using var connectionAfterReset = provider.GetConnection();
            Assert.Null(connectionAfterReset);
        }

        [Fact]
        public void Invalidate_ClearsConnectionAndStaysInvalidatedAcrossEnableAndRegistrationUntilReset()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            using (var initialConnection = provider.GetConnection())
            {
                Assert.NotNull(initialConnection);
            }

            provider.Invalidate();
            provider.EnableDatabaseModelValidation(true);
            using (var invalidatedConnection = provider.GetConnection())
            {
                Assert.Null(invalidatedConnection);
            }

            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            using (var stillInvalidatedConnection = provider.GetConnection())
            {
                Assert.Null(stillInvalidatedConnection);
            }

            provider.Reset();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);
            using var restoredConnection = provider.GetConnection();
            Assert.NotNull(restoredConnection);
            Assert.Equal(NormalizedBaseConnectionString, restoredConnection.ConnectionString);
        }

        [Fact]
        public void SetConnectionString_InvalidSyntaxAfterValidRegistration_PropagatesExceptionAndPreservesRegisteredConnection()
        {
            var provider = new SpannerModelValidationConnectionProvider();
            provider.SetConnectionString(BaseConnectionString, ChannelCredentials.Insecure);

            Assert.Throws<ArgumentException>(() => provider.SetConnectionString("invalid"));

            using var connection = provider.GetConnection();
            Assert.NotNull(connection);
            Assert.Equal(NormalizedBaseConnectionString, connection.ConnectionString);
            Assert.Equal("d1", connection.Database);
        }
    }
#pragma warning restore EF1001
}

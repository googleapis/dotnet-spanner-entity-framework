// Copyright 2021, Google Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using Google.Cloud.Spanner.Data;
using Grpc.Core;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Extensions.Internal
{
    /// <summary>
    /// ModelValidationConnectionProvider is registered as a singleton service that provides a
    /// connection to the Spanner database that is used with Entity Framework. This provider will only
    /// return a connection as long as the application is only connecting to one database. If the
    /// application uses Entity Framework to connect to multiple different Spanner databases, the provider will
    /// return null.
    /// 
    /// The connection that is returned by this provider can be used by the SpannerModelValidator
    /// to check the entity model that is used against the database to check for common misconfigurations.
    /// 
    /// Call <see cref="EnableDatabaseModelValidation(bool)"/> to disable
    /// model validation against the actual database.
    /// </summary>
    public class SpannerModelValidationConnectionProvider
    {
        /// <summary>
        /// The singleton instance of the connection provider for model validation.
        /// </summary>
        public static readonly SpannerModelValidationConnectionProvider Instance = new SpannerModelValidationConnectionProvider();

        private readonly object _lck = new object();
        private bool _enabled = true;
        private bool _isInvalidated;
        private string _connectionString;
        private ChannelCredentials _channelCredentials;
        private SpannerConnectionStringBuilder _connectionStringBuilder;

        // Internal so unit tests can construct isolated instances without mutating the static Instance.
        internal SpannerModelValidationConnectionProvider()
        {
        }

        /// <summary>
        /// Enables or disables model validation against an actual database. Model validation is automatically
        /// disabled during migrations that are executed through Entity Framework. Disable model validation
        /// manually if you are experiencing validation failures during manual DDL updates or other manual
        /// migrations of your database.
        /// </summary>
        /// <param name="enable"></param>
        public void EnableDatabaseModelValidation(bool enable)
        {
            lock (_lck)
            {
                _enabled = enable;
            }
        }

        internal bool IsDatabaseModelValidationEnabled
        {
            get
            {
                lock (_lck)
                {
                    return _enabled;
                }
            }
        }

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// 
        /// Resets the connection provider to its initial state. This will (re-)enable model validation against
        /// an actual database. Calling this in a multi-threaded environment that accesses multiple different Spanner
        /// databases can cause random validation errors.
        /// </summary>
        public void Reset()
        {
            lock (_lck)
            {
                InvalidateLocked();
                _isInvalidated = false;
            }
        }

        // Marks database validation unavailable until Reset() is called, without altering the user-controlled
        // _enabled flag. Used when credentials cannot be extracted (external SpannerConnection) or conflict.
        internal void Invalidate()
        {
            lock (_lck)
            {
                InvalidateLocked();
            }
        }

        private void InvalidateLocked()
        {
            _connectionString = null;
            _channelCredentials = null;
            _connectionStringBuilder = null;
            _isInvalidated = true;
        }

        internal SpannerConnection GetConnection()
        {
            lock (_lck)
            {
                return !_enabled || _isInvalidated || _connectionString == null
                    ? null
                    : new SpannerConnection(_connectionString, _channelCredentials);
            }
        }

        internal void SetConnectionString(string value, ChannelCredentials channelCredentials = null)
        {
            lock (_lck)
            {
                if (_isInvalidated)
                {
                    // This means that the provider has already seen incompatible connection configurations
                    // or an external SpannerConnection whose credentials cannot be safely extracted.
                    return;
                }

                if (string.IsNullOrEmpty(value))
                {
                    if (_connectionStringBuilder != null)
                    {
                        InvalidateLocked();
                    }
                    return;
                }

                var builder = new SpannerConnectionStringBuilder(value);
                // Ignore initial connection strings without a valid database, but invalidate if a
                // different valid database was already registered so the new context cannot borrow it.
                if (builder.DatabaseName == null)
                {
                    if (_connectionStringBuilder != null)
                    {
                        InvalidateLocked();
                    }
                    return;
                }
                // Check if this is the first valid connection string that has been set.
                // If so, register this as THE connection string and use that for validation.
                if (_connectionStringBuilder == null)
                {
                    // This is the first valid connection string.
                    _connectionStringBuilder = builder;
                    _connectionString = value;
                    _channelCredentials = channelCredentials;
                    return;
                }
                // Comparing only DatabaseName is insufficient: two contexts targeting the same database
                // may use different endpoints (e.g. emulator vs production) or different ChannelCredentials.
                // Require equivalent connection settings and matching credentials to keep validation active.
                if (!builder.DatabaseName.Equals(_connectionStringBuilder.DatabaseName)
                    || !builder.EquivalentTo(_connectionStringBuilder)
                    || !Equals(_channelCredentials, channelCredentials))
                {
                    // It is no longer safe to validate against the database, as there is no guarantee that
                    // the order of validation will match the order of calling UseSpanner.
                    InvalidateLocked();
                }
            }
        }
    }
}

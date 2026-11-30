// Copyright 2020, Google Inc. All rights reserved.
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

using Google.Api.Gax;
using Google.Cloud.EntityFrameworkCore.Spanner.Extensions;
using Google.Cloud.Spanner.Data;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Text;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Infrastructure.Internal
{
    /// <summary>
    /// This is internal functionality and not intended for public use.
    /// </summary>
    public class SpannerOptionsExtension : RelationalOptionsExtension
    {
        private DbContextOptionsExtensionInfo _info;

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        public SpannerOptionsExtension()
        {
        }

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        protected SpannerOptionsExtension(SpannerOptionsExtension original)
            : base(original)
        {
            _info = original._info;
            DdlExecutionStrategy = original.DdlExecutionStrategy;
            MutationUsage = original.MutationUsage;
            ConnectionStringBuilder = original.ConnectionStringBuilder;
        }

        public override DbContextOptionsExtensionInfo Info => _info ??= new ExtensionInfo(this);

        public override int? MinBatchSize => 2;

        public DdlExecutionStrategy DdlExecutionStrategy { get; private set; } = DdlExecutionStrategy.BlockUntilCompleted;

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        public MutationUsage MutationUsage { get; private set; } = MutationUsage.ImplicitTransactions;

        internal SpannerConnectionStringBuilder ConnectionStringBuilder { get; private set; }

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        public SpannerOptionsExtension WithDdlExecutionStrategy(DdlExecutionStrategy ddlExecutionStrategy)
        {
            SpannerOptionsExtension clone = (SpannerOptionsExtension)Clone();
            clone.DdlExecutionStrategy = ddlExecutionStrategy;
            return clone;
        }

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        public SpannerOptionsExtension WithMutationUsage(MutationUsage mutationUsage)
        {
            SpannerOptionsExtension clone = (SpannerOptionsExtension)Clone();
            clone.MutationUsage = mutationUsage;
            return clone;
        }

        /// <inheritdoc />
        public override RelationalOptionsExtension WithConnectionString(string connectionString)
        {
            var clone = (SpannerOptionsExtension)base.WithConnectionString(connectionString);
            clone.ConnectionStringBuilder = null;
            return clone;
        }

        /// <inheritdoc />
        public override RelationalOptionsExtension WithConnection(DbConnection connection)
        {
            var clone = (SpannerOptionsExtension)base.WithConnection(connection);
            clone.ConnectionStringBuilder = null;
            return clone;
        }

        /// <inheritdoc />
        public override RelationalOptionsExtension WithConnection(DbConnection connection, bool owned)
        {
            var clone = (SpannerOptionsExtension)base.WithConnection(connection, owned);
            clone.ConnectionStringBuilder = null;
            return clone;
        }

        internal SpannerOptionsExtension WithConnectionStringBuilder(SpannerConnectionStringBuilder builder)
        {
            var clone = (SpannerOptionsExtension)base.WithConnectionString(builder?.ConnectionString);
            clone.ConnectionStringBuilder = builder;
            return clone;
        }

        /// <summary>
        /// This is internal functionality and not intended for public use.
        /// </summary>
        protected override RelationalOptionsExtension Clone()
            => new SpannerOptionsExtension(this);

        /// <inheritdoc />
        public override void ApplyServices(IServiceCollection services)
        {
            GaxPreconditions.CheckNotNull(services, nameof(services));
            services.AddEntityFrameworkSpanner();
        }

        private sealed class ExtensionInfo : RelationalExtensionInfo
        {
            private int? _serviceProviderHash;
            private string _logFragment;

            public ExtensionInfo(IDbContextOptionsExtension extension)
                : base(extension)
            {
            }

            public override bool IsDatabaseProvider => true;

            public override string LogFragment
            {
                get
                {
                    if (_logFragment != null)
                        return _logFragment;

                    var builder = new StringBuilder(base.LogFragment);

                    return _logFragment = builder.ToString();
                }
            }

            public override int GetServiceProviderHashCode()
            {
                if (_serviceProviderHash == null)
                {
                    _serviceProviderHash = (base.GetServiceProviderHashCode() * 397) ^ 0;
                }

                return _serviceProviderHash.Value;
            }

            public override void PopulateDebugInfo(IDictionary<string, string> debugInfo)
                            => debugInfo["Spanner: "] = (0L).ToString(CultureInfo.InvariantCulture);
        }
    }
}

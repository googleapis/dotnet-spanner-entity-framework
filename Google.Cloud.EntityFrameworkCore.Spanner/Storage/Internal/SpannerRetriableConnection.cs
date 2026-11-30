// Copyright 2021 Google LLC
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

using Google.Api.Gax;
using Google.Cloud.Spanner.Data;
using System;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;

namespace Google.Cloud.EntityFrameworkCore.Spanner.Storage.Internal
{
    /// <summary>
    /// This is internal functionality and not intended for public use.
    /// Wrapper around a SpannerConnection that can create transactions that can be
    /// retried without the need to define the transaction as a function or action.
    /// 
    /// Transactions can only be retried if these return the same results during a
    /// retry as during the initial attempt.
    /// </summary>
    public class SpannerRetriableConnection : DbConnection
    {
        private readonly bool _ownsConnection;
        private bool _disposed;

        // TODO: Consider whether this could be made internal
        public SpannerRetriableConnection(SpannerConnection connection)
            : this(connection, ownsConnection: true)
        {
        }

        // Used by master connections to wrap a caller-supplied SpannerConnection (preserving credentials
        // and builder settings) without taking ownership of its disposal lifecycle.
        internal SpannerRetriableConnection(SpannerConnection connection, bool ownsConnection)
        {
            SpannerConnection = connection;
            _ownsConnection = ownsConnection;
        }

        protected override void Dispose(bool disposing)
        {
            if (_disposed)
            {
                return;
            }
            if (disposing && _ownsConnection)
            {
                SpannerConnection.Dispose();
            }
            _disposed = true;
            base.Dispose(disposing);
        }

        internal SpannerConnection SpannerConnection { get; private set; }

        internal bool IsDisposed => _disposed;

        /// <inheritdoc/>
        public override string ConnectionString { get => SpannerConnection.ConnectionString; set => SpannerConnection.ConnectionString = value; }

        /// <inheritdoc/>
        public override string Database => SpannerConnection.Database;

        /// <inheritdoc/>
        public override string DataSource => SpannerConnection.DataSource;

        /// <inheritdoc/>
        public override string ServerVersion => SpannerConnection.ServerVersion;

        /// <inheritdoc/>
        public override ConnectionState State => SpannerConnection.State;

        /// <summary>
        /// Begins a read-only transaction with <see cref="TimestampBoundMode.Strong"/>
        /// </summary>
        /// <returns>A new read-only transaction with <see cref="TimestampBoundMode.Strong"/></returns>
        public SpannerReadOnlyTransaction BeginReadOnlyTransaction() => BeginReadOnlyTransaction(TimestampBound.Strong);

        /// <summary>
        /// Begins a read-only transaction with the specified <see cref="TimestampBound"/>
        /// </summary>
        /// <param name="timestampBound">The read timestamp to use for the read-only transaction.</param>
        /// <returns>A new read-only transaction with the specified <see cref="TimestampBound"/></returns>
        public SpannerReadOnlyTransaction BeginReadOnlyTransaction(TimestampBound timestampBound) =>
            new SpannerReadOnlyTransaction(this, SpannerConnection.BeginReadOnlyTransaction(timestampBound));

        /// <summary>
        /// Begins a read-only transaction with <see cref="TimestampBoundMode.Strong"/>
        /// </summary>
        /// <returns>A new read-only transaction with <see cref="TimestampBoundMode.Strong"/></returns>
        public Task<SpannerReadOnlyTransaction> BeginReadOnlyTransactionAsync(CancellationToken cancellationToken = default) =>
            BeginReadOnlyTransactionAsync(TimestampBound.Strong, cancellationToken);

        /// <summary>
        /// Begins a read-only transaction with the specified <see cref="TimestampBound"/>
        /// </summary>
        /// <param name="timestampBound">The read timestamp to use for the read-only transaction.</param>
        /// <param name="cancellationToken">A <see cref="CancellationToken" /> cancellation token to monitor for the asynchronous operation.</param>
        /// <returns>A new read-only transaction with the specified <see cref="TimestampBound"/></returns>
        public async Task<SpannerReadOnlyTransaction> BeginReadOnlyTransactionAsync(TimestampBound timestampBound, CancellationToken cancellationToken = default) =>
            new SpannerReadOnlyTransaction(this, await SpannerConnection.BeginReadOnlyTransactionAsync(timestampBound, cancellationToken).ConfigureAwait(false));

        /// <summary>
        /// Begins a new read/write transaction on the connection. The transaction will automatically be
        /// retried if one of the statements on the transaction is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public new SpannerRetriableTransaction BeginTransaction()
            => BeginTransaction(IsolationLevel.Unspecified);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="IsolationLevel"/>.
        /// Cloud Spanner supports <see cref="IsolationLevel.Serializable"/> and
        /// <see cref="IsolationLevel.RepeatableRead"/>. Trying to set a different
        /// isolation level will cause a <see cref="NotSupportedException"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        /// <exception cref="NotSupportedException"/>
        public new SpannerRetriableTransaction BeginTransaction(IsolationLevel isolationLevel)
            => BeginTransaction(isolationLevel, tag: null);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified transaction tag.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public SpannerRetriableTransaction BeginTransaction([CanBeNull] string tag)
            => BeginTransaction(IsolationLevel.Unspecified, tag);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="IsolationLevel"/>
        /// and transaction tag. Cloud Spanner supports <see cref="IsolationLevel.Serializable"/> and
        /// <see cref="IsolationLevel.RepeatableRead"/>. Trying to set a different isolation level will cause a
        /// <see cref="NotSupportedException"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        /// <exception cref="NotSupportedException"/>
        public SpannerRetriableTransaction BeginTransaction(IsolationLevel isolationLevel, [CanBeNull] string tag)
            => BeginTransaction(
                SpannerTransactionCreationOptions.ReadWrite.WithIsolationLevel(isolationLevel),
                new SpannerTransactionOptions { Tag = tag });

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="SpannerTransactionCreationOptions"/>
        /// and <see cref="SpannerTransactionOptions"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public SpannerRetriableTransaction BeginTransaction(
            SpannerTransactionCreationOptions creationOptions,
            SpannerTransactionOptions transactionOptions)
        {
            var dbTransaction = SpannerConnection.BeginTransaction(creationOptions, transactionOptions);
            return new SpannerRetriableTransaction(
                this,
                dbTransaction,
                creationOptions,
                transactionOptions,
                SystemClock.Instance,
                SystemScheduler.Instance);
        }

        /// <inheritdoc/>
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
            => BeginTransaction(isolationLevel);

        /// <summary>
        /// Begins a new read/write transaction on the connection. The transaction will automatically be
        /// retried if one of the statements on the transaction is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public new Task<SpannerRetriableTransaction> BeginTransactionAsync(CancellationToken cancellationToken = default)
            => BeginTransactionAsync(IsolationLevel.Unspecified, cancellationToken);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="IsolationLevel"/>.
        /// Cloud Spanner only supports <see cref="IsolationLevel.Serializable"/> and
        /// <see cref="IsolationLevel.RepeatableRead"/>. Trying to set a different
        /// isolation level will cause a <see cref="NotSupportedException"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        /// <exception cref="NotSupportedException"/>
        public new Task<SpannerRetriableTransaction> BeginTransactionAsync(IsolationLevel isolationLevel,
            CancellationToken cancellationToken = default) =>
            BeginTransactionAsync(isolationLevel, null, cancellationToken);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified transaction tag.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public Task<SpannerRetriableTransaction> BeginTransactionAsync([CanBeNull] string tag, CancellationToken cancellationToken = default)
            => BeginTransactionAsync(IsolationLevel.Unspecified, tag, cancellationToken);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="IsolationLevel"/>
        /// and transaction tag. Cloud Spanner supports <see cref="IsolationLevel.Serializable"/> and
        /// <see cref="IsolationLevel.RepeatableRead"/>. Trying to set a different isolation level will cause a
        /// <see cref="NotSupportedException"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        /// <exception cref="NotSupportedException"/>
        public Task<SpannerRetriableTransaction> BeginTransactionAsync(IsolationLevel isolationLevel, [CanBeNull] string tag, CancellationToken cancellationToken = default)
            => BeginTransactionAsync(
                SpannerTransactionCreationOptions.ReadWrite.WithIsolationLevel(isolationLevel),
                new SpannerTransactionOptions { Tag = tag },
                cancellationToken);

        /// <summary>
        /// Begins a new read/write transaction on the connection with the specified <see cref="SpannerTransactionCreationOptions"/>
        /// and <see cref="SpannerTransactionOptions"/>.
        /// The transaction will automatically be retried if one of the statements on the transaction
        /// is aborted by Cloud Spanner.
        /// </summary>
        /// <returns>A new read/write transaction with internal retries enabled.</returns>
        public async Task<SpannerRetriableTransaction> BeginTransactionAsync(
            SpannerTransactionCreationOptions creationOptions,
            SpannerTransactionOptions transactionOptions,
            CancellationToken cancellationToken = default)
        {
            var dbTransaction = await SpannerConnection.BeginTransactionAsync(
                creationOptions,
                transactionOptions,
                cancellationToken).ConfigureAwait(false);
            return new SpannerRetriableTransaction(
                this,
                dbTransaction,
                creationOptions,
                transactionOptions,
                SystemClock.Instance,
                SystemScheduler.Instance);
        }

        /// <summary>
        /// Asynchronously starts a database transaction.
        /// </summary>
        /// <param name="isolationLevel">One of the enumeration values that specifies the isolation level for the transaction to use.</param>
        /// <param name="cancellationToken">A cancellation token used for this task.</param>
        /// <returns>A task whose Result property is an object representing the new transaction.</returns>
        protected async override ValueTask<DbTransaction> BeginDbTransactionAsync(IsolationLevel isolationLevel, CancellationToken cancellationToken)
            => await BeginTransactionAsync(isolationLevel, cancellationToken).ConfigureAwait(false);

        /// <summary>
        /// Creates a command that can be used for a query. It will automatically retry if the transaction aborts.
        /// </summary>
        /// <param name="sqlQueryStatement"></param>
        /// <param name="selectParameters"></param>
        /// <returns>A new command that can be used for queries</returns>
        public SpannerRetriableCommand CreateSelectCommand(string sqlQueryStatement, SpannerParameterCollection selectParameters = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateSelectCommand(sqlQueryStatement, selectParameters));

        /// <summary>
        /// Creates a command that can be used for a DML statement. It will automatically retry if the transaction aborts.
        /// </summary>
        /// <param name="dmlStatement"></param>
        /// <param name="dmlParameters"></param>
        /// <returns>A new command that can be used for a DML statement</returns>
        public SpannerRetriableCommand CreateDmlCommand(string dmlStatement, SpannerParameterCollection dmlParameters = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateDmlCommand(dmlStatement, dmlParameters));

        /// <summary>
        /// Creates a command that can be used for a batch of DML statements. It will automatically retry if the transaction aborts.
        /// </summary>
        /// <returns>A new command that can be used for a batch of DML statements</returns>
        public SpannerRetriableBatchCommand CreateBatchDmlCommand() => new SpannerRetriableBatchCommand(this);

        /// <inheritdoc/>
        protected override DbCommand CreateDbCommand() =>
            new SpannerRetriableCommand(this, new SpannerCommand { SpannerConnection = SpannerConnection });

        // TODO: Test and document mutation commands
        public SpannerRetriableCommand CreateDeleteCommand(
            string databaseTable,
            SpannerParameterCollection primaryKeys = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateDeleteCommand(databaseTable, primaryKeys));

        public SpannerRetriableCommand CreateInsertCommand(
            string databaseTable,
            SpannerParameterCollection insertedColumns = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateInsertCommand(databaseTable, insertedColumns));

        public SpannerRetriableCommand CreateInsertOrUpdateCommand(
            string databaseTable,
            SpannerParameterCollection insertUpdateColumns = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateInsertOrUpdateCommand(databaseTable, insertUpdateColumns));

        public SpannerRetriableCommand CreateUpdateCommand(string databaseTable, SpannerParameterCollection updateColumns = null) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateUpdateCommand(databaseTable, updateColumns));

        public SpannerRetriableCommand CreateDdlCommand(
            string ddlStatement, params string[] extraDdlStatements) =>
            new SpannerRetriableCommand(this, SpannerConnection.CreateDdlCommand(ddlStatement, extraDdlStatements));

        /// <inheritdoc/>
        public override void ChangeDatabase(string databaseName) => SpannerConnection.ChangeDatabase(databaseName);

        /// <inheritdoc/>
        public override void Close() => SpannerConnection.Close();

        /// <inheritdoc/>
        public override void Open() => SpannerConnection.Open();

        /// <inheritdoc/>
        public override Task OpenAsync(CancellationToken cancellationToken) => SpannerConnection.OpenAsync(cancellationToken);

        /// <inheritdoc/>
        public override Task CloseAsync() => SpannerConnection.CloseAsync();
    }
}

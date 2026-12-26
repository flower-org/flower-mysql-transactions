# flower-mysql-transactions

Transactions on MySQL, MariaDB and Galera guarded against a rollback the database doesn't report, for
flower-persistence-mysql, Ephemra, F-Locker and flower-cluster. Depends only on Vert.x.

On Galera, a conflicting commit on another member rolls a transaction back, and the error goes to the client's next
command. If that's a prepared statement's close, which has no reply, the error is lost: later statements each commit
on their own, and the COMMIT succeeds with nothing to commit. `GuardedTransactions.run`:

- turns autocommit off for the transaction, so statements after such a rollback don't commit on their own;
- sets a savepoint right after BEGIN, and releases it with a plain query right before the COMMIT, nothing in
  between: if it's gone, the transaction is rolled back and fails with `HiddenRollbackException`;
- if the caller's statements fail with a database error, checks the savepoint before reporting it, with `ROLLBACK TO
  SAVEPOINT`: after a hidden rollback, the error may be a mere consequence, e.g. a foreign key's (1451) as deleted rows
  are back. Then the transaction fails with `HiddenRollbackException`, the error suppressed in it. Errors that say the
  transaction may have rolled back (1213, 1020, 1205, 1206) are reported as they are, and other failures, such as a
  refusal, aren't checked. A caller whose update matched no row returns `failAfterCheck`: it checks too, then reads why;
- restores autocommit only once the transaction has ended, by its COMMIT or a ROLLBACK that succeeded; otherwise it
  closes the physical connection (`PhysicalConnections`), so the server rolls back what's open and the pool never
  hands out a connection left with autocommit off.

The driver's prepared statement cache, recommended for every pool
(see [flower-persistence-mysql's README](../flower-persistence-mysql/README.md#connections)), makes closes rare but
doesn't rule them out: the driver closes a statement to make room for another, also in a transaction. The guard is
needed either way.

A COMMIT that wasn't acknowledged fails with `CommitOutcomeUnknownException`.

The test fixtures hold `FaultProxy`, a MySQL protocol proxy that injects faults: lost commits and replies, outages,
holds, rejected queries, and rollbacks hidden from the client.

The database tests (`GuardedTransactionsIT`) run only when `FLOWER_MYSQL_HOST` is set; the Galera ones also need
`FLOWER_GALERA_HOST_2`. See `TestDatabases`. Every module's database tests run with the prepared statement cache on;
`FLOWER_IT_CACHE_STATEMENTS=0` turns it off.

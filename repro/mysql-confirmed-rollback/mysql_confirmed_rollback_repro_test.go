package shard

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	persistenceclient "go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/common/persistence/serialization"
	sqlstore "go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	_ "go.temporal.io/server/common/persistence/sql/sqlplugin/mysql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
)

// All SQL methods use the real MySQL plugin. The wrapper counts transaction
// phases and can replace the successful COMMIT response with a transport error.
type outcomeLabDB struct {
	sqlplugin.DB
	lostReply          bool
	afterCommit        func()
	lockTimeouts       atomic.Int32
	commits, rollbacks atomic.Int32
	lockErr            error
	rollbackErr        error
}

type outcomeLabTx struct {
	sqlplugin.Tx
	db *outcomeLabDB
}

func (d *outcomeLabDB) BeginTx(ctx context.Context) (sqlplugin.Tx, error) {
	tx, err := d.DB.BeginTx(ctx)
	if err != nil {
		return nil, err
	}
	return &outcomeLabTx{Tx: tx, db: d}, nil
}
func (t *outcomeLabTx) ReadLockShards(ctx context.Context, f sqlplugin.ShardsFilter) (int64, error) {
	r, err := t.Tx.ReadLockShards(ctx, f)
	t.db.lockErr = err
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == 1205 {
		t.db.lockTimeouts.Add(1)
	}
	return r, err
}
func (t *outcomeLabTx) InsertIntoTransferTasks(ctx context.Context, rows []sqlplugin.TransferTasksRow) (sql.Result, error) {
	result, err := t.Tx.InsertIntoTransferTasks(ctx, rows)
	if err != nil {
		fmt.Printf("LAB INSERT ERROR: %v\n", err)
	}
	return result, err
}
func (t *outcomeLabTx) Commit() error {
	t.db.commits.Add(1)
	err := t.Tx.Commit()
	if err == nil && t.db.lostReply {
		t.db.lostReply = false
		if t.db.afterCommit != nil {
			t.db.afterCommit()
		}
		return errors.New("injected: commit response lost after actual MySQL commit")
	}
	return err
}
func (t *outcomeLabTx) Rollback() error {
	t.db.rollbacks.Add(1)
	err := t.Tx.Rollback()
	t.db.rollbackErr = err
	return err
}

// Reproduce on unmodified main and compare a narrowly scoped prototype.
// Both attempts use the normal retry client and real MySQL execution store.
// Scenario 1 holds a shard-row lock through both attempts. Scenario 2 commits
// the first attempt and replaces its reply, then locks the shard row before
// the second attempt. No rate-limit rejection or upstream draft PR is needed.
func TestMySQLConfirmedRollbackReacquisition(t *testing.T) {
	if os.Getenv("MYSQL_REPRO_ENABLED") != "1" {
		t.Skip("requires disposable MySQL")
	}
	patched := os.Getenv("MYSQL_REPRO_EXPECT_OPT") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	mc := mysql.NewConfig()
	mc.User, mc.Passwd, mc.Net, mc.Addr = "root", os.Getenv("MYSQL_REPRO_PASSWORD"), "tcp", "127.0.0.1:13306"
	mc.Timeout, mc.ReadTimeout, mc.WriteTimeout = 5*time.Second, 10*time.Second, 10*time.Second
	admin, err := sql.Open("mysql", mc.FormatDSN())
	require.NoError(t, err)
	defer admin.Close()
	require.NoError(t, admin.PingContext(ctx))
	var version string
	require.NoError(t, admin.QueryRowContext(ctx, "SELECT VERSION()").Scan(&version))
	t.Logf("mysql_version=%s optimized=%t", version, patched)
	for _, scenario := range []string{"confirmed_rollbacks", "commit_reply_lost_then_rollback"} {
		for i := 0; i < 5; i++ {
			t.Run(fmt.Sprintf("%s/%d", scenario, i), func(t *testing.T) {
				s := &contextSuite{}
				s.SetT(t)
				s.SetupTest()
				sh := s.mockShard
				schema := fmt.Sprintf("task_outcome_%d", time.Now().UnixNano())
				_, err := admin.ExecContext(ctx, "CREATE DATABASE "+schema)
				require.NoError(t, err)
				defer admin.Exec("DROP DATABASE " + schema)
				_, err = admin.ExecContext(ctx, "CREATE TABLE "+schema+".shards(shard_id INT PRIMARY KEY, range_id BIGINT NOT NULL, data MEDIUMBLOB NOT NULL, data_encoding VARCHAR(16) NOT NULL) ENGINE=InnoDB")
				require.NoError(t, err)
				_, err = admin.ExecContext(ctx, "CREATE TABLE "+schema+".transfer_tasks(shard_id INT NOT NULL, task_id BIGINT NOT NULL, data MEDIUMBLOB NOT NULL, data_encoding VARCHAR(16) NOT NULL, PRIMARY KEY(shard_id,task_id)) ENGINE=InnoDB")
				require.NoError(t, err)
				_, err = admin.ExecContext(ctx, "INSERT INTO "+schema+".shards VALUES(1,1,'','proto3')")
				require.NoError(t, err)
				// Use Temporal's real session builder, including its CamelCase-to-snake_case
				// mapping for the plugin's named INSERTs.
				live, err := sqlstore.NewSQLDB(sqlplugin.DbKindMain, &config.SQL{
					PluginName: sqlplugin.PluginNameMySQL, DatabaseName: schema,
					User: mc.User, Password: mc.Passwd, ConnectAddr: mc.Addr, ConnectProtocol: mc.Net,
					ConnectAttributes: map[string]string{"innodb_lock_wait_timeout": "1", "timeout": "5s", "readTimeout": "10s", "writeTimeout": "10s"},
				}, resolver.NewNoopResolver(), log.NewNoopLogger(), metrics.NoopMetricsHandler)
				require.NoError(t, err)
				defer live.Close()
				adapter := &outcomeLabDB{DB: live, lostReply: scenario == "commit_reply_lost_then_rollback"}
				ser := serialization.NewSerializer()
				store, err := sqlstore.NewSQLExecutionStore(adapter, log.NewNoopLogger(), ser)
				require.NoError(t, err)
				manager := persistence.NewExecutionManager(store, ser, nil, log.NewNoopLogger(), func() int { return 1 << 20 }, func() bool { return false })
				manager = persistence.NewExecutionPersistenceMetricsClient(manager, metrics.NoopMetricsHandler, persistence.NoopHealthSignalAggregator, log.NewNoopLogger(), func() bool { return false })
				sh.executionManager = persistence.NewExecutionPersistenceRetryableClient(manager, backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(2), persistenceclient.IsPersistenceTransientError)
				sh.stateLock.Lock()
				sh.state = contextStateAcquired
				sh.stateLock.Unlock()

				wantAcquire := scenario == "commit_reply_lost_then_rollback" || !patched
				var reacquires atomic.Int32
				watermarkAtAcquire := make(chan tasks.Key, 1)
				recoveryDone := make(chan struct{})
				var recoveryErr error
				if wantAcquire {
					s.mockShardManager.EXPECT().UpdateShard(gomock.Any(), gomock.Any()).DoAndReturn(func(c context.Context, r *persistence.UpdateShardRequest) error {
						reacquires.Add(1)
						watermarkAtAcquire <- sh.taskKeyManager.getExclusiveReaderHighWatermark(tasks.CategoryTransfer)
						var result sql.Result
						result, recoveryErr = admin.ExecContext(c, "UPDATE "+schema+".shards SET range_id=? WHERE shard_id=1 AND range_id=?", r.ShardInfo.RangeId, r.PreviousRangeID)
						if recoveryErr == nil {
							n, e := result.RowsAffected()
							if e != nil || n != 1 {
								recoveryErr = fmt.Errorf("range update affected %d: %v", n, e)
							}
						}
						close(recoveryDone)
						return recoveryErr
					}).Times(1)
				}
				key := definition.NewWorkflowKey(tests.NamespaceID.String(), tests.WorkflowID, tests.RunID)
				newTask := func() *tasks.WorkflowTask {
					return &tasks.WorkflowTask{WorkflowKey: key, VisibilityTimestamp: time.Now(), TaskQueue: "lab", ScheduledEventID: 2}
				}
				failedTask := newTask()
				failedTasks := map[tasks.Category][]tasks.Task{tasks.CategoryTransfer: {failedTask}}
				healthyTask := newTask()
				healthyTasks := map[tasks.Category][]tasks.Task{tasks.CategoryTransfer: {healthyTask}}
				// Recovery calls can notify the queues independently of the failed write.
				s.mockHistoryEngine.EXPECT().NotifyNewTasks(gomock.Not(gomock.Eq(failedTasks))).AnyTimes()
				if wantAcquire {
					s.mockHistoryEngine.EXPECT().NotifyNewTasks(failedTasks).Times(1)
				}

				var blocker *sql.Tx
				lockShard := func() {
					var lockErr error
					blocker, lockErr = admin.BeginTx(ctx, nil)
					require.NoError(t, lockErr)
					var ignored int64
					require.NoError(t, blocker.QueryRowContext(ctx, "SELECT range_id FROM "+schema+".shards WHERE shard_id=1 FOR UPDATE").Scan(&ignored))
				}
				defer func() {
					if blocker != nil {
						_ = blocker.Rollback()
					}
				}()
				if scenario == "confirmed_rollbacks" {
					lockShard()
				} else {
					adapter.afterCommit = lockShard
				}
				add := func(m map[tasks.Category][]tasks.Task) error {
					return sh.AddTasks(ctx, &persistence.AddHistoryTasksRequest{ShardID: 1, NamespaceID: tests.NamespaceID.String(), WorkflowID: tests.WorkflowID, Tasks: m})
				}
				start := time.Now()
				err = add(failedTasks)
				faultElapsed := time.Since(start)
				require.IsType(t, &serviceerror.Unavailable{}, err, "external error classification must not change")
				calls, rollbacks := adapter.commits.Load(), adapter.rollbacks.Load()
				t.Logf("FAULT scenario=%s commits=%d rollbacks=%d lock_timeouts=%d lock_error=%v rollback_error=%v terminal=%T: %v", scenario, calls, rollbacks, adapter.lockTimeouts.Load(), adapter.lockErr, adapter.rollbackErr, err, err)
				require.NotNil(t, blocker)
				require.NoError(t, blocker.Rollback())
				var myErr *mysql.MySQLError
				require.ErrorAs(t, adapter.lockErr, &myErr)
				require.Equal(t, uint16(1205), myErr.Number)
				require.NoError(t, adapter.rollbackErr)
				if scenario == "confirmed_rollbacks" {
					require.Zero(t, calls)
					require.EqualValues(t, 2, rollbacks)
					require.EqualValues(t, 2, adapter.lockTimeouts.Load())
				} else {
					require.EqualValues(t, 1, calls)
					require.EqualValues(t, 1, rollbacks)
					require.EqualValues(t, 1, adapter.lockTimeouts.Load())
				}
				recoverStart := time.Now()
				if wantAcquire {
					select {
					case <-recoveryDone:
					case <-time.After(5 * time.Second):
						t.Fatal("shard did not recover")
					}
					require.NoError(t, recoveryErr)
					require.Equal(t, failedTask.GetKey(), <-watermarkAtAcquire)
					require.Eventually(t, func() bool { return sh.errorByState() == nil }, 5*time.Second, time.Millisecond)
				} else {
					require.NoError(t, sh.errorByState())
				}
				require.NoError(t, add(healthyTasks))
				postFault := time.Since(recoverStart)
				bound := sh.GetQueueExclusiveHighReadWatermark(tasks.CategoryTransfer)
				require.Positive(t, bound.CompareTo(healthyTask.GetKey()))
				var failedRows, healthyRows int
				require.NoError(t, admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+schema+".transfer_tasks WHERE shard_id=1 AND task_id=?", failedTask.GetTaskID()).Scan(&failedRows))
				require.NoError(t, admin.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+schema+".transfer_tasks WHERE shard_id=1 AND task_id=?", healthyTask.GetTaskID()).Scan(&healthyRows))
				expectedFailedRows := 0
				if scenario == "commit_reply_lost_then_rollback" {
					expectedFailedRows = 1
				}
				require.Equal(t, expectedFailedRows, failedRows)
				require.Equal(t, 1, healthyRows)
				var rangeID int64
				require.NoError(t, admin.QueryRowContext(ctx, "SELECT range_id FROM "+schema+".shards WHERE shard_id=1").Scan(&rangeID))
				wantRange := int64(1)
				if wantAcquire {
					wantRange = 2
				}
				require.Equal(t, wantRange, rangeID)
				t.Logf("RESULT scenario=%s optimized=%t iteration=%d reacquisitions=%d range_id=%d failed_rows=%d healthy_rows=%d commits=%d rollbacks=%d lock_timeouts=%d fault_ms=%.3f post_fault_write_ms=%.3f", scenario, patched, i, reacquires.Load(), rangeID, failedRows, healthyRows, calls, rollbacks, adapter.lockTimeouts.Load(), float64(faultElapsed.Microseconds())/1000, float64(postFault.Microseconds())/1000)
			})
		}
	}
}

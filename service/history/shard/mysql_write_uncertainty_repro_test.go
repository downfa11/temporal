package shard

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/client"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/service/history/tests"
	"go.uber.org/mock/gomock"
	_ "modernc.org/sqlite"
)

// Lab-only: a real SQL transaction is held open and then commits. Fault injection
// occurs at the ExecutionManager boundary. The upstream v1.31.0 retry client
// and task-key manager are unmodified. It is NOT a full server/queue repro.
func TestMySQLLostCommitUncertaintyLab(t *testing.T) {
	for _, tc := range []struct {
		name        string
		retryErr    error
		wantPending bool
	}{
		{"control_retry_still_uncertain", serviceerror.NewUnavailable("injected: retry could not confirm commit"), true},
		{"retry_rejected_by_rate_limiter", persistence.ErrPersistenceSystemLimitExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			driver, dsn, table := "sqlite", filepath.Join(t.TempDir(), "temporal_lab.sqlite"), "transfer_tasks_lab"
			schema := ""
			if os.Getenv("TEMPORAL_LAB_MYSQL") == "1" {
				cfg := mysql.NewConfig()
				cfg.User, cfg.Passwd, cfg.Net, cfg.Addr = "root", os.Getenv("TEMPORAL_LAB_MYSQL_PASSWORD"), "tcp", "127.0.0.1:13306"
				cfg.Timeout = 5 * time.Second
				cfg.ReadTimeout = 5 * time.Second
				cfg.WriteTimeout = 5 * time.Second
				schema = fmt.Sprintf("temporal_lab_%d", time.Now().UnixNano())
				driver, dsn, table = "mysql", cfg.FormatDSN(), schema+".transfer_tasks_lab"
			}
			direct, err := sql.Open(driver, dsn)
			require.NoError(t, err)
			defer direct.Close()
			require.NoError(t, direct.Ping())
			if driver == "mysql" {
				_, err = direct.Exec("CREATE DATABASE " + schema)
				require.NoError(t, err)
				defer direct.Exec("DROP DATABASE " + schema)
			}
			_, err = direct.Exec("CREATE TABLE " + table + " (task_id BIGINT PRIMARY KEY)")
			require.NoError(t, err)

			cfg := tests.NewDynamicConfig()
			cfg.RangeSizeBits = 3
			km := newTaskKeyManager(tasks.NewDefaultTaskCategoryRegistry(), clock.NewEventTimeSource(), cfg, log.NewTestLogger(), func() error { return nil })
			km.setRangeID(1)
			km.setTaskMinScheduledTime(time.Now().Add(-time.Second))
			task := tasks.NewFakeTask(tests.WorkflowKey, tasks.CategoryTransfer, time.Now())
			finish, err := km.setAndTrackTaskKeys(map[tasks.Category][]tasks.Task{tasks.CategoryTransfer: {task}})
			require.NoError(t, err)
			id := task.GetKey().TaskID
			before := km.getExclusiveReaderHighWatermark(tasks.CategoryTransfer).TaskID
			require.Equal(t, id, before)

			ctrl := gomock.NewController(t)
			manager := persistence.NewMockExecutionManager(ctrl)
			first := serviceerror.NewUnavailable("injected: commit outcome unknown")
			var tx *sql.Tx
			gomock.InOrder(
				manager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ *persistence.UpdateWorkflowExecutionRequest) (*persistence.UpdateWorkflowExecutionResponse, error) {
					var err error
					tx, err = direct.Begin()
					require.NoError(t, err)
					_, err = tx.Exec("INSERT INTO "+table+"(task_id) VALUES (?)", id)
					require.NoError(t, err)
					return nil, first
				}),
				manager.EXPECT().UpdateWorkflowExecution(gomock.Any(), gomock.Any()).Return(nil, tc.retryErr),
			)
			retry := persistence.NewExecutionPersistenceRetryableClient(manager, backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(2), client.IsPersistenceTransientError)
			_, got := retry.UpdateWorkflowExecution(ctx, &persistence.UpdateWorkflowExecutionRequest{})
			require.Error(t, got)
			require.Contains(t, got.Error(), tc.retryErr.Error())
			require.True(t, persistence.OperationPossiblySucceeded(first))
			finish(got)
			_, pending := km.tracker.minTaskKey(tasks.CategoryTransfer)
			after := km.getExclusiveReaderHighWatermark(tasks.CategoryTransfer).TaskID
			var visibleBeforeCommit int
			// A representative range read up to the actual reader high watermark.
			require.NoError(t, direct.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE task_id < ?", after).Scan(&visibleBeforeCommit))
			require.Equal(t, 0, visibleBeforeCommit)
			require.NoError(t, tx.Commit())
			var persisted, belowWatermark int
			require.NoError(t, direct.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE task_id=?", id).Scan(&persisted))
			require.NoError(t, direct.QueryRow("SELECT COUNT(*) FROM "+table+" WHERE task_id < ?", after).Scan(&belowWatermark))
			require.Equal(t, 1, persisted)
			wantPending := tc.wantPending || os.Getenv("TEMPORAL_LAB_EXPECT_PATCHED") == "1"
			require.Equal(t, wantPending, pending)
			if wantPending {
				require.Equal(t, id, after)
				require.Zero(t, belowWatermark)
			} else {
				require.Greater(t, after, id)
				require.Equal(t, 1, belowWatermark)
			}
			t.Logf("db=%s task=%d watermark_before=%d watermark_after_retry=%d pending=%v before_commit=%d committed_rows=%d late_rows_below_watermark=%d final_error=%T", driver, id, before, after, pending, visibleBeforeCommit, persisted, belowWatermark, got)
		})
	}
}

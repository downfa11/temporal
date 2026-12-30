package sql

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/log"
	p "go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/sql/sqlplugin"
	"go.uber.org/mock/gomock"
)

func TestTaskRollbackPhaseClassification(t *testing.T) {
	patched := os.Getenv("MYSQL_REPRO_EXPECT_OPT") == "1"
	for _, tc := range []struct {
		name                                      string
		beginErr, bodyErr, rollbackErr, commitErr error
		plugin, operation                         string
		uncertainAfterPatch                       bool
	}{
		{"begin_failed", errors.New("begin lost"), nil, nil, nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", false},
		{"rollback_confirmed", nil, errors.New("statement timeout"), nil, nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", false},
		{"rollback_failed", nil, errors.New("statement timeout"), errors.New("rollback reply unknown"), nil, sqlplugin.PluginNameMySQL, "AddHistoryTasks", true},
		{"commit_reply_lost", nil, nil, nil, errors.New("commit response lost"), sqlplugin.PluginNameMySQL, "AddHistoryTasks", true},
		{"other_sql_not_changed", nil, errors.New("statement timeout"), nil, nil, "postgres12", "AddHistoryTasks", true},
		{"other_operation_not_changed", nil, errors.New("statement timeout"), nil, nil, sqlplugin.PluginNameMySQL, "UpdateWorkflowExecution", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := gomock.NewController(t)
			db := sqlplugin.NewMockDB(c)
			tx := sqlplugin.NewMockTx(c)
			db.EXPECT().PluginName().Return(tc.plugin).AnyTimes()
			db.EXPECT().BeginTx(gomock.Any()).Return(tx, tc.beginErr)
			if tc.beginErr == nil {
				tx.EXPECT().ReadLockShards(gomock.Any(), gomock.Any()).Return(int64(1), nil)
				if tc.bodyErr != nil {
					tx.EXPECT().Rollback().Return(tc.rollbackErr)
				} else {
					tx.EXPECT().Commit().Return(tc.commitErr)
				}
			}
			store := &sqlExecutionStore{SqlStore: NewSQLStore(db, log.NewNoopLogger(), nil)}
			err := store.txExecuteShardLocked(context.Background(), tc.operation, 1, 1, func(sqlplugin.Tx) error { return tc.bodyErr })
			require.Error(t, err)
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.Equal(t, !patched || tc.uncertainAfterPatch, p.OperationPossiblySucceeded(err))
			t.Logf("PHASE %s optimized=%t possibly_committed=%t", tc.name, patched, p.OperationPossiblySucceeded(err))
		})
	}
	// An earlier ambiguous commit must survive a later confirmed rollback.
	t.Run("earlier_uncertainty_survives_confirmed_rollback", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		db := sqlplugin.NewMockDB(ctrl)
		tx := sqlplugin.NewMockTx(ctrl)
		db.EXPECT().PluginName().Return(sqlplugin.PluginNameMySQL).AnyTimes()
		db.EXPECT().BeginTx(gomock.Any()).Return(tx, nil)
		tx.EXPECT().ReadLockShards(gomock.Any(), gomock.Any()).Return(int64(1), nil)
		tx.EXPECT().Rollback().Return(nil)
		store := &sqlExecutionStore{SqlStore: NewSQLStore(db, log.NewNoopLogger(), nil)}
		manager := p.NewMockExecutionManager(ctrl)
		firstErr := serviceerror.NewUnavailable("injected lost commit reply")
		gomock.InOrder(manager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).Return(firstErr),
			manager.EXPECT().AddHistoryTasks(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *p.AddHistoryTasksRequest) error {
				return store.txExecuteShardLocked(ctx, "AddHistoryTasks", 1, 1, func(sqlplugin.Tx) error { return errors.New("statement timeout") })
			}))
		retry := p.NewExecutionPersistenceRetryableClient(manager, backoff.NewConstantDelayRetryPolicy(time.Millisecond).WithMaximumAttempts(2), func(err error) bool { _, ok := err.(*serviceerror.Unavailable); return ok })
		err := retry.AddHistoryTasks(context.Background(), &p.AddHistoryTasksRequest{})
		require.True(t, p.OperationPossiblySucceeded(err))
		require.ErrorAs(t, err, new(*serviceerror.Unavailable))
		require.Contains(t, err.Error(), "statement timeout")
	})
}

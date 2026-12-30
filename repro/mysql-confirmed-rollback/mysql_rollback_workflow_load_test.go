package tests

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	sdkclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/testing/testhooks"
	"go.temporal.io/server/service/history/tasks"
	"go.temporal.io/server/tests/testcore"
	"google.golang.org/grpc/codes"
)

// Repair a deliberately skipped workflow task through the actual HistoryService
// AddTasks RPC. A fixed real MySQL row-lock window produces persistence timeouts. After
// unlocking, wait for the initial RPC or retry AddTasks and verify workflow history.
// During each load window, three workers issue ordinary no-op workflows on the
// other shard. The target shard is intentionally restricted to the repair
// workload to avoid unrelated write failures obscuring the effect of AddTasks.
func TestMySQLRollbackWorkflowLoad(t *testing.T) {
	if os.Getenv("MYSQL_WORKFLOW_LOAD_ENABLED") != "1" {
		t.Skip("requires disposable MySQL and a dedicated Temporal cluster")
	}
	env := testcore.NewEnv(t,
		testcore.WithHistoryShardCount(2),
		testcore.WithTestTimeout(5*time.Minute),
		testcore.WithDisableTestloggerFailure(),
		testcore.WithDynamicConfig(dynamicconfig.ShardUpdateMinInterval, time.Hour),
		testcore.WithDynamicConfig(dynamicconfig.ShardUpdateMinTasksCompleted, 1000000),
	)
	ctx := env.Context()
	variant := os.Getenv("MYSQL_WORKFLOW_LOAD_VARIANT")
	cfg := env.GetTestCluster().TestBase().DefaultTestCluster.Config()
	sqlCfg := cfg.DataStores[cfg.DefaultStore].SQL
	require.NotNil(t, sqlCfg)
	require.Equal(t, "mysql8", sqlCfg.PluginName)
	mc := mysql.NewConfig()
	mc.User, mc.Passwd, mc.Net, mc.Addr, mc.DBName = sqlCfg.User, sqlCfg.Password, sqlCfg.ConnectProtocol, sqlCfg.ConnectAddr, sqlCfg.DatabaseName
	mc.Timeout, mc.ReadTimeout, mc.WriteTimeout = 3*time.Second, 10*time.Second, 10*time.Second
	admin, err := sql.Open("mysql", mc.FormatDSN())
	require.NoError(t, err)
	defer admin.Close()
	require.NoError(t, admin.PingContext(ctx))
	var mysqlVersion string
	var timeout int
	require.NoError(t, admin.QueryRowContext(ctx, "SELECT VERSION(), @@global.innodb_lock_wait_timeout").Scan(&mysqlVersion, &timeout))
	require.Equal(t, 1, timeout)
	t.Logf("WORKLOAD_CONFIG variant=%s mysql=%s lock_wait_timeout=%d shards=2 background_clients=3", variant, mysqlVersion, timeout)

	const repairShard = int32(1)
	const healthyShard = int32(2)
	var skip sync.Map // workflow ID -> channel containing the intercepted task.
	env.InjectHook(testhooks.NewHook(
		testhooks.HistoryTransferTaskInterceptor,
		func(task tasks.Task, execute func()) {
			if task.GetType() == enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK {
				if ch, ok := skip.LoadAndDelete(task.GetWorkflowID()); ok {
					ch.(chan tasks.Task) <- task
					return
				}
			}
			execute()
		},
	))

	w := worker.New(env.SdkClient(), env.WorkerTaskQueue(), worker.Options{
		DeadlockDetectionTimeout:               0,
		MaxConcurrentWorkflowTaskExecutionSize: 16,
		MaxConcurrentWorkflowTaskPollers:       4,
	})
	noopWorkflow := func(workflow.Context) error { return nil }
	w.RegisterWorkflow(noopWorkflow)
	require.NoError(t, w.Start())
	defer w.Stop()

	newID := func(shard int32) string {
		for {
			id := uuid.NewString()
			if common.WorkflowIDToHistoryShard(env.NamespaceID().String(), id, 2) == shard {
				return id
			}
		}
	}
	start := func(c context.Context, id string) (sdkclient.WorkflowRun, error) {
		return env.SdkClient().ExecuteWorkflow(c, sdkclient.StartWorkflowOptions{
			ID: id, TaskQueue: env.WorkerTaskQueue(),
			WorkflowExecutionTimeout: time.Minute,
			WorkflowTaskTimeout:      10 * time.Second,
		}, noopWorkflow)
	}
	rangeID := func(c context.Context) int64 {
		var id int64
		require.NoError(t, admin.QueryRowContext(c, "SELECT range_id FROM shards WHERE shard_id=?", repairShard).Scan(&id))
		return id
	}
	add := func(c context.Context, req *historyservice.AddTasksRequest) error {
		_, err := env.GetTestCluster().HistoryClient().AddTasks(c, req)
		return err
	}
	type repairSample struct {
		recoveryToStartedMs, recoveryToCompletedMs, addAcceptedMs float64
		rangeDelta, mysqlTimeouts                                 int64
		startedCount                                              int
		completed                                                 bool
	}
	var verificationFailures []string
	repair := func(round int, phase string, fault bool) repairSample {
		c, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		id := newID(repairShard)
		ch := make(chan tasks.Task, 1)
		skip.Store(id, ch)
		defer skip.Delete(id)
		run, err := start(c, id)
		require.NoError(t, err)
		var task tasks.Task
		select {
		case task = <-ch:
		case <-c.Done():
			t.Fatal("did not intercept original workflow task")
		}
		blob, err := serialization.NewSerializer().SerializeTask(task)
		require.NoError(t, err)
		req := &historyservice.AddTasksRequest{ShardId: repairShard, Tasks: []*historyservice.AddTasksRequest_Task{{CategoryId: int32(task.GetCategory().ID()), Blob: blob}}}
		before := rangeID(c)
		var faultDuration time.Duration
		var timeoutDelta, timeoutsBefore int64
		timeoutCount := func() int64 {
			var count int64
			require.NoError(t, admin.QueryRowContext(c, "SELECT SUM_ERROR_RAISED FROM performance_schema.events_errors_summary_global_by_error WHERE ERROR_NUMBER=1205").Scan(&count))
			return count
		}
		var initialCode codes.Code
		released := time.Now()
		attempts := 0
		if fault {
			timeoutsBefore = timeoutCount()
			lock, lockErr := admin.BeginTx(c, nil)
			require.NoError(t, lockErr)
			defer lock.Rollback()
			require.NoError(t, lock.QueryRowContext(c, "SELECT range_id FROM shards WHERE shard_id=? FOR UPDATE", repairShard).Scan(&before))
			faultStart := time.Now()
			// A fixed lock-hold window makes the exposure identical on both
			// variants, regardless of outer RPC retries or shard recovery.
			faultCtx, faultCancel := context.WithTimeout(c, 8*time.Second)
			defer faultCancel()
			firstResult := make(chan error, 1)
			go func() { firstResult <- add(faultCtx, req) }()
			time.Sleep(2400 * time.Millisecond)
			released = time.Now()
			faultDuration = released.Sub(faultStart)
			require.NoError(t, lock.Rollback())
			// The first RPC can succeed after the lock is released if the
			// server retries it. Do not submit a duplicate in that case.
			faultErr := <-firstResult
			attempts = 1
			if faultErr != nil {
				initialCode = serviceerror.ToStatus(faultErr).Code()
				require.Contains(t, []codes.Code{codes.Unavailable, codes.DeadlineExceeded}, initialCode, "initial RPC error: %v", faultErr)
			}
			err = faultErr
		} else {
			err = add(c, req)
			attempts = 1
		}
		for err != nil {
			require.NoError(t, c.Err(), "AddTasks did not recover: %v", err)
			attempts++
			time.Sleep(10 * time.Millisecond)
			err = add(c, req)
		}
		// A failed first RPC must never be counted as an accepted repair.
		if fault && initialCode != codes.OK {
			require.GreaterOrEqual(t, attempts, 2, "failed initial RPC must be retried before acceptance")
		}
		require.NoError(t, err)
		accepted := time.Since(released)
		t.Logf("REPAIR_ACCEPTED variant=%s round=%d phase=%s workflow=%s run=%s add_attempts=%d release_to_add_ms=%.3f", variant, round, phase, id, run.GetRunID(), attempts, float64(accepted.Microseconds())/1000)
		// Completion deadline is measured from lock-release initiation (or
		// first AddTasks for healthy trials), not from the end of SDK polling.
		waitCtx, waitCancel := context.WithDeadline(c, released.Add(10*time.Second))
		waitErr := run.Get(waitCtx, nil)
		waitCancel()
		completed := time.Since(released)
		diagCtx, diagCancel := context.WithTimeout(ctx, 5*time.Second)
		defer diagCancel()
		if fault {
			timeoutDelta = timeoutCount() - timeoutsBefore
			// Scheduling may permit only one timeout in the fixed lock window.
			// Retain the observation and stratify qualifying trials.
			if timeoutDelta < 2 {
				t.Logf("REPAIR_EXPOSURE variant=%s round=%d phase=%s mysql1205_delta=%d qualifying=false", variant, round, phase, timeoutDelta)
			}
		}
		iter := env.SdkClient().GetWorkflowHistory(diagCtx, id, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var started time.Time
		var eventTypes []string
		startedCount := 0
		for iter.HasNext() {
			event, err := iter.Next()
			require.NoError(t, err)
			eventTypes = append(eventTypes, event.GetEventType().String())
			if event.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED {
				startedCount++
				if started.IsZero() {
					started = event.GetEventTime().AsTime()
				}
			}
		}
		if !started.IsZero() {
			require.False(t, started.Before(released), "workflow task started before the repair")
		}
		after := rangeID(diagCtx)
		s := repairSample{recoveryToStartedMs: -1, recoveryToCompletedMs: -1, addAcceptedMs: float64(accepted.Microseconds()) / 1000, rangeDelta: after - before, mysqlTimeouts: timeoutDelta, startedCount: startedCount, completed: waitErr == nil}
		if !started.IsZero() {
			s.recoveryToStartedMs = float64(started.Sub(released).Microseconds()) / 1000
		}
		if waitErr == nil {
			s.recoveryToCompletedMs = float64(completed.Microseconds()) / 1000
		}
		if waitErr != nil || startedCount != 1 {
			// Retain the failed observation, including a bounded SQL snapshot.
			// A missing row at this point is not proof the row never existed.
			var persistedKeys []int64
			rows, queryErr := admin.QueryContext(diagCtx, "SELECT task_id, data, data_encoding FROM transfer_tasks WHERE shard_id=? ORDER BY task_id LIMIT 5000", repairShard)
			if queryErr == nil {
				serializer := serialization.NewSerializer()
				for rows.Next() {
					var key int64
					var data []byte
					var encoding string
					if scanErr := rows.Scan(&key, &data, &encoding); scanErr != nil {
						queryErr = scanErr
						break
					}
					task, decodeErr := serializer.DeserializeTask(tasks.CategoryTransfer, persistence.NewDataBlob(data, encoding))
					if decodeErr == nil && task.GetWorkflowID() == id && task.GetRunID() == run.GetRunID() {
						persistedKeys = append(persistedKeys, key)
					}
				}
				if queryErr == nil {
					queryErr = rows.Err()
				}
				_ = rows.Close()
			}
			t.Logf("REPAIR_MISS variant=%s round=%d phase=%s workflow=%s run=%s wait_error=%v started_count=%d event_types=%v persisted_transfer_keys=%v sql_snapshot_error=%v", variant, round, phase, id, run.GetRunID(), waitErr, startedCount, eventTypes, persistedKeys, queryErr)
			verificationFailures = append(verificationFailures, fmt.Sprintf("%s/%d/%s started=%d completion=%v", phase, round, id, startedCount, waitErr))
			// Only terminate the disposable test workflow after collecting the
			// missed observation. Do not count cleanup as a completed workflow.
			if waitErr != nil {
				cleanupCtx, cleanupCancel := context.WithTimeout(ctx, 5*time.Second)
				cleanupErr := env.SdkClient().TerminateWorkflow(cleanupCtx, id, run.GetRunID(), "benchmark completion window exceeded")
				cleanupCancel()
				t.Logf("REPAIR_CLEANUP variant=%s workflow=%s error=%v", variant, id, cleanupErr)
			}
		}
		t.Logf("REPAIR_RESULT variant=%s round=%d phase=%s fault_ms=%.3f mysql1205_delta=%d initial_rpc_code=%s range_before=%d range_after=%d reacquire_delta=%d add_attempts=%d release_to_add_ms=%.3f release_to_task_started_ms=%.3f release_to_completed_ms=%.3f started_count=%d completed=%t", variant, round, phase, float64(faultDuration.Microseconds())/1000, timeoutDelta, initialCode.String(), before, after, s.rangeDelta, attempts, s.addAcceptedMs, s.recoveryToStartedMs, s.recoveryToCompletedMs, startedCount, s.completed)
		return s
	}
	// Warm up both shard owners and the SDK worker before timing.
	for _, shard := range []int32{repairShard, healthyShard} {
		run, err := start(ctx, newID(shard))
		require.NoError(t, err)
		require.NoError(t, run.Get(ctx, nil))
	}
	percentile := func(values []float64, p float64) float64 {
		if len(values) == 0 {
			return 0
		}
		sort.Float64s(values)
		pos := int(math.Ceil(float64(len(values))*p)) - 1
		if pos < 0 {
			pos = 0
		}
		return values[pos]
	}
	runPhase := func(round int, phase string, fault bool) {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var healthyLatencies []float64
		var errors []string
		var samples []repairSample
		began := time.Now()
		deadline := began.Add(15 * time.Second)
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Now().Before(deadline) && ctx.Err() == nil {
					c, cancel := context.WithTimeout(ctx, 12*time.Second)
					started := time.Now()
					run, err := start(c, newID(healthyShard))
					if err == nil {
						err = run.Get(c, nil)
					}
					ms := float64(time.Since(started).Microseconds()) / 1000
					cancel()
					mu.Lock()
					if err != nil {
						errors = append(errors, err.Error())
					} else {
						healthyLatencies = append(healthyLatencies, ms)
					}
					mu.Unlock()
				}
			}()
		}
		for time.Now().Before(deadline) && ctx.Err() == nil {
			samples = append(samples, repair(round, phase, fault))
		}
		wg.Wait()
		elapsed := time.Since(began)
		starts, completions, adds := []float64{}, []float64{}, []float64{}
		var rangeDelta, qualifiedRangeDelta int64
		var repairStarted, repairCompleted, duplicateStarts, qualifiedFaults, lowExposureFaults int
		for _, s := range samples {
			if s.recoveryToStartedMs >= 0 {
				repairStarted++
				starts = append(starts, s.recoveryToStartedMs)
			}
			if s.startedCount > 1 {
				duplicateStarts++
			}
			if s.completed {
				repairCompleted++
				completions = append(completions, s.recoveryToCompletedMs)
			}
			adds = append(adds, s.addAcceptedMs)
			rangeDelta += s.rangeDelta
			if fault {
				if s.mysqlTimeouts >= 2 {
					qualifiedFaults++
					qualifiedRangeDelta += s.rangeDelta
				} else {
					lowExposureFaults++
				}
			}
		}
		t.Logf("WORKLOAD_RESULT variant=%s round=%d phase=%s elapsed_ms=%.3f repair_attempted=%d repair_started=%d repair_completed=%d repair_incomplete=%d duplicate_starts=%d background_completed=%d background_errors=%d total_workflows_per_sec=%.3f range_delta=%d fault_qualified_2plus=%d fault_low_exposure=%d qualified_range_delta=%d repair_add_p50_ms=%.3f repair_add_p95_ms=%.3f repair_started_p50_ms=%.3f repair_started_p95_ms=%.3f repair_completed_p50_ms=%.3f repair_completed_p95_ms=%.3f background_p50_ms=%.3f background_p95_ms=%.3f",
			variant, round, phase, float64(elapsed.Microseconds())/1000, len(samples), repairStarted, repairCompleted, len(samples)-repairCompleted, duplicateStarts, len(healthyLatencies), len(errors), float64(repairCompleted+len(healthyLatencies))/elapsed.Seconds(), rangeDelta, qualifiedFaults, lowExposureFaults, qualifiedRangeDelta,
			percentile(adds, .5), percentile(adds, .95), percentile(starts, .5), percentile(starts, .95), percentile(completions, .5), percentile(completions, .95), percentile(healthyLatencies, .5), percentile(healthyLatencies, .95))
		require.NotEmpty(t, samples)
		require.NotEmpty(t, healthyLatencies)
		if fault && qualifiedFaults == 0 {
			verificationFailures = append(verificationFailures, fmt.Sprintf("no qualifying two-timeout fault in round %d", round))
		}
		if len(errors) > 0 {
			verificationFailures = append(verificationFailures, fmt.Sprintf("background round=%d phase=%s errors=%d: %s", round, phase, len(errors), strings.Join(errors, "; ")))
		}
	}
	for round := 1; round <= 3; round++ {
		// Alternate ordering to reduce warmup and drift effects.
		if round%2 == 1 {
			runPhase(round, "healthy", false)
			runPhase(round, "fault", true)
		} else {
			runPhase(round, "fault", true)
			runPhase(round, "healthy", false)
		}
	}
	fmt.Printf("FULL_WORKFLOW_LOAD_OBSERVED variant=%s verification_failures=%d\n", variant, len(verificationFailures))
	if len(verificationFailures) > 0 {
		t.Errorf("incomplete or duplicate workflow observations: %s", strings.Join(verificationFailures, "; "))
	} else {
		fmt.Printf("FULL_WORKFLOW_LOAD_VERIFIED variant=%s\n", variant)
	}
}

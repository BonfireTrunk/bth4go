package redis

import "github.com/BonfireTrunk/bth4go/spi"

// ExportedKeys exposes the internal key helper to package redis_test.
type ExportedKeys = keys

// NewExportedKeys constructs a key helper for namespace.
func NewExportedKeys(namespace string) ExportedKeys { return newKeys(namespace) }

func (k ExportedKeys) Namespace() string                { return k.namespace }
func (k ExportedKeys) Prefix() string                   { return k.prefix }
func (k ExportedKeys) Meta() string                     { return k.meta }
func (k ExportedKeys) SeqID() string                    { return k.seqID }
func (k ExportedKeys) SeqRunner() string                { return k.seqRunner }
func (k ExportedKeys) Leased() string                   { return k.leased }
func (k ExportedKeys) Cron() string                     { return k.cron }
func (k ExportedKeys) CronDefinitions() string          { return k.cronDefinitions }
func (k ExportedKeys) Paused() string                   { return k.paused }
func (k ExportedKeys) StartBy() string                  { return k.startBy }
func (k ExportedKeys) Runners() string                  { return k.runners }
func (k ExportedKeys) CronRevision() string             { return k.cronRevision }
func (k ExportedKeys) Task(id int64) string             { return k.task(id) }
func (k ExportedKeys) Data(id int64) string             { return k.data(id) }
func (k ExportedKeys) Steps(id int64) string            { return k.steps(id) }
func (k ExportedKeys) Failures(id int64) string         { return k.failures(id) }
func (k ExportedKeys) Queue(qid, tid int) string        { return k.queue(qid, tid) }
func (k ExportedKeys) QueueAll(qid int) string          { return k.queueAll(qid) }
func (k ExportedKeys) Scheduled(qid int) string         { return k.scheduled(qid) }
func (k ExportedKeys) Index(state, qid int) string      { return k.index(state, qid) }
func (k ExportedKeys) ActiveTypes(qid int) string       { return k.activeTypes(qid) }
func (k ExportedKeys) TypeSet(digest string) string     { return k.typeSet(digest) }
func (k ExportedKeys) UniqueKey(key string) string      { return k.uniqueKey(key) }
func (k ExportedKeys) Runner(id int) string             { return k.runner(id) }
func (k ExportedKeys) CronDefinition(sid string) string { return k.cronDefinition(sid) }
func (k ExportedKeys) Registry(kind string) string      { return k.registry(kind) }

func ExportStoreNamespace(s *Store) string { return s.keys.namespace }

func ExportTaskFields(t spi.TaskRecord) ([]string, error) { return taskFields(t) }

func ExportFromHash(id int64, h map[string]string, payload, steps *string, failures []string) (spi.TaskRecord, error) {
	return fromHash(id, h, payload, steps, failures)
}

func ExportFromClaim(entry any, at, leaseUntil int64, runnerID int) (spi.TaskRecord, error) {
	return fromClaim(entry, at, leaseUntil, runnerID)
}

func ExportFromClaimWithFields(entry any, fields []string, at, leaseUntil int64, runnerID int) (spi.TaskRecord, error) {
	return fromClaimWithFields(entry, fields, at, leaseUntil, runnerID)
}

func ExportFieldPositions(fields []string, offset int) map[string]int {
	return fieldPositions(fields, offset)
}

func ExportClaimFields() []string {
	out := make([]string, len(claimFields))
	copy(out, claimFields)
	return out
}

func ExportClaimScript() string { return scriptClaim.src }

func ExportAllScripts() map[string]struct{ Src, SHA string } {
	all := map[string]luaScript{
		"ENQUEUE":          scriptEnqueue,
		"ENQUEUE_ALL":      scriptEnqueueAll,
		"CLAIM":            scriptClaim,
		"TYPE_SET":         scriptTypeSet,
		"QUEUED_BY_TYPE":   scriptQueuedByType,
		"COUNTS":           scriptCounts,
		"END_LEASES":       scriptEndLeases,
		"RENEW":            scriptRenew,
		"ACK":              scriptAck,
		"ACK_ALL":          scriptAckAll,
		"FAIL":             scriptFail,
		"RESCHEDULE":       scriptReschedule,
		"UNCLAIM":          scriptUnclaim,
		"WRITE":            scriptWrite,
		"PROMOTE":          scriptPromote,
		"PURGE":            scriptPurge,
		"INIT":             scriptInit,
		"REGISTER":         scriptRegister,
		"CRON_PUT":         scriptCronPut,
		"CRON_DELETE":      scriptCronDelete,
		"CRON_COMMIT":      scriptCronCommit,
		"RECLAIM":          scriptReclaim,
		"REPAIR_REVISION":  scriptRepairRevision,
		"LIST":             scriptList,
		"EXPIRE":           scriptExpire,
		"FINISH_CANCELLED": scriptFinishCancelled,
		"CANCEL":           scriptCancel,
		"RETRY":            scriptRetry,
		"DELETE":           scriptDelete,
		"RUNNER_REGISTER":  scriptRunnerRegister,
		"HEARTBEAT":        scriptHeartbeat,
		"PURGE_RUNNERS":    scriptPurgeRunners,
		"PAUSE_QUEUE":      scriptPauseQueue,
		"CRON_PAUSE":       scriptCronPause,
		"CRON_RESUME":      scriptCronResume,
		"CRON_TRIGGER":     scriptCronTrigger,
		"CRON_ADVANCE":     scriptCronAdvance,
	}
	out := make(map[string]struct{ Src, SHA string }, len(all))
	for name, sc := range all {
		out[name] = struct{ Src, SHA string }{Src: sc.src, SHA: sc.sha}
	}
	return out
}

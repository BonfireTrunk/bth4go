package redis

import "strconv"

const (
	schemaField = "schema"

	fRevision       = "rev"
	fQueue          = "q"
	fWriteToken     = "wt"
	fType           = "ty"
	fPayloadVersion = "pv"
	fState          = "state"
	fAttempts       = "att"
	fMaxAttempts    = "max"
	fCreated        = "created"
	fDue            = "due"
	fStateChanged   = "sc"
	fData           = "data"
	fRunner         = "wid"
	fLease          = "lease"
	fClaimedAt      = "ca"
	fAccount        = "acc"
	fHeaders        = "hdr"
	fUniqueKey      = "uk"
	fKeyKeep        = "kk"
	fKeyUntil       = "ku"
	fRetryPolicy    = "rp"
	fSchedule       = "sid"
	fRetryOf        = "rof"
	fStartBy        = "sb"
	fMaxRunTime     = "mr"
	fCancelAt       = "cra"
	fCancelReason   = "crs"
	fProgress       = "prg"

	fCron        = "cron"
	fNext        = "next"
	fZone        = "zone"
	fMisfire     = "mf"
	fCatchUp     = "cum"
	fFixedDelay  = "fd"
	fOverlapSkip = "os"
	fPaused      = "paused"
	fTriggered   = "trg"

	fLabel     = "label"
	fStarted   = "started"
	fSeen      = "seen"
	fRunning   = "running"
	fAccepting = "accepting"
	fQueues    = "queues"
	fTypes     = "types"
)

// keys holds the Redis key names for one namespace. Every key carries the namespace as a
// hash tag ({ns}:) so all keys live in the same Redis Cluster slot; Lua scripts receive
// prefix as ARGV[1] and derive every other key from it.
type keys struct {
	namespace       string
	prefix          string
	meta            string
	seqID           string
	seqRunner       string
	leased          string
	cron            string
	cronDefinitions string
	paused          string
	startBy         string
	runners         string
	// Counter behind recurring definition revisions; it never resets so a recreated definition cannot reuse one.
	cronRevision string
}

func newKeys(namespace string) keys {
	prefix := "{" + namespace + "}:"
	return keys{
		namespace:       namespace,
		prefix:          prefix,
		meta:            prefix + "meta",
		seqID:           prefix + "seq:id",
		seqRunner:       prefix + "seq:worker",
		leased:          prefix + "leased",
		cron:            prefix + "cron",
		cronDefinitions: prefix + "crondefs",
		paused:          prefix + "paused",
		startBy:         prefix + "startby",
		runners:         prefix + "workers",
		cronRevision:    prefix + "cronrev",
	}
}

func (k keys) task(id int64) string {
	return k.prefix + "t:" + strconv.FormatInt(id, 10)
}

func (k keys) data(id int64) string {
	return k.prefix + "d:" + strconv.FormatInt(id, 10)
}

func (k keys) steps(id int64) string {
	return k.prefix + "st:" + strconv.FormatInt(id, 10)
}

func (k keys) failures(id int64) string {
	return k.prefix + "f:" + strconv.FormatInt(id, 10)
}

func (k keys) queue(qid, tid int) string {
	return k.prefix + "q:" + strconv.Itoa(qid) + ":" + strconv.Itoa(tid)
}

func (k keys) scheduled(qid int) string {
	return k.prefix + "sched:" + strconv.Itoa(qid)
}

func (k keys) index(state, qid int) string {
	return k.prefix + "idx:" + strconv.Itoa(state) + ":" + strconv.Itoa(qid)
}

func (k keys) activeTypes(qid int) string {
	return k.prefix + "active:" + strconv.Itoa(qid)
}

func (k keys) queueAll(qid int) string {
	return k.prefix + "qa:" + strconv.Itoa(qid)
}

func (k keys) typeSet(digest string) string {
	return k.prefix + "ts:" + digest
}

func (k keys) uniqueKey(key string) string {
	return k.prefix + "k:" + key
}

func (k keys) runner(id int) string {
	return k.prefix + "w:" + strconv.Itoa(id)
}

func (k keys) cronDefinition(scheduleID string) string {
	return k.prefix + "cron:" + scheduleID
}

// registry returns the registry hash key mapping name to ID for kind ("queue" or "type").
func (k keys) registry(kind string) string {
	return k.prefix + "reg:" + kind
}

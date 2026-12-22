// Copyright (c) 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import (
	"context"
	"time"
)

// MetricSample is the backend-neutral representation of one collected metric value.
type MetricSample struct {
	CollectedAt time.Time
	Database    string
	Context     string
	Name        string
	Help        string
	Type        string
	Value       float64
	Labels      map[string]string
}

type ScrapeSummary struct {
	StartedAt       time.Time
	FinishedAt      time.Time
	DurationSeconds float64
	TotalErrors     int
	SampleCount     int
}

// RuntimeSample describes one complete scheduler cycle. The PostgreSQL sink
// fills the write-phase fields after the sample transaction finishes.
type RuntimeSample struct {
	ObservedAt                     time.Time
	Scheduler                      string
	Trigger                        string
	ScraperInstance                string
	HAScope                        string
	ScheduledAt                    time.Time
	StartedAt                      time.Time
	CollectionFinishedAt           time.Time
	FinishedAt                     time.Time
	ConfiguredIntervalSeconds      float64
	ConfiguredQueryTimeoutSeconds  *float64
	SchedulingLagSeconds           float64
	CollectionDurationSeconds      float64
	PostgreSQLWriteDurationSeconds float64
	TotalDurationSeconds           float64
	MissedIntervals                int64
	DatabasesAttempted             int
	DatabasesSucceeded             int
	SampleCount                    int
	ErrorCount                     int
	PostgreSQLWriteSuccess         bool
	PostgreSQLErrorMessage         *string
}

type DatabaseStatusSample struct {
	CollectedAt         time.Time
	Database            string
	InstID              int64
	InstanceName        string
	InstanceStatus      string
	DatabaseStatus      string
	StartupTime         time.Time
	OpenMode            string
	DatabaseRole        string
	CDB                 string
	ConID               int64
	ConName             string
	PlatformName        string
	DBID                *int64
	DBUniqueName        *string
	DatabaseProduct     *string
	DatabaseEdition     *string
	DatabaseVersion     *string
	DatabaseVersionFull *string
	ProtectionMode      *string
	ProtectionLevel     *string
}

type InstanceSample struct {
	CollectedAt          time.Time
	Database             string
	InstID               int64
	UserSessions         int64
	ActiveUserSessions   int64
	BackgroundSessions   int64
	ProcessCount         int64
	CPUCount             *int64
	SGAMaxBytes          *int64
	PGAAggregateLimit    *int64
	SGAAllocatedBytes    *int64
	PGAAllocatedBytes    *int64
	PGAMaxAllocatedBytes *int64
}

type ResourceLimitSample struct {
	CollectedAt    time.Time
	Database       string
	InstID         int64
	ResourceName   string
	CurrentValue   int64
	MaxValue       int64
	InitialLimit   *int64
	LimitValue     *int64
	LimitUnlimited bool
}

type TablespaceSample struct {
	CollectedAt    time.Time
	Database       string
	Tablespace     string
	Contents       string
	UsedBytes      int64
	FreeBytes      int64
	MaxBytes       int64
	UsedPercent    float64
	AllocatedBytes *int64
}

type ASMDiskgroupSample struct {
	CollectedAt time.Time
	Database    string
	InstID      int64
	Name        string
	TotalBytes  int64
	FreeBytes   int64
	UsableBytes *int64
}

type SystemCounterSample struct {
	CollectedAt     time.Time
	Database        string
	InstID          int64
	ConID           int64
	StatName        string
	CumulativeValue int64
	DeltaValue      *int64
	IntervalSeconds *float64
	CounterReset    bool
}

type WaitClassSample struct {
	CollectedAt         time.Time
	Database            string
	InstID              int64
	ConID               int64
	WaitClass           string
	CumulativeWaitMicro int64
	DeltaWaitMicro      *int64
	IntervalSeconds     *float64
	CounterReset        bool
}

type SystemMetricSample struct {
	CollectedAt time.Time
	Database    string
	InstID      int64
	ConID       int64
	MetricName  string
	Value       float64
	Unit        *string
}

type DataGuardDestinationSample struct {
	CollectedAt           time.Time
	Database              string
	InstID                int64
	DestID                int64
	DestinationName       *string
	Target                *string
	Destination           *string
	Status                *string
	TransmitMode          *string
	Affirm                *string
	ValidNow              *string
	DBUniqueName          *string
	DestinationType       *string
	DatabaseMode          *string
	RecoveryMode          *string
	ProtectionMode        *string
	Synchronized          *string
	SynchronizationStatus *string
	GapStatus             *string
	ArchivedThread        *int64
	ArchivedSequence      *int64
	AppliedThread         *int64
	AppliedSequence       *int64
	AppliedSCN            *int64
	Error                 *string
}

type DataGuardLagSample struct {
	CollectedAt             time.Time
	Database                string
	DatabaseRole            string
	TransportLagSeconds     *float64
	ApplyLagSeconds         *float64
	ApplyFinishTimeSeconds  *float64
	EstimatedStartupSeconds *float64
	TimeComputed            *string
	DatumTime               *string
	DatumAgeSeconds         *float64
}

type DataGuardProcessSample struct {
	CollectedAt        time.Time
	Database           string
	InstID             int64
	DatabaseRole       string
	ApplyProcesses     int64
	TransportProcesses int64
	ApplyStatus        *string
	ThreadNumber       *int64
	SequenceNumber     *int64
}

type ScrapeStatusSample struct {
	CollectedAt     time.Time
	Database        string
	Collector       string
	Success         bool
	DurationSeconds float64
	SampleCount     int
	ErrorMessage    *string
}

type DatabaseConnectionStateSample struct {
	ObservedAt               time.Time
	Database                 string
	State                    string
	QueuedAt                 *time.Time
	LastFailureAt            *time.Time
	LastFailure              *string
	LastProbeAt              *time.Time
	LastProbeDurationSeconds *float64
	LastProbeError           *string
	ProbeAttempts            int64
	RecoveredAt              *time.Time
	ScraperInstance          string
}

// DiagnosticAlertEvent is immutable evidence collected from V$DIAG_ALERT_EXT.
type DiagnosticAlertEvent struct {
	EventID       string
	EventTime     time.Time
	CollectedAt   time.Time
	Database      string
	InstID        int64
	ConID         *int64
	ContainerName *string
	RecordID      int64
	ORACode       string
	MessageType   *int64
	MessageLevel  *int64
	MessageID     *string
	ProblemKey    *string
	// ORACode and FaultSignature describe the primary fault, which is the first
	// one in the message. They are kept so that one event row still names an
	// error, and so existing queries over this table keep working.
	// FaultSignature is derived by Harry, not reported by Oracle: it separates
	// two faults that share an ORA code when Oracle leaves PROBLEM_KEY null.
	FaultSignature *string
	// Faults holds every distinct fault found in the message. One alert-log
	// entry routinely reports a cascade, for example an ORA-00604 wrapper
	// around the ORA-01653 that actually caused it, and each of those is a
	// separate incident an operator has to see.
	Faults      []DiagnosticFault
	MessageText string
}

// DiagnosticFault is one Oracle error reported inside a diagnostic message,
// paired with the arguments that belong to that error rather than to another
// error in the same message.
type DiagnosticFault struct {
	ORACode        string
	FaultSignature string
}

// DiagnosticCheckpoint advances only in the same PostgreSQL transaction that
// persists the corresponding diagnostic events and incidents.
type DiagnosticCheckpoint struct {
	Database       string
	ScannedThrough time.Time
	UpdatedAt      time.Time
}

type OperationalSamples struct {
	DatabaseStatus        []DatabaseStatusSample
	Instances             []InstanceSample
	ResourceLimits        []ResourceLimitSample
	Tablespaces           []TablespaceSample
	ASMDiskgroups         []ASMDiskgroupSample
	SystemCounters        []SystemCounterSample
	WaitClasses           []WaitClassSample
	SystemMetrics         []SystemMetricSample
	DataGuardDestinations []DataGuardDestinationSample
	DataGuardLag          []DataGuardLagSample
	DataGuardProcesses    []DataGuardProcessSample
}

func (o OperationalSamples) Count() int {
	return len(o.DatabaseStatus) + len(o.Instances) + len(o.ResourceLimits) +
		len(o.Tablespaces) + len(o.ASMDiskgroups) + len(o.SystemCounters) +
		len(o.WaitClasses) + len(o.SystemMetrics) + len(o.DataGuardDestinations) +
		len(o.DataGuardLag) + len(o.DataGuardProcesses)
}

type SQLSample struct {
	CollectedAt          time.Time
	Database             string
	InstID               int64
	SQLID                string
	ChildNumber          *int64
	PlanHashValue        *int64
	ParsingSchemaName    *string
	Module               *string
	Executions           *int64
	ElapsedTimeMicro     *int64
	CPUTimeMicro         *int64
	UserIOWaitMicro      *int64
	ApplicationWaitMicro *int64
	ConcurrencyWaitMicro *int64
	ClusterWaitMicro     *int64
	BufferGets           *int64
	DiskReads            *int64
	DirectWrites         *int64
	RowsProcessed        *int64
	Fetches              *int64
	Loads                *int64
	Invalidations        *int64
	ParseCalls           *int64
	LastActiveTime       *time.Time
	SQLFullText          *string
}

type SQLTextSample struct {
	CollectedAt time.Time
	Database    string
	SQLID       string
	SQLFullText string
}

type SQLPlanKey struct {
	InstID        int64
	SQLID         string
	ChildNumber   int64
	PlanHashValue int64
}

type SQLPlanOperation struct {
	CollectedAt time.Time
	Database    string
	SQLPlanKey
	PlanLineID       int64
	ParentID         *int64
	Depth            *int64
	Position         *int64
	Operation        string
	Options          *string
	ObjectOwner      *string
	ObjectName       *string
	ObjectType       *string
	Optimizer        *string
	Cost             *int64
	Cardinality      *int64
	Bytes            *int64
	CPUCost          *int64
	IOCost           *int64
	TempSpace        *int64
	PartitionStart   *string
	PartitionStop    *string
	AccessPredicates *string
	FilterPredicates *string
}

type SessionSample struct {
	CollectedAt      time.Time
	Database         string
	InstID           int64
	SID              int64
	SerialNumber     *int64
	Username         *string
	Status           *string
	SQLID            *string
	SQLChildNumber   *int64
	PrevSQLID        *string
	Event            *string
	WaitClass        *string
	State            *string
	SecondsInWait    *int64
	BlockingInstance *int64
	BlockingSession  *int64
	Machine          *string
	Program          *string
	Module           *string
	Action           *string
	ServiceName      *string
	LogonTime        *time.Time
}

type BlockingSessionSample struct {
	CollectedAt      time.Time
	Database         string
	InstID           int64
	SID              int64
	SerialNumber     *int64
	Username         *string
	SQLID            *string
	Event            *string
	WaitClass        *string
	BlockingInstance *int64
	BlockingSession  *int64
	BlockingUsername *string
	BlockingSQLID    *string
	BlockingEvent    *string
}

type DatabaseActivitySample struct {
	CollectedAt           time.Time
	Database              string
	SampleID              int64
	SampleTime            time.Time
	InstID                int64
	SessionID             int64
	SessionSerialNumber   *int64
	SessionType           *string
	UserID                *int64
	SQLID                 *string
	SQLChildNumber        *int64
	SQLExecID             *int64
	SQLExecStart          *time.Time
	TopLevelSQLID         *string
	SessionState          *string
	Event                 *string
	WaitClass             *string
	WaitTimeMicro         *int64
	TimeWaitedMicro       *int64
	BlockingSession       *int64
	BlockingSessionSerial *int64
	BlockingInstID        *int64
	CurrentObjectID       *int64
	CurrentFileNumber     *int64
	CurrentBlockNumber    *int64
	Program               *string
	Module                *string
	Action                *string
	Machine               *string
	PGAAllocated          *int64
	TempSpaceAllocated    *int64
	ConID                 *int64
	SampleSource          string
	SampleDurationMicro   int64
	SQLPlanHashValue      *int64
	SQLFullPlanHashValue  *int64
	SQLPlanLineID         *int64
	ServiceHash           *int64
	ServiceName           *string
	ClientIdentifier      *string
}

type PerformanceSamples struct {
	SQL              []SQLSample
	SQLDetails       []SQLSample
	SQLTexts         []SQLTextSample
	SQLPlans         []SQLPlanOperation
	Sessions         []SessionSample
	BlockingSessions []BlockingSessionSample
	DatabaseActivity []DatabaseActivitySample
}

type SampleBatch struct {
	AdditionalMetrics        []MetricSample
	Performance              PerformanceSamples
	Operational              OperationalSamples
	ScrapeStatuses           []ScrapeStatusSample
	ConnectionStates         []DatabaseConnectionStateSample
	ConnectionStatesComplete bool
	DiagnosticEvents         []DiagnosticAlertEvent
	DiagnosticCheckpoints    []DiagnosticCheckpoint
	Runtime                  *RuntimeSample
}

func (b SampleBatch) Count() int {
	return len(b.AdditionalMetrics) + b.Performance.Count() + b.Operational.Count() +
		len(b.ScrapeStatuses) + len(b.ConnectionStates) + len(b.DiagnosticEvents)
}

func (p PerformanceSamples) Count() int {
	return len(p.SQL) + len(p.SQLDetails) + len(p.SQLTexts) + len(p.SQLPlans) +
		len(p.Sessions) + len(p.BlockingSessions) + len(p.DatabaseActivity)
}

type SampleSink interface {
	WriteSamples(ctx context.Context, batch SampleBatch, summary ScrapeSummary) error
	Close()
}

// DiagnosticEventSink adds the durable checkpoint read needed by the
// independent HARM collector. Keeping it separate avoids coupling normal
// collector test sinks and deployments to HARM.
type DiagnosticEventSink interface {
	SampleSink
	DiagnosticCheckpoint(ctx context.Context, database string) (time.Time, bool, error)
}

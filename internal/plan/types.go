// Package plan decides the next step for a replication group on Kubernetes.
//
// Next is a pure function. It gets the wanted state and one observation, and
// it names one step or the reason why there is none. It keeps nothing between
// two calls, so an operator that stops at any point goes on with the next
// observation.
package plan

import "time"

// Desired is the wanted state, taken from the resource.
type Desired struct {
	// Group is the name of the resource. Its members are Group-0, Group-1
	// and so on. The operator owns every name of this form.
	Group string
	// Members is the wanted number of voters.
	Members int
	// Image is the server image. Release is its version, or zero if the
	// image does not tell it.
	Image   string
	Release Release
	// Revision identifies everything that needs a new pod when it changes:
	// the image, the server flags of the user, the resources and the pod
	// template. The start flags in Start are not part of it.
	Revision string
	// Soak is the pause before the last member of an upgrade.
	Soak time.Duration
	// StorageClass is empty if any class is right.
	StorageClass string
	StorageSize  int64
	// RestoreFrom names the backup for a new group.
	RestoreFrom string
	// DeleteVolumes deletes the volumes together with the resource.
	DeleteVolumes bool
	Paused        bool
	// Deleted is true when the resource has a deletion time.
	Deleted bool
}

// Release is a server version. The zero value means unknown.
type Release struct{ Major, Minor, Patch int }

// Observed is one observation of the cluster and of the group. The servers are
// asked first and the objects are read after that. See Next.
type Observed struct {
	// Now must not jump. See Next.
	Now time.Time
	// Lease is true if the operator holds a fresh lease.
	Lease bool
	// Direct is true if every object was read from the API server after the
	// last step, and not from a cache. Next names no step without it.
	Direct bool
	Record Record
	// Shared is true if the secrets, the certificate and the Services of the
	// members exist.
	Shared bool
	// Users is true if the users of the operator exist in the group.
	Users bool
	// Services is true if the Services for clients exist.
	Services bool
	// Budget is minAvailable of the disruption budget. Zero means that there
	// is no budget.
	Budget int
	// Restore is the restore job, also one of an earlier resource.
	Restore Job
	// Refusal is the last refusal of the server, until a statement succeeds.
	Refusal Refusal
	// Members has an entry for each member name with an object or an answer.
	// It includes the claims, sets and pods of members that have left.
	Members map[string]Member
}

// Job is a restore job. It belongs to one claim and one backup.
type Job struct {
	State    JobState
	ClaimUID string
	Backup   string
}

// Refusal is the answer of the server to a statement that it did not run.
type Refusal struct {
	Kind   StepKind
	Member string
	Text   string
}

// JobState is the state of the restore job.
type JobState string

const (
	JobNone    JobState = ""
	JobRunning JobState = "Running"
	JobDone    JobState = "Done"
	JobFailed  JobState = "Failed"
)

// Member is everything that was seen under one member name.
type Member struct {
	Claim  *Claim
	Set    *Set
	Pod    *Pod
	Server *Server
	// Replace is true if a person asked for a replacement.
	Replace bool
}

// Claim is a volume claim.
type Claim struct {
	UID string
	// Lost is true if the claim has lost its volume.
	Lost bool
	// Deleting is true if somebody deleted the claim. It goes away as soon
	// as no pod uses it.
	Deleting bool
	Class    string
	Size     int64
	// Fixed is true if the storage cannot grow.
	Fixed bool
	// Refused is why the API server does not let the claim grow now, for
	// example a quota. A new claim of the wanted size would get the same
	// answer.
	Refused string
	Labels  Labels
}

// Labels are the notes on a claim. They outlive the resource.
type Labels struct {
	GroupID  string
	Identity string
	// NextMember is the lowest number that no member had so far.
	NextMember int
	// RestoredFrom is the backup that the group began with.
	RestoredFrom string
	// RetiredAt is the time when the operator saw that the member has left.
	RetiredAt time.Time
}

// Start holds the start flags that depend on the state of the group. A
// difference in them alone never restarts a member of the group.
type Start struct {
	// Create stands for --replication-create.
	Create bool
	// GroupID stands for --replication-group.
	GroupID string
	// Learner stands for --replication-join-as learner.
	Learner bool
	// Peers are the member names for --replication-peers.
	Peers []string
}

// Template is what a pod of a member is started with.
type Template struct {
	Image    string
	Revision string
	Start    Start
}

// Set is the StatefulSet of one member.
type Set struct {
	Template Template
	// Stopped is true if the set wants no pod.
	Stopped  bool
	Deleting bool
}

// Process says what is known about the server process of a pod.
type Process string

const (
	// ProcessUnknown means that the node does not report. The process may
	// still run.
	ProcessUnknown Process = ""
	// ProcessStopped means that no process runs: the pod is not scheduled,
	// or its container waits for the next start.
	ProcessStopped Process = "Stopped"
	ProcessRunning Process = "Running"
)

// Pod is the pod of one member.
type Pod struct {
	UID      string
	Template Template
	Process  Process
	// Started and Ready are the results of the probes.
	Started, Ready bool
	// ReadySince is the last time when this pod became ready, by the clock of
	// its node. It is zero if the pod never was, and it stays when the pod is
	// not ready any more.
	ReadySince time.Time
	// ProgressAt is the last time when the operator saw the phase or the
	// position of the server move, or saw the container for the first time.
	// It is a time of the operator's clock.
	ProgressAt time.Time
	Deleting   bool
	// Copy says how far the server is with its copy of the data, or is empty.
	Copy string
	// NoNode is why no node takes the pod, or empty.
	NoNode string
	// Evict is true if a drain wants the pod to leave and cannot make it.
	Evict bool
	// Renew is true if the pod has to start again although its settings are
	// right, for example because its server does not take a new certificate.
	Renew bool
}

// ServerState is the state of a server in SHOW REPLICATION GROUP.
type ServerState string

const (
	// ServerWaiting looks for a group or may not join.
	ServerWaiting ServerState = "waiting"
	// ServerJoining asked for a place or copies its first directory.
	ServerJoining ServerState = "joining"
	// ServerMember belongs to a group.
	ServerMember ServerState = "member"
	// ServerRemoved has learned that the group took it out.
	ServerRemoved ServerState = "removed"
)

// Server is the answer of one member to SHOW REPLICATION GROUP.
type Server struct {
	State ServerState
	// Reason and Detail say what a server without a group waits for.
	Reason, Detail string

	GroupID  string
	Identity string
	Term     uint64
	// Leader is the name of the leader that this member follows, or its own
	// name if it leads.
	Leader string
	// Leads is true if the role is leader.
	Leads bool
	// Fenced is writes_fenced.
	Fenced bool
	// Configuration is the index of the last change of the members.
	Configuration              uint64
	Voters, Incoming, Learners []Peer
	// Changes are the pending_changes of a leader. If a leader does not send
	// them, the reader puts one empty Change here, because an unknown change
	// blocks as every other one does.
	Changes []Change
	// Progress is what a leader knows about the other members.
	Progress []Progress
	// Tolerated is failures_tolerated of a leader.
	Tolerated int
	Release   Release
	// EntryVersion is the newest log entry version that the binary reads.
	// LogVersion is the newest one that the log uses. Zero means unknown.
	EntryVersion, LogVersion uint64
	// KnownFeatures has the feature bits that the binary knows, and
	// LogFeatures those that the log and the directory use.
	KnownFeatures, LogFeatures uint64
}

// ChangeState says how far a change of the members is.
type ChangeState string

const (
	// ChangeProposed is in the log of the leader and not committed.
	ChangeProposed ChangeState = "proposed"
	// ChangeJoint needs a majority of the present and of the next voters.
	ChangeJoint ChangeState = "joint"
	// ChangeWaiting is a replacement whose member still copies the data. It
	// blocks nothing.
	ChangeWaiting ChangeState = "waiting"
)

// Change is a change of the members that is not complete.
type Change struct {
	// Kind is join, add, remove or replace.
	Kind  string
	State ChangeState
	// Member is the member that the change is about. In a replacement it
	// loses its vote to Successor.
	Member    Peer
	Successor Peer
	// From is from_configuration, or zero if the leader does not know it.
	From uint64
}

// Peer is a member in the list of a group.
type Peer struct{ Name, Identity string }

// Progress is the leader's view of one other member.
type Progress struct {
	Name, Identity string
	Connected      bool
	// Matched is matched_index. It is zero until the member has confirmed
	// something to this leader.
	Matched uint64
	// Lag is the number of entries that the member is behind.
	Lag           uint64
	NeedsSnapshot bool
}

// Record is the part of the resource status that the planner needs. Only
// StepWriteRecord changes it.
type Record struct {
	GroupID       string
	Configuration uint64
	LogVersion    uint64
	LogFeatures   uint64
	// Release is the newest version that the voters ran.
	Release Release
	// NextMember is the lowest number that no member had so far.
	NextMember int
	Members    map[string]MemberRecord
	Bootstrap  *Bootstrap
	Operation  *Operation
	Update     *Update
}

// MemberRecord is what the operator noted about one member.
type MemberRecord struct {
	// ClaimUID is the only claim that this name ever gets.
	ClaimUID string
	Identity string
	// Listed is true once the group had this member in its list.
	Listed bool
	Voter  bool
}

// BootstrapMode says how a group begins.
type BootstrapMode string

const (
	BootstrapCreate  BootstrapMode = "Create"
	BootstrapRestore BootstrapMode = "Restore"
	// BootstrapAdopt looks for a group on volumes that existed before the
	// resource. It never creates one.
	BootstrapAdopt BootstrapMode = "Adopt"
)

// Bootstrap describes a group that is not complete yet.
type Bootstrap struct {
	Mode    BootstrapMode
	Founder string
	Members []string
	// Restored is true once the restore job has finished.
	Restored bool
}

// OperationKind is a kind of work on a complete group.
type OperationKind string

const (
	OperationGrow    OperationKind = "Grow"
	OperationShrink  OperationKind = "Shrink"
	OperationReplace OperationKind = "Replace"
	OperationRestart OperationKind = "Restart"
)

// Operation is the only work in progress.
type Operation struct {
	Kind   OperationKind
	Target string
	// Successor takes the vote of Target in a replacement.
	Successor string
	// PodUID is a pod that has to go although its template is right.
	PodUID string
	Since  time.Time
}

// Update is the last change of the image.
type Update struct {
	From, To string
	// Reads is the newest log entry version that From reads.
	Reads uint64
	// Knows has the feature bits that From knows.
	Knows uint64
	// Soak has the updated pods, by member name. The pause before the last
	// member counts from here, because the clock of a node can be wrong.
	Soak map[string]Soak
}

// Soak notes when the operator first saw a pod ready.
type Soak struct {
	PodUID     string
	ReadySince time.Time
	SeenAt     time.Time
}

// StepKind is a kind of step.
type StepKind string

const (
	// StepNone means that the wanted state is reached.
	StepNone StepKind = "None"
	// StepWait means that the operator has to look again later.
	StepWait StepKind = "Wait"
	// StepRefresh asks for an observation with Direct set.
	StepRefresh StepKind = "Refresh"
	// StepWriteRecord stores Record in the status.
	StepWriteRecord StepKind = "WriteRecord"
	// StepApplyShared makes the secrets, the certificate and the headless
	// Service.
	StepApplyShared StepKind = "ApplyShared"
	// StepCreateClaim creates the claim of Member with Claim.
	StepCreateClaim StepKind = "CreateClaim"
	// StepLabelClaim writes Labels to the claim UID of Member.
	StepLabelClaim StepKind = "LabelClaim"
	// StepResizeClaim raises the size of the claim UID of Member.
	StepResizeClaim StepKind = "ResizeClaim"
	// StepDeleteClaim deletes the claim UID of Member.
	StepDeleteClaim StepKind = "DeleteClaim"
	// StepRunRestore starts the restore job on the claim UID of Member. A
	// finished job of another claim or backup goes away first.
	StepRunRestore StepKind = "RunRestore"
	// StepApplySet creates or changes the StatefulSet of Member. If the
	// revision stays the same, only the start flags change. If Like is set,
	// everything but the name and the start flags comes from the set of that
	// member.
	StepApplySet StepKind = "ApplySet"
	// StepStopSet scales the StatefulSet of Member to zero.
	StepStopSet StepKind = "StopSet"
	// StepDeleteSet deletes the StatefulSet of Member.
	StepDeleteSet StepKind = "DeleteSet"
	// StepDeletePod deletes the pod UID of Member.
	StepDeletePod StepKind = "DeletePod"
	// StepSetBudget sets the disruption budget, or removes it at zero.
	StepSetBudget StepKind = "SetBudget"
	// StepTransfer runs TRANSFER LEADERSHIP TO To on Leader.
	StepTransfer StepKind = "Transfer"
	// StepAddMember runs ADD MEMBER Member on Leader.
	StepAddMember StepKind = "AddMember"
	// StepRemoveMember runs REMOVE MEMBER Member on Leader.
	StepRemoveMember StepKind = "RemoveMember"
	// StepReplaceMember runs REPLACE MEMBER Member WITH To on Leader.
	StepReplaceMember StepKind = "ReplaceMember"
	// StepCreateUsers creates the users of the operator on Leader.
	StepCreateUsers StepKind = "CreateUsers"
	// StepOpenServices creates the Services for clients.
	StepOpenServices StepKind = "OpenServices"
	// StepRemoveFinalizer lets the deleted resource go.
	StepRemoveFinalizer StepKind = "RemoveFinalizer"
)

func (k StepKind) acts() bool {
	return k != StepNone && k != StepWait && k != StepRefresh
}

// Step is one action. The operator sends every change of an object with the
// version that it observed, and every change of the members with
// Configuration, so a late or repeated step has no effect.
type Step struct {
	Kind   StepKind
	Member string
	// To is the next leader or the successor.
	To string
	// Like is the member whose set has the template.
	Like string
	// Leader is the member that runs the statement.
	Leader string
	// UID is the claim or the pod that the step is for.
	UID           string
	Configuration uint64
	Template      *Template
	Claim         *Claim
	Labels        *Labels
	Record        *Record
	MinAvailable  int
}

// Reason is a short fixed word for the status.
type Reason string

const (
	ReasonSettled   Reason = "Settled"
	ReasonStep      Reason = "Step"
	ReasonStaleView Reason = "StaleView"
	ReasonNoLease   Reason = "NoLease"
	ReasonPaused    Reason = "Paused"
	ReasonInvalid   Reason = "InvalidSpec"

	// A person has to decide.
	ReasonTwoGroups     Reason = "TwoGroups"
	ReasonNoGroup       Reason = "NoGroupOnVolumes"
	ReasonVolumesExist  Reason = "VolumesExist"
	ReasonFounderLost   Reason = "FounderLost"
	ReasonMajorityLost  Reason = "MajorityLost"
	ReasonRestoreFailed Reason = "RestoreFailed"

	// The image is refused.
	ReasonRollbackRefused  Reason = "RollbackRefused"
	ReasonDowngradeRefused Reason = "DowngradeRefused"

	// The operator waits.
	ReasonOldObjects   Reason = "OldObjects"
	ReasonRestoring    Reason = "Restoring"
	ReasonStarting     Reason = "Starting"
	ReasonNoNode       Reason = "NoNode"
	ReasonJoining      Reason = "Joining"
	ReasonStopping     Reason = "Stopping"
	ReasonNoLeader     Reason = "NoLeader"
	ReasonJointChange  Reason = "MembersChanging"
	ReasonQuorumAtRisk Reason = "QuorumAtRisk"
	ReasonSoak         Reason = "Soak"
	ReasonMemberAway   Reason = "MemberAway"
	ReasonStalled      Reason = "Stalled"

	// Only in warnings.
	ReasonVolumeLost  Reason = "VolumeLost"
	ReasonVolumeEmpty Reason = "VolumeEmpty"
	ReasonVolumeFixed Reason = "VolumeCannotGrow"
	ReasonVolumeKept  Reason = "VolumeKept"
	// ReasonPodKept is for a member that has left and whose node does not report.
	ReasonPodKept       Reason = "PodKept"
	ReasonForeignMember Reason = "ForeignMember"
	ReasonNodeUnknown   Reason = "NodeUnknown"
)

// Decision is the answer of Next.
type Decision struct {
	Step Step
	// Reason and Message say why this step comes now, or why there is none.
	Reason  Reason
	Message string
	// NeedsDecision is true if only a person can go on.
	NeedsDecision bool
	// Stalled is true if the work made no progress for a long time.
	Stalled bool
	// Warnings do not stop the work.
	Warnings []Warning
}

// Warning is a fact that a person should know.
type Warning struct {
	Reason  Reason
	Member  string
	Message string
}

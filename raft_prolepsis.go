package raft

import (
	"bytes"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// StageStorage is implemented by a Storage that persists stage entries. Without
// it, stage entries are lost on restart.
type StageStorage interface {
	// StageEntries returns all persisted stage entries.
	StageEntries() ([]*pb.StageEntry, error)
}

// prolepsis is the state of the raft struct that only Prolepsis uses.
type prolepsis struct {
	prolepsisOn      bool
	nomineeHeadStart int

	// nominations maps a term to its nominated proleptor. It holds the first
	// committed nomination of each term. nominationsRead is the highest log
	// index that has been read for nominations.
	nominations     map[uint64]uint64
	nominationsRead uint64
	// nominated is the latest nomination that this server appended as leader. It
	// may not be in force, since it can be uncommitted or can name a term that
	// already has a nomination.
	nominated *pb.Nomination

	// stageEntries holds the stage entries of this server in the order they
	// were added. The entries before stageEntriesOffered were handed to the
	// application.
	stageEntries        []*pb.StageEntry
	stageEntriesOffered int
	// stageDropped is the highest term through which stage entries have been
	// dropped.
	stageDropped uint64

	// stageMatchSeq[j] is the largest seq of stage entry that j has accepted.
	stageMatchSeq map[uint64]uint64
	// stageSent[j] is the largest seq of stage entry sent to j.
	stageSent map[uint64]uint64
	// voterStageEntries[j] holds the stage entries j reported in its vote
	// response.
	voterStageEntries map[uint64][]*pb.StageEntry

	// proposalBuf holds client requests that reached the next proleptor before
	// it can stage them. proposalClock counts ticks; requests older than
	// 2*electionTimeout ticks are not staged.
	proposalBuf     []bufferedProposal
	proposalClock   uint64
	proposalBufSize int
}

type bufferedProposal struct {
	data []byte
	at   uint64
}

// defaultMaxBufferedProposals is used when Config.MaxBufferedProposals is 0.
const defaultMaxBufferedProposals = 1024

func (r *raft) initProlepsis(c *Config) {
	r.prolepsisOn = c.Prolepsis
	r.nomineeHeadStart = c.NomineeHeadStart
	if r.nomineeHeadStart == 0 {
		r.nomineeHeadStart = max(1, c.ElectionTick/5)
	}
	r.nominations = map[uint64]uint64{}
	r.proposalBufSize = c.MaxBufferedProposals
	if r.proposalBufSize == 0 {
		r.proposalBufSize = defaultMaxBufferedProposals
	}
	r.resetElectionStage()
	if !c.Prolepsis {
		return
	}
	entries, err := c.Storage.(StageStorage).StageEntries()
	if err != nil {
		panic(err)
	}
	r.stageEntries = entries
	r.stageEntriesOffered = len(entries)
}

func (r *raft) resetElectionStage() {
	r.stageMatchSeq = map[uint64]uint64{}
	r.stageSent = map[uint64]uint64{}
	r.voterStageEntries = map[uint64][]*pb.StageEntry{}
}

// prolepsisEnabled reports whether Prolepsis is configured and the
// configuration is not joint; the super-quorum is not defined for a joint
// configuration.
func (r *raft) prolepsisEnabled() bool {
	return r.prolepsisOn && len(r.trk.Config.Voters[1]) == 0
}

// proleptorOf returns the proleptor of term, or None if the term has none.
func (r *raft) proleptorOf(term uint64) uint64 {
	return r.nominations[term]
}

// updateNominations records the nominations that were committed since the last
// call. A nomination counts only if it is for the current or a later term and
// after the term of its entry, and only the first one of a term counts. It runs
// wherever the commit index can advance: at the end of Step, and at start-up.
func (r *raft) updateNominations() {
	if !r.prolepsisOn {
		return
	}
	hi := r.raftLog.committed
	lo := max(r.nominationsRead+1, r.raftLog.firstIndex())
	if lo > hi {
		r.nominationsRead = max(r.nominationsRead, hi)
		return
	}
	ents, err := r.raftLog.slice(lo, hi+1, noLimit)
	if err != nil {
		r.logger.Panicf("unexpected error reading committed entries (%v)", err)
	}
	changed := false
	for _, e := range ents {
		if e.GetType() != pb.EntryNomination {
			continue
		}
		var n pb.Nomination
		if err := proto.Unmarshal(e.GetData(), &n); err != nil {
			continue
		}
		t := n.GetTerm()
		if _, ok := r.nominations[t]; !ok && t >= r.Term && t > e.GetTerm() && n.GetProleptor() != None {
			r.nominations[t] = n.GetProleptor()
			changed = true
		}
	}
	r.nominationsRead = hi
	if changed && r.state == StateFollower {
		r.resetRandomizedElectionTimeout()
	}
}

// forgetNominations drops the nominations of terms before the current one.
func (r *raft) forgetNominations() {
	for t := range r.nominations {
		if t < r.Term {
			delete(r.nominations, t)
		}
	}
}

// isProleptorRequest reports whether m asks for leadership, or stages an entry,
// on behalf of the proleptor of the nomination in force, for the term of that
// nomination. A proleptor that the leader has replaced is not exempt.
func (r *raft) isProleptorRequest(m *pb.Message) bool {
	t := m.GetType()
	if (t != pb.MsgRequestLeadership && t != pb.MsgStageApp) || !r.prolepsisEnabled() {
		return false
	}
	term, proleptor := r.currentNomination()
	return m.GetTerm() == term && m.GetFrom() == proleptor
}

// nextVoter returns the first voter that is eligible, going around the voters in
// the order of their IDs from the one after the given ID, or None.
func (r *raft) nextVoter(after uint64, eligible func(id uint64) bool) uint64 {
	ids := r.sortedVoterIDs()
	i := slices.Index(ids, after)
	for k := 1; k <= len(ids); k++ {
		if id := ids[(i+k+len(ids))%len(ids)]; id != after && eligible(id) {
			return id
		}
	}
	return None
}

// nominateNext nominates the voter after this server, in the order of IDs, as
// the proleptor of the next term.
func (r *raft) nominateNext() {
	r.nominated = nil
	if !r.prolepsisEnabled() {
		return
	}
	if id := r.nextVoter(r.id, func(uint64) bool { return true }); id != None {
		r.nominate(r.Term+1, id)
	}
}

// renominate nominates the next voter that answered, after the nominee in the
// order of IDs, as the proleptor of the term after the nomination in force, if
// the nominee did not answer since the last check. The nomination in force is
// the latest committed one, or a later one that this leader appended and that
// is not committed yet. A nomination of this leader for a term that already has
// one does not count, since the first one of a term is the one in force.
func (r *raft) renominate() {
	if !r.prolepsisEnabled() {
		return
	}
	term, nominee := r.currentNomination()
	if n := r.nominated; n != nil && n.GetTerm() > term {
		term, nominee = n.GetTerm(), n.GetProleptor()
	}
	if term == 0 {
		r.nominateNext()
		return
	}
	if nominee != r.id && r.isRecentlyActive(nominee) {
		return
	}
	next := r.nextVoter(nominee, func(id uint64) bool { return id != r.id && r.isRecentlyActive(id) })
	if next != None {
		r.nominate(term+1, next)
	}
}

// isRecentlyActive reports whether the leader heard from id since its last check.
func (r *raft) isRecentlyActive(id uint64) bool {
	pr := r.trk.Progress[id]
	return pr != nil && pr.RecentActive
}

func (r *raft) nominate(term, proleptor uint64) {
	data, err := proto.Marshal(&pb.Nomination{Term: new(term), Proleptor: new(proleptor)})
	if err != nil {
		r.logger.Panicf("cannot encode a nomination (%v)", err)
	}
	if !r.appendEntry(&pb.Entry{Type: pb.EntryNomination.Enum(), Data: data}) {
		r.logger.Warningf("%x dropped the nomination of %x for term %d", r.id, proleptor, term)
		return
	}
	r.nominated = &pb.Nomination{Term: new(term), Proleptor: new(proleptor)}
}

func (r *raft) voterIDs() idSet { return r.trk.Voters.IDs() }

func (r *raft) sortedVoterIDs() []uint64 { return slices.Sorted(maps.Keys(r.voterIDs())) }

func (r *raft) logView() logView { return raftLogView{r.raftLog} }

// currentNomination returns the latest committed nomination for a term after
// the current one, and None if there is none.
func (r *raft) currentNomination() (term, proleptor uint64) {
	for t, p := range r.nominations {
		if t > r.Term && t > term {
			term, proleptor = t, p
		}
	}
	return term, proleptor
}

// isNominee reports whether this server campaigns as a proleptor instead of as
// a candidate when its election timeout elapses.
func (r *raft) isNominee() bool {
	_, p := r.currentNomination()
	return r.prolepsisEnabled() && r.state == StateFollower && p == r.id
}

func (r *raft) pastStageEntries(term uint64) []*pb.StageEntry {
	return pastStageEntries(r.id, r.stageEntries, term)
}

// reportedStageEntries returns the stage entries to attach to a response to a
// vote request of the given type and term.
func (r *raft) reportedStageEntries(voteMsg pb.MessageType, term uint64) []*pb.StageEntry {
	if voteMsg != pb.MsgVote || !r.prolepsisEnabled() {
		return nil
	}
	return r.pastStageEntries(term)
}

func (r *raft) recordReportedStageEntries(m *pb.Message) {
	if r.state != StateCandidate || !r.prolepsisEnabled() {
		return
	}
	r.voterStageEntries[m.GetFrom()] = unionStageEntries(r.voterStageEntries[m.GetFrom()], m.GetStageEntries())
}

// nextUnstableStageEntries returns the stage entries that the application has
// not yet persisted.
func (r *raft) nextUnstableStageEntries() []*pb.StageEntry {
	return slices.Clone(r.stageEntries[r.stageEntriesOffered:])
}

func (r *raft) acceptStageEntries(n int) { r.stageEntriesOffered += n }

func (r *raft) hasNextUnstableStageEntries() bool {
	return r.stageEntriesOffered < len(r.stageEntries)
}

// stageDroppable returns the highest term up to which the stage entries are no
// longer needed, or 0. The stage entries of a term are no longer needed once
// their canonical form is a committed and stable prefix of the log. The current
// term never qualifies, since a proleptor keeps adding stage entries to it.
func (r *raft) stageDroppable() uint64 {
	var best uint64
	for term := range r.stageTerms() {
		if term <= r.stageDropped || term >= r.Term {
			continue
		}
		last := lastLogIfCanonicalized(latestStageEntry(stageEntriesOfTerm(r.stageEntries, term)))
		l := r.logView()
		if last.index <= r.raftLog.committed && last.index < r.raftLog.unstable.offset && l.termAt(last.index) == term && l.canonicalizedAt(last.index) {
			best = max(best, term)
		}
	}
	if best == 0 {
		return 0
	}
	for i, e := range r.stageEntries {
		if e.GetTerm() <= best && i >= r.stageEntriesOffered {
			return 0
		}
	}
	return best
}

func (r *raft) stageTerms() map[uint64]struct{} {
	terms := map[uint64]struct{}{}
	for _, e := range r.stageEntries {
		terms[e.GetTerm()] = struct{}{}
	}
	return terms
}

// dropStages removes the stage entries of terms up to term.
func (r *raft) dropStages(term uint64) {
	if term <= r.stageDropped {
		return
	}
	kept := r.stageEntries[:0:0]
	for _, e := range r.stageEntries {
		if e.GetTerm() > term {
			kept = append(kept, e)
		}
	}
	r.stageEntriesOffered -= len(r.stageEntries) - len(kept)
	r.stageEntries = kept
	r.stageDropped = term
}

func (r *raft) addStageEntry(e *pb.StageEntry) {
	if !containsStageEntry(r.stageEntries, e) {
		r.stageEntries = append(r.stageEntries, e)
	}
}

func (r *raft) becomeProleptor(term uint64) {
	if r.state == StateLeader {
		panic("invalid transition [leader -> proleptor]")
	}
	r.step = stepProleptor
	r.reset(term)
	r.resetElectionStage()
	r.tick = r.tickProleptor
	r.state = StateProleptor
	r.logger.Infof("%x became proleptor at term %d", r.id, r.Term)
}

// campaignProleptor makes this server the proleptor of term, which can be later
// than the next term, and asks every voter for leadership.
func (r *raft) campaignProleptor(term uint64) {
	r.becomeProleptor(term)
	last := lastLog(r.logView())
	for _, id := range r.sortedVoterIDs() {
		if id == r.id {
			// The proleptor votes for itself only if its log passes the same
			// check against its past stage entries that a voter applies.
			grant := isLastLogReadyForNewStage(last, r.pastStageEntries(term))
			if grant {
				r.Vote = r.id
			}
			r.send(&pb.Message{To: new(id), Term: new(term), Type: pb.MsgRequestLeadershipResp.Enum(), Reject: new(!grant)})
			continue
		}
		r.sendRequestLeadership(id, last)
	}
}

func (r *raft) sendRequestLeadership(to uint64, last logEnd) {
	r.logger.Infof("%x [logterm: %d, index: %d] sent %s request to %x at term %d",
		r.id, last.term, last.index, pb.MsgRequestLeadership, to, r.Term)
	r.send(&pb.Message{
		To: new(to), Term: new(r.Term), Type: pb.MsgRequestLeadership.Enum(),
		Index: new(last.index), LogTerm: new(last.term), LogCanonicalized: new(last.canonicalized),
	})
}

func (r *raft) tickProleptor() {
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		last := lastLog(r.logView())
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if pr.IsLearner {
				return
			}
			if _, voted := r.trk.Votes[id]; !voted && id != r.id {
				r.sendRequestLeadership(id, last)
			}
			r.resendStageApp(id)
		})
	}
	r.tickElection()
}

func stepProleptor(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		return r.proposeStage(m)
	case pb.MsgApp:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleAppendEntries(m)
	case pb.MsgHeartbeat:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleHeartbeat(m)
	case pb.MsgSnap:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleSnapshot(m)
	case pb.MsgRequestLeadershipResp:
		gr, rj, res := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		r.logger.Infof("%x has received %d %s votes and %d vote rejections", r.id, gr, m.GetType(), rj)
		r.flushProposalBuffer()
		switch res {
		case quorum.VoteWon:
			r.becomeLeaderFromProleptor()
			r.bcastAppend()
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgStageAppResp:
		r.handleStageAppResp(m)
		r.sendStageApp(m.GetFrom())
	case pb.MsgTimeoutNow:
		r.logger.Debugf("%x [term %d state %v] ignored MsgTimeoutNow from %x", r.id, r.Term, r.state, m.GetFrom())
	}
	return nil
}

// nextProleptor returns the proleptor of the next term, or None when
// Prolepsis is disabled.
func (r *raft) nextProleptor() uint64 {
	if !r.prolepsisEnabled() {
		return None
	}
	_, p := r.currentNomination()
	return p
}

// KeepAtNextProleptor, set as the Context of a MsgProp stepped into a Node,
// marks a request that the client also sent to the leader. The proleptor of the
// next term keeps it while it is a follower instead of forwarding it to the
// leader; any other server handles it as usual.
var KeepAtNextProleptor = []byte("prolepsis-keep")

// IsKeptAtNextProleptor reports whether m carries KeepAtNextProleptor.
func IsKeptAtNextProleptor(m *pb.Message) bool {
	return m.GetType() == pb.MsgProp && bytes.Equal(m.GetContext(), KeepAtNextProleptor)
}

// bufferProposal keeps the entries of a MsgProp until this server can stage
// them. The buffer is bounded; the oldest requests are dropped first.
func (r *raft) bufferProposal(m *pb.Message) error {
	for _, e := range m.GetEntries() {
		if e.GetType() != pb.EntryNormal {
			r.logger.Infof("%x cannot stage a %s entry; dropping proposal", r.id, e.GetType())
			return ErrProposalDropped
		}
	}
	for _, e := range m.GetEntries() {
		r.proposalBuf = append(r.proposalBuf, bufferedProposal{data: slices.Clone(e.GetData()), at: r.proposalClock})
	}
	if over := len(r.proposalBuf) - r.proposalBufSize; over > 0 {
		r.proposalBuf = slices.Delete(r.proposalBuf, 0, over)
	}
	return nil
}

// noteLeaderContact is called when a follower hears from its leader. It drops
// the buffered requests older than a heartbeat interval: the live leader has
// seen them, so they are committed or will be retried by the client.
func (r *raft) noteLeaderContact() {
	if len(r.proposalBuf) == 0 {
		return
	}
	slack := uint64(r.heartbeatTimeout)
	keep := slices.IndexFunc(r.proposalBuf, func(p bufferedProposal) bool { return p.at+slack >= r.proposalClock })
	if keep < 0 {
		keep = len(r.proposalBuf)
	}
	r.proposalBuf = slices.Delete(r.proposalBuf, 0, keep)
}

// freshProposals returns the kept requests that are young enough to stage.
func (r *raft) freshProposals() [][]byte {
	ttl := 2 * uint64(r.electionTimeout)
	var values [][]byte
	for _, p := range r.proposalBuf {
		if r.proposalClock-p.at <= ttl {
			values = append(values, p.data)
		}
	}
	return values
}

func (r *raft) canStage() bool {
	return r.prolepsisEnabled() && r.state == StateProleptor && r.trk.Votes[r.id]
}

// stageValues adds one stage entry of the current term per value.
func (r *raft) stageValues(values [][]byte) {
	last := lastLog(r.logView())
	for _, v := range values {
		r.addStageEntry(&pb.StageEntry{
			Term:      new(r.Term),
			Seq:       new(maxStageEntrySeq(r.stageEntries, r.Term) + 1),
			BaseIndex: new(last.index),
			BaseTerm:  new(last.term),
			Data:      v,
			Proleptor: new(r.id),
		})
	}
}

// flushProposalBuffer stages the buffered requests that are still fresh.
func (r *raft) flushProposalBuffer() {
	if len(r.proposalBuf) == 0 || !r.canStage() {
		return
	}
	values := r.freshProposals()
	r.proposalBuf = nil
	if len(values) > 0 {
		r.logger.Infof("%x stages %d buffered requests at term %d", r.id, len(values), r.Term)
		r.stageValues(values)
		r.bcastStageApp()
	}
}

func (r *raft) proposeStage(m *pb.Message) error {
	if !r.prolepsisEnabled() {
		r.logger.Infof("%x cannot stage entries at term %d; dropping proposal", r.id, r.Term)
		return ErrProposalDropped
	}
	if !r.canStage() {
		return r.bufferProposal(m)
	}
	var values [][]byte
	for _, e := range m.GetEntries() {
		if e.GetType() != pb.EntryNormal {
			r.logger.Infof("%x cannot stage a %s entry; dropping proposal", r.id, e.GetType())
			return ErrProposalDropped
		}
		values = append(values, e.GetData())
	}
	r.stageValues(values)
	r.bcastStageApp()
	return nil
}

func (r *raft) sendStageEntry(to uint64, e *pb.StageEntry) {
	r.send(&pb.Message{To: new(to), Type: pb.MsgStageApp.Enum(), StageEntries: []*pb.StageEntry{e}})
}

// sendStageApp sends to the stage entries of the current term that it has not
// been sent yet, up to MaxInflightMsgs entries past the last one it accepted.
// The receiver accepts only the next seq; a tick resends the first missing one.
func (r *raft) sendStageApp(to uint64) {
	if to == r.id || r.state != StateProleptor {
		return
	}
	match := r.stageMatchSeq[to]
	sent := max(r.stageSent[to], match)
	limit := match + uint64(max(r.trk.MaxInflight, 1))
	for _, e := range stageEntriesOfTerm(r.stageEntries, r.Term) {
		if e.GetSeq() > sent && e.GetSeq() <= limit {
			r.sendStageEntry(to, e)
			sent = e.GetSeq()
		}
	}
	r.stageSent[to] = sent
}

// resendStageApp sends the first stage entry that to has not accepted.
// sendStageApp widens the window again once to responds.
func (r *raft) resendStageApp(to uint64) {
	if to == r.id || r.state != StateProleptor {
		return
	}
	match := r.stageMatchSeq[to]
	r.stageSent[to] = match
	for _, e := range stageEntriesOfTerm(r.stageEntries, r.Term) {
		if e.GetSeq() == match+1 {
			r.sendStageEntry(to, e)
			r.stageSent[to] = e.GetSeq()
			return
		}
	}
}

func (r *raft) bcastStageApp() {
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		r.sendStageApp(id)
	})
}

func (r *raft) handleStageAppResp(m *pb.Message) {
	if !r.prolepsisEnabled() || m.GetTerm() != r.Term {
		return
	}
	r.stageMatchSeq[m.GetFrom()] = max(r.stageMatchSeq[m.GetFrom()], m.GetIndex())
}

func (r *raft) handleRequestLeadership(m *pb.Message) {
	if !r.prolepsisEnabled() {
		return
	}
	their := logEnd{term: m.GetLogTerm(), canonicalized: m.GetLogCanonicalized(), index: m.GetIndex()}
	mine := lastLog(r.logView())
	logOk := (their.term > mine.term || (their.term == mine.term && their.index >= mine.index)) &&
		isLastLogReadyForNewStage(their, r.pastStageEntries(m.GetTerm()))
	grant := m.GetTerm() == r.Term &&
		(r.Vote == None || r.Vote == m.GetFrom()) &&
		r.proleptorOf(m.GetTerm()) == m.GetFrom() &&
		logOk
	r.send(&pb.Message{To: m.From, Term: new(r.Term), Type: pb.MsgRequestLeadershipResp.Enum(), Reject: new(!grant)})
	if grant {
		r.electionElapsed = 0
		r.Vote = m.GetFrom()
	}
}

func (r *raft) handleStageApp(m *pb.Message) {
	if !r.prolepsisEnabled() || len(m.GetStageEntries()) != 1 {
		return
	}
	e := m.GetStageEntries()[0]
	mine := lastLog(r.logView())
	isEntrySequential := e.GetSeq() == 1
	for _, previous := range stageEntriesOfTerm(r.stageEntries, m.GetTerm()) {
		if previous.GetSeq()+1 == e.GetSeq() {
			isEntrySequential = true
		}
	}
	canAccept := e.GetTerm() == m.GetTerm() &&
		e.GetProleptor() == m.GetFrom() &&
		m.GetTerm() == r.Term &&
		(r.Vote == None || r.Vote == m.GetFrom()) &&
		r.proleptorOf(m.GetTerm()) == m.GetFrom() &&
		isEntrySequential &&
		mine.index == e.GetBaseIndex() &&
		mine.term == e.GetBaseTerm() &&
		isLastLogReadyForNewStage(mine, r.pastStageEntries(m.GetTerm()))
	if !canAccept {
		return
	}
	r.Vote = m.GetFrom()
	r.addStageEntry(e)
	r.electionElapsed = 0
	r.send(&pb.Message{To: m.From, Type: pb.MsgStageAppResp.Enum(), Index: new(e.GetSeq())})
}

// appendCanonicalEntries replaces the log after keep with added.
func (r *raft) appendCanonicalEntries(keep uint64, added []*pb.Entry) {
	for i, e := range added {
		e.Index = new(keep + 1 + uint64(i))
	}
	// raftLog.append panics when it would rewrite committed entries, even with
	// identical content, so skip the prefix of added that the log already holds.
	for len(added) > 0 && added[0].GetIndex() <= r.raftLog.lastIndex() {
		existing, err := r.raftLog.slice(added[0].GetIndex(), added[0].GetIndex()+1, noLimit)
		if err != nil || len(existing) != 1 {
			break
		}
		x, a := existing[0], added[0]
		if x.GetTerm() != a.GetTerm() || x.GetCanonicalized() != a.GetCanonicalized() || !bytes.Equal(x.GetData(), a.GetData()) {
			break
		}
		added = added[1:]
	}
	if len(added) == 0 {
		return
	}
	r.raftLog.append(added...)
}

// becomeLeaderFromCandidate appends the stage entries that a quorum of voters
// reported to the log, in canonical form, and becomes leader. It reports
// whether the server became leader.
func (r *raft) becomeLeaderFromCandidate() bool {
	if !r.prolepsisEnabled() {
		r.becomeLeader()
		return true
	}
	entries := canonicalizableStageEntries(r.voterStageEntries, r.voterIDs())
	if !isLogReadyForLeadership(r.logView(), entries) {
		r.logger.Infof("%x cannot become leader at term %d: its log does not reach the base of the latest stage entry", r.id, r.Term)
		return false
	}
	keep, added := canonicalize(r.logView(), entries)
	if len(added) > 0 {
		r.logger.Infof("%x canonicalized %d stage entries of term %d after index %d (log length %d)",
			r.id, len(added), added[0].GetTerm(), keep, r.raftLog.lastIndex())
	}
	r.appendCanonicalEntries(keep, added)
	r.becomeLeader()
	return true
}

func (r *raft) becomeLeaderFromProleptor() {
	// Requests buffered before the proleptor could stage go to the log as
	// ordinary entries of the new leader.
	pending := r.freshProposals()
	added := canonicalLogEntries(r.stageEntries, r.Term)
	r.appendCanonicalEntries(r.raftLog.lastIndex(), added)
	r.becomeLeader()
	if len(pending) > 0 {
		es := make([]*pb.Entry, len(pending))
		for i, v := range pending {
			es[i] = &pb.Entry{Data: v}
		}
		r.appendEntry(es...)
	}
}

// maybeCommitStage advances the commit index to the last stage entry accepted
// by a super-quorum, but not past what this leader has persisted. It returns
// true if the commit index changed.
func (r *raft) maybeCommitStage() bool {
	if !r.prolepsisEnabled() || r.state != StateLeader {
		return false
	}
	index := stageAckedIndex(r.id, r.stageEntries, r.Term, r.stageMatchSeq, r.voterIDs())
	if pr := r.trk.Progress[r.id]; pr != nil {
		index = min(index, pr.Match)
	}
	if index <= r.raftLog.committed {
		return false
	}
	r.raftLog.commitTo(index)
	return true
}

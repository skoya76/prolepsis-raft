package raft

import (
	pb "go.etcd.io/raft/v3/raftpb"
)

// logView is the read access to a log that the definitions need. Indexes start
// at 1; an empty log has lastIndex 0.
type logView interface {
	lastIndex() uint64
	termAt(index uint64) uint64
	canonicalizedAt(index uint64) bool
}

// raftLogView is the logView of a raftLog. Compacted entries are read as
// canonicalized and of term 0, which can only make a voter refuse and a
// candidate wait.
type raftLogView struct{ l *raftLog }

func (v raftLogView) lastIndex() uint64 { return v.l.lastIndex() }

func (v raftLogView) termAt(index uint64) uint64 {
	t, err := v.l.term(index)
	if err == ErrCompacted {
		return 0
	}
	if err != nil {
		v.l.logger.Panicf("unexpected error when getting the term at %d: %v", index, err)
	}
	return t
}

func (v raftLogView) canonicalizedAt(index uint64) bool {
	ents, err := v.l.slice(index, index+1, noLimit)
	if err == ErrCompacted {
		return true
	}
	if err != nil || len(ents) != 1 {
		v.l.logger.Panicf("unexpected error when getting the entry at %d: %v", index, err)
	}
	return ents[0].GetCanonicalized()
}

// logEnd identifies the last entry of a log.
type logEnd struct {
	term          uint64
	canonicalized bool
	index         uint64
}

// succeq reports whether x is at least as up-to-date as y. Within a term, a
// log ending in a non-canonicalized entry is ahead of one ending in a
// canonicalized entry.
func (x logEnd) succeq(y logEnd) bool {
	if x.term > y.term {
		return true
	}
	if x.term != y.term {
		return false
	}
	if !x.canonicalized && y.canonicalized {
		return true
	}
	return x.canonicalized == y.canonicalized && x.index >= y.index
}

func lastLog(l logView) logEnd {
	n := l.lastIndex()
	if n == 0 {
		return logEnd{}
	}
	return logEnd{term: l.termAt(n), canonicalized: l.canonicalizedAt(n), index: n}
}

// lastLogIfCanonicalized returns the end of a log in which entry is the last
// canonicalized entry.
func lastLogIfCanonicalized(entry *pb.StageEntry) logEnd {
	return logEnd{term: entry.GetTerm(), canonicalized: true, index: entry.GetBaseIndex() + entry.GetSeq()}
}

// isLastLogReadyForNewStage reports whether a log ending at last is at least
// as up-to-date as each of entries once canonicalized.
func isLastLogReadyForNewStage(last logEnd, entries []*pb.StageEntry) bool {
	for _, entry := range entries {
		if !last.succeq(lastLogIfCanonicalized(entry)) {
			return false
		}
	}
	return true
}

func stageEntriesOfTerm(entries []*pb.StageEntry, stageTerm uint64) []*pb.StageEntry {
	var out []*pb.StageEntry
	for _, entry := range entries {
		if entry.GetTerm() == stageTerm {
			out = append(out, entry)
		}
	}
	return out
}

func maxStageEntrySeq(entries []*pb.StageEntry, stageTerm uint64) uint64 {
	var m uint64
	for _, entry := range stageEntriesOfTerm(entries, stageTerm) {
		m = max(m, entry.GetSeq())
	}
	return m
}

// canonicalLogEntries returns the stage entries of stageTerm as log entries,
// ordered by seq. The index of the returned entries is left unset.
func canonicalLogEntries(entries []*pb.StageEntry, stageTerm uint64) []*pb.Entry {
	n := maxStageEntrySeq(entries, stageTerm)
	out := make([]*pb.Entry, 0, n)
	for seq := uint64(1); seq <= n; seq++ {
		var data []byte
		found := false
		for _, entry := range stageEntriesOfTerm(entries, stageTerm) {
			if entry.GetSeq() == seq {
				data, found = entry.GetData(), true
				break
			}
		}
		if !found {
			panic("stage entries of a term are not contiguous")
		}
		out = append(out, &pb.Entry{
			Term:          new(stageTerm),
			Data:          data,
			Canonicalized: new(true),
		})
	}
	return out
}

// latestStageEntry returns the entry with the highest seq of the highest term
// in entries, which must not be empty.
func latestStageEntry(entries []*pb.StageEntry) *pb.StageEntry {
	var latestTerm uint64
	for _, entry := range entries {
		latestTerm = max(latestTerm, entry.GetTerm())
	}
	n := maxStageEntrySeq(entries, latestTerm)
	for _, entry := range stageEntriesOfTerm(entries, latestTerm) {
		if entry.GetSeq() == n {
			return entry
		}
	}
	panic("no latest stage entry")
}

// isLogBehindStages reports whether l is less up-to-date than the latest of
// entries once canonicalized.
func isLogBehindStages(l logView, entries []*pb.StageEntry) bool {
	if len(entries) == 0 {
		return false
	}
	return !lastLog(l).succeq(lastLogIfCanonicalized(latestStageEntry(entries)))
}

// isLogReadyForLeadership reports whether l can be canonicalized with entries,
// that is, whether l holds the base of the latest stage entry when it is
// behind.
func isLogReadyForLeadership(l logView, entries []*pb.StageEntry) bool {
	if !isLogBehindStages(l, entries) {
		return true
	}
	base := latestStageEntry(entries)
	if base.GetBaseIndex() == 0 {
		return true
	}
	return base.GetBaseIndex() <= l.lastIndex() &&
		l.termAt(base.GetBaseIndex()) == base.GetBaseTerm()
}

// canonicalize returns the log that results from canonicalizing entries into
// l: the first keep entries of l followed by added.
func canonicalize(l logView, entries []*pb.StageEntry) (keep uint64, added []*pb.Entry) {
	if !isLogBehindStages(l, entries) {
		return l.lastIndex(), nil
	}
	latest := latestStageEntry(entries)
	return latest.GetBaseIndex(), canonicalLogEntries(entries, latest.GetTerm())
}

// idSet is a set of server IDs.
type idSet map[uint64]struct{}

func makeIDSet(ids ...uint64) idSet {
	s := make(idSet, len(ids))
	for _, id := range ids {
		s[id] = struct{}{}
	}
	return s
}

func (s idSet) has(id uint64) bool { _, ok := s[id]; return ok }

// isQuorum reports whether the members of s that are in voters are a majority
// of voters.
func isQuorum(voters, s idSet) bool {
	n := 0
	for id := range s {
		if voters.has(id) {
			n++
		}
	}
	return n*2 > len(voters)
}

// isSuperQuorum reports whether s is a quorum that contains all voters but at
// most one.
func isSuperQuorum(voters, s idSet) bool {
	if !isQuorum(voters, s) {
		return false
	}
	n := 0
	for id := range s {
		if voters.has(id) {
			n++
		}
	}
	return n >= len(voters)-1
}

func equalStageEntry(a, b *pb.StageEntry) bool {
	return a.GetTerm() == b.GetTerm() && a.GetSeq() == b.GetSeq() &&
		a.GetBaseIndex() == b.GetBaseIndex() && a.GetBaseTerm() == b.GetBaseTerm() &&
		string(a.GetData()) == string(b.GetData())
}

func containsStageEntry(entries []*pb.StageEntry, e *pb.StageEntry) bool {
	for _, x := range entries {
		if equalStageEntry(x, e) {
			return true
		}
	}
	return false
}

// unionStageEntries returns a followed by the entries of b that are not in a.
func unionStageEntries(a, b []*pb.StageEntry) []*pb.StageEntry {
	out := append([]*pb.StageEntry(nil), a...)
	for _, e := range b {
		if !containsStageEntry(out, e) {
			out = append(out, e)
		}
	}
	return out
}

// pastStageEntries returns the stage entries of terms before term whose
// proleptor is not self.
func pastStageEntries(self uint64, entries []*pb.StageEntry, term uint64, proleptorOf func(uint64) uint64) []*pb.StageEntry {
	var out []*pb.StageEntry
	for _, e := range entries {
		if e.GetTerm() < term && proleptorOf(e.GetTerm()) != self {
			out = append(out, e)
		}
	}
	return out
}

// stageEntryHolders returns the voters known to hold entry: those that
// reported it and the proleptor of its term.
func stageEntryHolders(reported map[uint64][]*pb.StageEntry, voters idSet, entry *pb.StageEntry, proleptorOf func(uint64) uint64) idSet {
	out := idSet{}
	for j := range voters {
		if containsStageEntry(reported[j], entry) {
			out[j] = struct{}{}
		}
	}
	if p := proleptorOf(entry.GetTerm()); voters.has(p) {
		out[p] = struct{}{}
	}
	return out
}

// canonicalizableStageEntries returns the reported stage entries that a quorum
// of voters holds.
func canonicalizableStageEntries(reported map[uint64][]*pb.StageEntry, voters idSet, proleptorOf func(uint64) uint64) []*pb.StageEntry {
	var all []*pb.StageEntry
	for j := range voters {
		all = unionStageEntries(all, reported[j])
	}
	var out []*pb.StageEntry
	for _, entry := range all {
		if isQuorum(voters, stageEntryHolders(reported, voters, entry, proleptorOf)) {
			out = append(out, entry)
		}
	}
	return out
}

// stageAckedIndex returns the log index of the last stage entry of term that
// a super-quorum, counting self, has accepted, or 0.
func stageAckedIndex(self uint64, entries []*pb.StageEntry, term uint64, matchSeq map[uint64]uint64, voters idSet) uint64 {
	var out uint64
	for _, entry := range stageEntriesOfTerm(entries, term) {
		agree := makeIDSet(self)
		for k := range voters {
			if matchSeq[k] >= entry.GetSeq() {
				agree[k] = struct{}{}
			}
		}
		if isSuperQuorum(voters, agree) {
			out = max(out, entry.GetBaseIndex()+entry.GetSeq())
		}
	}
	return out
}

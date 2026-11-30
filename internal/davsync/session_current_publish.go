package davsync

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yetone/magpie/internal/backup"
	"github.com/yetone/magpie/internal/filelock"
	"github.com/yetone/magpie/internal/sessions"
)

var (
	sessionGCGrace         = 15 * time.Minute
	sessionGCSweepInterval = 24 * time.Hour
)

func (s batchStore) stagePiece(ctx context.Context, c sessions.BatchConversation) (currentPiece, error) {
	raw, err := json.Marshal(c)
	if err != nil {
		return currentPiece{}, err
	}
	p := currentPiece{ID: batchDigest(raw)}
	if len(raw) <= batchPartSize {
		_, err = s.keepLocal("conversations", p.ID, raw)
		return p, err
	}
	tmp, err := os.MkdirTemp("", "magpie-current-parts-")
	if err != nil {
		return p, err
	}
	defer os.RemoveAll(tmp)
	parts, err := prepareBatchParts(ctx, tmp, s.passphrase, batchPartSize, raw)
	if err != nil {
		return p, err
	}
	if len(parts) == 1 {
		return p, s.keepPrepared(tmp, parts[0], batchObject{"conversations", p.ID})
	}
	p.Parts = parts
	for _, id := range parts {
		if err = s.keepPrepared(tmp, id, batchObject{"parts", id}); err != nil {
			return p, err
		}
	}
	return p, nil
}

type currentChange struct {
	Base   string
	Thread currentThread
	Mark   string
}
type currentPlan struct {
	Checks       map[string]string
	Changes      map[string]currentChange
	Failed       []sessions.BatchFailure
	Duplicates   int  `json:",omitempty"`
	Unified      bool `json:",omitempty"`
	Compact      bool `json:",omitempty"`
	VerifyRemote bool `json:",omitempty"`
}

func (s batchStore) checkpoint() string { return filepath.Join(s.localRoot, "marks.json") }

type currentMark struct{ Mark, Revision string }

func (s batchStore) marks() map[string]currentMark {
	out := map[string]currentMark{}
	raw, err := os.ReadFile(s.checkpoint())
	if err == nil {
		if json.Unmarshal(raw, &out) != nil || out == nil {
			return map[string]currentMark{}
		}
	}
	return out
}

func (s batchStore) prepareLocalArchive(ctx context.Context, head sessionLibrary) (currentPlan, error) {
	plan := currentPlan{Changes: map[string]currentChange{}, Checks: map[string]string{}}
	origin, err := sessionDeviceID()
	if err != nil {
		return plan, err
	}
	host, _ := os.Hostname()
	marks := s.marks()
	skip := func(ref sessions.BatchSource, stamp string) bool {
		key := currentThreadKey(ref)
		t, exists := head.Threads[key]
		if exists && stamp != "" && marks[key] == (currentMark{stamp, t.Revision}) {
			plan.Checks[key] = t.Revision
			return true
		}
		return false
	}
	visit := func(c sessions.BatchConversation, mark string) error {
		key := currentThreadKey(c.Sources[0])
		old := head.Threads[key]
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		revision := batchDigest(raw)
		if revision == old.Revision {
			marks[key] = currentMark{mark, revision}
			plan.Checks[key] = revision
			return nil
		}
		t := currentThread{Meta: c, Origin: origin, Device: host, Revision: revision, Fingerprint: c.Fingerprint(), Count: len(c.Parts), Size: partsSize(c.Parts)}
		t.Meta.Parts = nil
		start := 0
		if old.Count > 0 && old.Count <= len(c.Parts) && fingerprintPrefix(c, old.Count) == old.Fingerprint {
			start = old.Count
			t.Pieces = slices.Clone(old.Pieces)
		}
		if start < len(c.Parts) {
			delta := sessions.BatchConversation{Parts: c.Parts[start:]}
			piece, err := s.stagePiece(ctx, delta)
			if err != nil {
				return err
			}
			t.Pieces = append(t.Pieces, piece)
		}
		plan.Changes[key] = currentChange{old.Revision, t, mark}
		return nil
	}
	plan.Failed, err = sessions.VisitBatch(ctx, nil, true, true, false, skip, visit)
	if err != nil {
		return plan, err
	}
	if data, e := json.Marshal(marks); e == nil {
		_ = writeBatchFile(s.checkpoint(), data)
	}
	return plan, nil
}
func fingerprintPrefix(c sessions.BatchConversation, n int) string {
	c.Parts = c.Parts[:n]
	return c.Fingerprint()
}

func rewritesOwnSession(candidate, old currentThread) bool {
	if old.Revision == "" || candidate.Origin != old.Origin || candidate.Meta.Last.Before(old.Meta.Last) {
		return false
	}
	if !threadsShareNativeSource(candidate, old) {
		return false
	}
	return candidate.Revision != old.Revision
}

func (s batchStore) prepareUnified(ctx context.Context, head sessionLibrary, req SessionBatchRequest, extra []sessions.BatchConversation) (currentPlan, error) {
	headIdx, compacted := indexLibrary(head)
	plan := currentPlan{Changes: map[string]currentChange{}, Checks: map[string]string{}, Unified: true, Compact: compacted, VerifyRemote: req.VerifyRemote}
	origin, err := sessionDeviceID()
	if err != nil {
		return plan, err
	}
	host, _ := os.Hostname()
	marks := s.marks()
	planIdx := newThreadIndex(0)
	seen := newThreadIndex(0)
	local := map[sessions.BatchSource]string{}
	for key, t := range headIdx.threads {
		if t.Origin == origin {
			for _, ref := range t.Meta.Sources {
				if ref.Agent != "" && ref.ID != "" {
					local[nativeSourceKey(ref)] = key
				}
			}
		}
	}
	skip := func(ref sessions.BatchSource, stamp string) bool {
		key, ok := local[nativeSourceKey(ref)]
		t := headIdx.threads[key]
		if !ok || stamp == "" || marks[key] != (currentMark{stamp, t.Revision}) {
			return false
		}
		plan.Checks[key] = t.Revision
		return true
	}
	localCapture := true
	visit := func(c sessions.BatchConversation, mark string) error {
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		candidate := currentThread{Meta: c, Origin: origin, Device: host, Count: len(c.Parts), Size: partsSize(c.Parts), Revision: batchDigest(raw), Fingerprint: c.Fingerprint()}
		key := candidate.identity()
		var seenBuf [4]string
		if len(seen.matchKeys(seenBuf[:0], key, candidate)) > 0 {
			plan.Duplicates++
		}
		seen.merge(candidate)
		var baseBuf [4]string
		baseKeys := headIdx.matchKeys(baseBuf[:0], key, candidate)
		baseKey, base := headIdx.best(baseKeys)
		var planBuf [4]string
		pendingKeys := planIdx.matchKeys(planBuf[:0], key, candidate)
		_, pending := planIdx.best(pendingKeys)
		old, fromPlan := base, false
		if pending.Revision != "" && (old.Revision == "" || preferCurrentThread(pending, old)) {
			old, fromPlan = pending, true
		}
		if !preferCurrentThread(candidate, old) && !(localCapture && rewritesOwnSession(candidate, old)) {
			if !fromPlan && baseKey != "" {
				plan.Checks[baseKey] = base.Revision
			}
			return nil
		}
		start := 0
		for _, bk := range baseKeys {
			bt := headIdx.threads[bk]
			if bt.Count > start && bt.Count <= candidate.Count && fingerprintPrefix(c, bt.Count) == bt.Fingerprint {
				start = bt.Count
				candidate.Pieces = slices.Clone(bt.Pieces)
			}
		}
		if start < candidate.Count {
			p, err := s.stagePiece(ctx, sessions.BatchConversation{Parts: c.Parts[start:]})
			if err != nil {
				return err
			}
			p.Collection = key
			candidate.Pieces = append(candidate.Pieces, p)
		}
		candidate.Meta.Parts = nil
		for _, pk := range pendingKeys {
			delete(plan.Changes, pk)
		}
		planIdx.replace(pendingKeys, key, candidate)
		plan.Changes[key] = currentChange{base.Revision, candidate, mark}
		delete(plan.Checks, key)
		for _, bk := range baseKeys {
			delete(plan.Checks, bk)
		}
		return nil
	}
	plan.Failed, err = sessions.VisitBatch(ctx, req.Sources, req.All, true, len(headIdx.threads) != 0, skip, visit)
	if err != nil {
		return plan, err
	}
	localCapture = false
	for _, entry := range extra {
		if err := visit(entry, ""); err != nil {
			return plan, err
		}
	}
	return plan, nil
}

func (s batchStore) moveLegacyPieces(ctx context.Context, plan *currentPlan, legacy sessionLibrary) error {
	for key, thread := range legacy.Threads {
		if _, ok := plan.Changes[key]; !ok {
			plan.Changes[key] = currentChange{Thread: thread}
		}
		delete(plan.Checks, key)
	}
	for key, change := range plan.Changes {
		change.Thread.Pieces = slices.Clone(change.Thread.Pieces)
		for i, p := range change.Thread.Pieces {
			if p.Collection != "" {
				continue
			}
			for _, o := range p.objects() {
				_, err := readVerifiedBatchFile(ctx, &s, o.kind, o.id, func(raw []byte) (struct{}, error) {
					return struct{}{}, s.verifyObject(raw, o.kind, o.id)
				})
				if err != nil {
					return err
				}
			}
			p.Collection = key
			change.Thread.Pieces[i] = p
		}
		plan.Changes[key] = change
	}
	return nil
}

func (s batchStore) savePlan(plan currentPlan) (string, error) {
	raw, err := json.Marshal(plan)
	if err != nil {
		return "", err
	}
	id := batchDigest(raw)
	sealed, err := backup.SealData(raw, s.passphrase)
	if err != nil {
		return "", err
	}
	return id, writeBatchFile(filepath.Join(s.localRoot, "pending", id+".sealed"), sealed)
}
func (s batchStore) readPlan(id string) (currentPlan, error) {
	var plan currentPlan
	if !validBatchID(id) {
		return plan, errors.New("invalid prepared backup ID")
	}
	raw, err := os.ReadFile(filepath.Join(s.localRoot, "pending", id+".sealed"))
	if err != nil {
		return plan, err
	}
	raw, err = backup.OpenData(raw, s.passphrase)
	if err != nil {
		return plan, err
	}
	if batchDigest(raw) != id {
		return plan, errors.New("damaged prepared session update")
	}
	err = json.Unmarshal(raw, &plan)
	return plan, err
}

func (s batchStore) commitPlan(ctx context.Context, plan currentPlan) (SessionBatchResult, error) {
	r := SessionBatchResult{Failed: slices.Clone(plan.Failed), Duplicates: plan.Duplicates}
	initial, _, err := s.readHead(ctx)
	if err != nil {
		return r, err
	}
	type storedObject struct {
		batchObject
		collection string
	}
	changedObjects := map[storedObject]bool{}
	for _, ch := range plan.Changes {
		for _, p := range ch.Thread.Pieces {
			for _, o := range p.objects() {
				changedObjects[storedObject{o, p.Collection}] = true
			}
		}
	}
	verified := map[storedObject]bool{}
	check := maps.Clone(plan.Changes)
	for _, key := range slices.Sorted(maps.Keys(plan.Checks)) {
		rev := plan.Checks[key]
		t, ok := initial.Threads[key]
		if !ok || t.Revision != rev {
			continue
		}
		if plan.VerifyRemote {
			check[key] = currentChange{Base: rev, Thread: t}
			continue
		}
		needsRemote := false
		for _, p := range t.Pieces {
			pieceStore := s.inThread(p.Collection)
			for _, o := range p.objects() {
				stored := storedObject{o, p.Collection}
				if changedObjects[stored] {
					needsRemote = true
					continue
				}
				if verified[stored] {
					continue
				}
				if pieceStore.hasReceipt(o.kind, o.id) {
					verified[stored] = true
					r.Skipped++
					continue
				}
				if _, statErr := os.Stat(s.filename(o.kind, o.id)); errors.Is(statErr, fs.ErrNotExist) {
					verified[stored] = true
					r.Skipped++
					continue
				}
				needsRemote = true
			}
		}
		if needsRemote {
			check[key] = currentChange{Base: rev, Thread: t}
		}
	}
	objects := map[storedObject]bool{}
	for _, ch := range check {
		for _, p := range ch.Thread.Pieces {
			for _, o := range p.objects() {
				stored := storedObject{o, p.Collection}
				if !verified[stored] {
					objects[stored] = true
				}
			}
		}
	}
	var total int64
	for o := range objects {
		if f, e := os.Stat(s.filename(o.kind, o.id)); e == nil {
			total += f.Size()
		}
	}
	updateSessionActivity(ctx, func(a *SessionActivity) { a.Phase = "uploading"; a.Count = len(objects) + 1; a.Total = total })
	type remoteCollection struct {
		sizes map[string]remoteSessionFile
		ready bool
	}
	collections := map[string]*remoteCollection{}
	changes := maps.Clone(plan.Changes)
	for _, key := range slices.Sorted(maps.Keys(check)) {
		t := check[key].Thread
		for _, p := range t.Pieces {
			for _, o := range p.objects() {
				stored := storedObject{o, p.Collection}
				if verified[stored] {
					continue
				}
				pieceStore := s.inThread(p.Collection)
				objectPath := pieceStore.remoteObjectPath(o.kind, o.id)
				name := objectPath[len(objectPath)-1]
				info, e := os.Stat(s.filename(o.kind, o.id))
				// An existing prefix from another device may only be on DAV.
				if errors.Is(e, fs.ErrNotExist) {
					if !plan.VerifyRemote && pieceStore.hasReceipt(o.kind, o.id) {
						verified[stored] = true
						r.Skipped++
						continue
					}
					e = pieceStore.verifyRemote(ctx, o.kind, o.id)
					if e != nil {
						return r, e
					}
					verified[stored] = true
					r.Skipped++
					continue
				}
				if e != nil {
					return r, e
				}
				collection := collections[p.Collection]
				if collection == nil {
					sizes, err := s.dav.listRemoteSizes(ctx, append([]string{folder}, objectPath[:len(objectPath)-1]...)...)
					if err != nil {
						return r, err
					}
					collection = &remoteCollection{sizes: sizes}
					collections[p.Collection] = collection
				}
				probe := collection.sizes
				e = retrySessionOperation(ctx, func() error {
					skipped, e := pieceStore.publishObject(ctx, o, info.Size(), probe, batchStore{}, nil, &collection.ready)
					probe = nil
					if e == nil {
						if skipped {
							r.Skipped++
						} else {
							r.Uploaded++
						}
					}
					return e
				})
				if e != nil {
					var rejected *sessionObjectRejected
					if !errors.As(e, &rejected) {
						return r, e
					}
					for _, ref := range t.Meta.Sources {
						r.Failed = append(r.Failed, sessions.BatchFailure{Source: ref, Title: t.Meta.Title, Error: e.Error()})
					}
					delete(changes, key)
					break
				}
				verified[stored] = true
				delete(collection.sizes, name) // never rely on stale pre-write metadata
				updateSessionActivity(ctx, func(a *SessionActivity) { a.Objects++; a.Bytes += info.Size(); a.Sending = 0 })
			}
			if _, rejected := plan.Changes[key]; rejected {
				if _, ok := changes[key]; !ok {
					break
				}
			}
			if ctx.Err() != nil {
				break
			}
		}
	}
	if len(changes) == 0 && len(plan.Checks) == 0 && len(r.Failed) > 0 {
		return r, errAllSessionsRejected
	}
	// A desktop and CLI on this machine may submit edits concurrently. Keep
	// conditional creation safe even on servers that ignore If-None-Match.
	unlock, held := filelock.Lock(filepath.Join(s.localRoot, "publish.lock"), filelock.Wait)
	if !held {
		return r, errors.New("another session update is being committed")
	}
	defer unlock()
	// Re-read and merge after object upload. Conditional writes protect
	// simultaneous devices; a lost acknowledgement is recognized on replay.
	for attempt := 0; attempt < 8; attempt++ {
		var head sessionLibrary
		var tag string
		err = retrySessionOperation(ctx, func() error { var e error; head, tag, e = s.readHead(ctx); return e })
		if err != nil {
			return r, err
		}
		beforeCollections := referencedCollections(head)
		idx, compacted := indexLibrary(head)
		dirty := compacted
		written := map[string]string{}
		var buf [4]string
		for _, key := range slices.Sorted(maps.Keys(changes)) {
			ch := changes[key]
			matched := idx.matchKeys(buf[:0], key, ch.Thread)
			oldKey, old := idx.best(matched)
			if old.Revision == ch.Thread.Revision && len(matched) == 1 && oldKey == key {
				continue
			}
			if !preferCurrentThread(ch.Thread, old) && !(old.Revision == ch.Base && rewritesOwnSession(ch.Thread, old)) {
				continue
			}
			idx.replace(matched, key, ch.Thread)
			written[key] = ch.Thread.Revision
			dirty = true
		}
		head.Threads = idx.threads
		if len(head.Threads) == 0 {
			return r, errEmptySessionBatch
		}
		if dirty {
			if tag == "" {
				for _, dirs := range [][]string{{folder}, {folder, sessionDAVDir}, {folder, sessionDAVDir, currentSessionDir}} {
					if err = s.dav.ensureSessionCollection(ctx, dirs); err != nil {
						return r, err
					}
				}
				if err = s.dav.ensureSessionCollection(ctx, []string{folder, sessionDAVDir, currentSessionDir, "heads"}); err != nil {
					return r, err
				}
			}
			err = retrySessionOperation(ctx, func() error { return s.writeHead(ctx, head, tag) })
			if errors.Is(err, errChanged) {
				continue
			}
			if err != nil {
				return r, err
			}
			observed, _, err := s.readHead(ctx)
			if err != nil {
				return r, err
			}
			var obsIdx *threadIndex
			for key, revision := range written {
				expected := head.Threads[key]
				if t, ok := observed.Threads[key]; ok && (t.Revision == revision || preferCurrentThread(t, expected)) {
					continue
				}
				if obsIdx == nil {
					obsIdx, _ = indexLibrary(observed)
				}
				obsMatched := obsIdx.matchKeys(buf[:0], key, expected)
				_, bestObs := obsIdx.best(obsMatched)
				if bestObs.Revision != revision && !preferCurrentThread(bestObs, expected) {
					return r, errChanged
				}
			}
			head = observed
			r.Uploaded++
		} else {
			r.Skipped++
		}
		marks := s.marks()
		for key := range marks {
			if _, exists := head.Threads[key]; !exists {
				delete(marks, key)
			}
		}
		for key, ch := range changes {
			if head.Threads[key].Revision == ch.Thread.Revision {
				marks[key] = currentMark{ch.Mark, ch.Thread.Revision}
			}
		}
		raw, _ := json.Marshal(marks)
		if err = writeBatchFile(s.checkpoint(), raw); err != nil {
			return r, err
		}
		r.Backup, r.Remote, r.Conversations = currentSessionID, true, len(head.visible())
		r.selected = map[string]currentThread{}
		var finalIdx *threadIndex
		for key, ch := range changes {
			if t, ok := head.Threads[key]; ok {
				r.selected[key] = t
			} else {
				if finalIdx == nil {
					finalIdx, _ = indexLibrary(head)
				}
				if bestKey, t := finalIdx.best(finalIdx.matchKeys(buf[:0], key, ch.Thread)); bestKey != "" {
					r.selected[bestKey] = t
				}
			}
		}
		for key := range plan.Checks {
			if t, ok := head.Threads[key]; ok {
				r.selected[key] = t
			}
		}
		live := referencedCollections(head)
		superseded := diffCollections(beforeCollections, live)
		fullSweep := compacted || plan.Compact || s.sweepDue()
		if len(superseded) > 0 || fullSweep {
			s.pruneUnreferencedStorage(ctx, superseded, live, head, fullSweep)
		}
		updateSessionActivity(ctx, func(a *SessionActivity) { a.Objects = a.Count; a.Bytes = a.Total; a.Sending = 0 })
		return r, nil
	}
	return r, errChanged
}

func diffCollections(before, live map[string]bool) []string {
	var removed []string
	for dir := range before {
		if !live[dir] {
			removed = append(removed, dir)
		}
	}
	return removed
}

func (s batchStore) sweepMarker() string {
	return filepath.Join(s.localRoot, "gc-last")
}

func (s batchStore) sweepDue() bool {
	if s.localRoot == "" {
		return true
	}
	fi, err := os.Stat(s.sweepMarker())
	if err != nil {
		return true
	}
	return sessionGCSweepInterval <= 0 || time.Since(fi.ModTime()) >= sessionGCSweepInterval
}

func remoteEntryStale(modified time.Time) bool {
	if sessionGCGrace <= 0 {
		return true
	}
	return !modified.IsZero() && time.Since(modified) >= sessionGCGrace
}

func (s batchStore) pruneUnreferencedStorage(ctx context.Context, superseded []string, live map[string]bool, observed sessionLibrary, fullSweep bool) {
	if s.dav == nil || ctx.Err() != nil {
		return
	}
	targets := map[string]struct{}{}
	for _, dir := range superseded {
		if validBatchID(dir) && !live[dir] {
			targets[s.dav.url(folder, sessionDAVDir, currentSessionDir, "threads", dir)+"/"] = struct{}{}
		}
	}
	legacyActive := false
	listFailed := false
	hasFlatPieces := false
	if fullSweep {
		dirs, err := s.dav.listRemoteDirs(ctx, folder, sessionDAVDir, currentSessionDir, "threads")
		if err != nil || dirs == nil {
			listFailed = true
		} else {
			for dir, info := range dirs {
				if validBatchID(dir) && !live[dir] && remoteEntryStale(info.modified) {
					targets[s.dav.url(folder, sessionDAVDir, currentSessionDir, "threads", dir)+"/"] = struct{}{}
				}
			}
		}
		for _, t := range observed.Threads {
			for _, p := range t.Pieces {
				if p.Collection == "" {
					hasFlatPieces = true
					break
				}
			}
			if hasFlatPieces {
				break
			}
		}
		if !hasFlatPieces {
			heads, err := s.dav.listRemoteSizes(ctx, folder, sessionDAVDir, currentSessionDir, "heads")
			if err != nil || heads == nil {
				listFailed = true
			} else {
				var staleHeads []string
				for name, info := range heads {
					k := strings.TrimSuffix(strings.TrimPrefix(name, "session_"), "_session_manifest.sealed")
					if !validBatchID(k) || name != "session_"+k+"_session_manifest.sealed" || k == sharedSessionHead {
						continue
					}
					if !remoteEntryStale(info.modified) {
						legacyActive = true
						break
					}
					staleHeads = append(staleHeads, name)
				}
				if !legacyActive {
					for _, name := range staleHeads {
						targets[s.dav.url(folder, sessionDAVDir, currentSessionDir, "heads", name)] = struct{}{}
					}
					flat, err := s.dav.listRemoteSizes(ctx, folder, sessionDAVDir, currentSessionDir)
					if err != nil || flat == nil {
						listFailed = true
					} else {
						for name, info := range flat {
							if strings.HasPrefix(name, "session_") && strings.HasSuffix(name, ".sealed") && remoteEntryStale(info.modified) {
								targets[s.dav.url(folder, sessionDAVDir, currentSessionDir, name)] = struct{}{}
							}
						}
					}
				}
			}
		}
	}
	urls := slices.Sorted(maps.Keys(targets))
	var deleteFailed atomic.Bool
	if len(urls) > 0 {
		workers := make(chan struct{}, 8)
		var wg sync.WaitGroup
		for _, address := range urls {
			if ctx.Err() != nil {
				break
			}
			workers <- struct{}{}
			wg.Go(func() {
				defer func() { <-workers }()
				if ctx.Err() != nil {
					return
				}
				if _, err := deleteDAVBackup(ctx, s.dav, address); err != nil {
					deleteFailed.Store(true)
				}
			})
		}
		wg.Wait()
	}
	if fullSweep && !legacyActive && !hasFlatPieces && !listFailed && !deleteFailed.Load() && ctx.Err() == nil && s.localRoot != "" {
		_ = writeBatchFile(s.sweepMarker(), []byte(time.Now().UTC().Format(time.RFC3339)))
	}
}

func (s batchStore) updateCurrent(ctx context.Context, req SessionBatchRequest, extra []sessions.BatchConversation, onPrepared func(string, []sessions.BatchFailure) error) (SessionBatchResult, error) {
	head, tag, err := s.readHead(ctx)
	if err != nil {
		return SessionBatchResult{}, err
	}
	if tag == "" {
		head, err = s.readLegacyLibrary(ctx, true)
		if err != nil {
			return SessionBatchResult{}, err
		}
	}
	plan, err := s.prepareUnified(ctx, head, req, extra)
	if err != nil {
		return SessionBatchResult{}, err
	}
	if tag == "" {
		if err := s.moveLegacyPieces(ctx, &plan, head); err != nil {
			return SessionBatchResult{}, err
		}
	}
	if len(plan.Changes) == 0 && (len(plan.Checks) > 0 || plan.Compact || (len(head.Threads) > 0 && s.sweepDue())) {
		return s.commitPlan(ctx, plan)
	}
	if len(plan.Changes) == 0 {
		r := SessionBatchResult{Failed: plan.Failed, Conversations: len(head.Threads)}
		if len(head.Threads) > 0 && len(plan.Failed) == 0 {
			r.Backup, r.Remote = currentSessionID, true
			return r, nil
		}
		if len(plan.Failed) > 0 {
			return r, errors.New(plan.Failed[0].Error)
		}
		return r, errEmptySessionBatch
	}
	id, err := s.savePlan(plan)
	if err != nil {
		return SessionBatchResult{}, err
	}
	if onPrepared != nil {
		if err = onPrepared(id, plan.Failed); err != nil {
			return SessionBatchResult{}, err
		}
	}
	r, err := s.commitPlan(ctx, plan)
	if onPrepared == nil || err == nil {
		_ = os.Remove(filepath.Join(s.localRoot, "pending", id+".sealed"))
	}
	return r, err
}

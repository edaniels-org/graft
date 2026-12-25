package graft

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/mutagen-io/mutagen/pkg/selection"
	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"

	"github.com/edaniels/graft/errors"
)

var errRemoteLostFiles = errors.NewBare("the remote directory has none of the files that were synced")

// remoteSyncEndpoint is the remote side of a sync session. It halts the session if the first scan after connecting
// finds none of what was synced, since that can be a disk that is not mounted, and mutagen would delete the local files.
// Mutagen halts by itself only if the directory had two or more entries and has none at all, not even an ignored one.
type remoteSyncEndpoint struct {
	synchronization.Endpoint

	scanned   bool
	lostFiles bool
}

// Scan returns errRemoteLostFiles once to halt the session, which records it. After that it returns only when the
// session is paused.
//
//nolint:revive // mutagen's Endpoint interface puts error before the retry flag
func (e *remoteSyncEndpoint) Scan(ctx context.Context, ancestor *core.Entry, full bool) (*core.Snapshot, error, bool) {
	if e.lostFiles {
		<-ctx.Done()

		return nil, errors.Wrap(ctx.Err()), false
	}

	snapshot, err, tryAgain := e.Endpoint.Scan(ctx, ancestor, full)
	if err != nil || e.scanned {
		return snapshot, errors.Wrap(err), tryAgain
	}

	e.scanned = true

	root := snapshot.GetContent()
	if root != nil && root.GetKind() == core.EntryKind_Directory && len(ancestor.GetContents()) > 0 && !hasSyncedEntry(root, ancestor) {
		e.lostFiles = true

		return nil, errors.Wrap(errRemoteLostFiles), true
	}

	return snapshot, nil, false
}

// hasSyncedEntry returns whether the directory has an entry that is in ancestor and is not ignored.
func hasSyncedEntry(directory, ancestor *core.Entry) bool {
	for name, entry := range directory.GetContents() {
		if ancestor.GetContents()[name] != nil && entry.GetKind() != core.EntryKind_Untracked {
			return true
		}
	}

	return false
}

// remoteLostFiles returns whether a remoteSyncEndpoint halted the session.
func remoteLostFiles(state *synchronization.State) bool {
	return strings.Contains(state.GetLastError(), errRemoteLostFiles.Error())
}

// checkSyncRuns resumes the sync of a local directory if it is halted, not connected or can not scan, and returns an error
// that says what is wrong if that is still so. With discardHistory it first forgets what both sides had in common, also if
// the sync is not halted. It does not wait for sessions created after began, which have no history to halt for.
func (conn *Connection) checkSyncRuns(
	ctx context.Context, syncManager *synchronization.Manager, fromLocal string, began time.Time, discardHistory bool,
) error {
	_, synchronizations := conn.syncSnapshot()

	active, ok := synchronizations[fromLocal]
	if !ok {
		return errors.Wrap(errSyncStartsAgain)
	}

	intent := active.intent(fromLocal)
	names := conn.sessionNames(intent)

	_, states, err := syncManager.List(ctx, &selection.Selection{All: true}, 0)
	if err != nil {
		return errors.Wrap(err)
	}

	for _, state := range states {
		session := state.GetSession()
		if !slices.Contains(names, session.GetName()) {
			continue
		}

		// Mutagen connects a session again only after some time, also if the connection is back.
		isConnected := state.GetAlphaState().GetConnected() && state.GetBetaState().GetConnected()

		restart := discardHistory || haltReason(state) != "" || scanFails(state) || !isConnected
		if restart {
			if err := conn.restartSync(ctx, syncManager, session, fromLocal, discardHistory); err != nil {
				return err
			}
		} else if session.GetCreationTime().AsTime().After(began) {
			continue
		}

		if err := conn.waitForSyncStart(ctx, syncManager, session.GetIdentifier(), intent, restart); err != nil {
			return err
		}
	}

	return nil
}

// sessionNames returns the names of the sync sessions of an intent.
func (conn *Connection) sessionNames(intent SynchronizationIntent) []string {
	names := []string{syncSessionName(conn.Name(), intent)}
	if intent.SyncGit {
		names = append(names, syncSessionName(conn.Name(), gitReplicaIntent(intent)))
	}

	return names
}

var errSyncStartsAgain = errors.NewBare("the sync has ended, and graft sets it up again: run graft sync again")

// restartSync makes a session of the sync of a local directory scan both sides anew, and before that makes it forget its
// history if discardHistory is set.
func (conn *Connection) restartSync(
	ctx context.Context, syncManager *synchronization.Manager, session *synchronization.Session, fromLocal string, discardHistory bool,
) error {
	if err := conn.syncMu.LockContext(ctx); err != nil {
		return err
	}
	defer conn.syncMu.Unlock()

	// Another connection can have the name by now, and the session would use that one.
	if conn.closing.Err() != nil {
		return errors.Wrap(context.Cause(conn.closing))
	}

	// Nothing would pause the session again if the sync is not active any more.
	if _, synchronizations := conn.syncSnapshot(); synchronizations[fromLocal].closeFunc == nil {
		return errors.Wrap(errSyncStartsAgain)
	}

	selected := &selection.Selection{Specifications: []string{session.GetIdentifier()}}

	// A session that waits for a scan counts as running, and Resume alone leaves it as it is.
	err := errors.WrapPrefix(syncManager.Pause(ctx, selected, ""), "error pausing sync")
	if err == nil && discardHistory {
		err = errors.WrapPrefix(syncManager.Reset(ctx, selected, ""), "error discarding sync history")
	}

	// This comes also after an error, such as a full disk, since the session would stay paused. If it fails itself, mutagen
	// retries, and closing the connection pauses the session.
	ctx, release, keep := conn.syncContext(ctx)
	if resumeErr := syncManager.Resume(ctx, selected, ""); resumeErr != nil {
		release()

		return errors.Join(err, errors.WrapPrefix(resumeErr, "error resuming sync"))
	}

	keep()

	return err
}

// waitForSyncStart waits until a session has compared both sides, or can not do so now. It returns an error if the
// session is halted or can not scan, and for one that was restarted also if it does not run for another reason.
func (conn *Connection) waitForSyncStart(
	ctx context.Context, syncManager *synchronization.Manager, sessionID string, intent SynchronizationIntent, restarted bool,
) error {
	var index uint64

	for {
		changedIndex, states, err := syncManager.List(ctx, &selection.Selection{Specifications: []string{sessionID}}, index)
		if err != nil {
			return errors.Wrap(err)
		}

		index = changedIndex
		state := states[0]
		status := state.GetStatus()

		switch reason := haltReason(state); {
		case reason != "":
			return conn.haltedSyncError(state, intent, reason)
		case status == synchronization.Status_Watching || status > synchronization.Status_Reconciling:
			return nil
		case status == synchronization.Status_Scanning:
			continue // also after a scan error, since mutagen then scans once more before it waits
		case state.GetLastError() != "" || !state.GetBetaState().GetConnected():
			if restarted || scanFails(state) {
				return errors.Errorf("the sync of %s with the remote directory %s does not run: %s: %s",
					intent.FromLocal, intent.ToRemote, status.Description(), state.GetLastError())
			}

			return nil
		}
	}
}

// scanFails returns whether the last scan of a connected session failed, for example because a directory is now a link.
func scanFails(state *synchronization.State) bool {
	return state.GetStatus() >= synchronization.Status_Scanning && state.GetLastError() != ""
}

// haltReason returns what is wrong with a directory of a halted session, and an empty string for one that is not halted.
func haltReason(state *synchronization.State) string {
	if remoteLostFiles(state) {
		return "has none of the files that were synced"
	}

	switch state.GetStatus() { //nolint:exhaustive // all others go on by themselves
	case synchronization.Status_HaltedOnRootEmptied:
		return "is empty"
	case synchronization.Status_HaltedOnRootDeletion:
		return "is missing"
	case synchronization.Status_HaltedOnRootTypeChange:
		return "is not a directory any more"
	default:
		return ""
	}
}

// haltedSyncError returns the error for a halted session, with what the user can do.
func (conn *Connection) haltedSyncError(state *synchronization.State, intent SynchronizationIntent, reason string) error {
	local, remote := state.GetAlphaState(), state.GetBetaState()
	directory := "remote directory " + state.GetSession().GetBeta().GetPath()

	// The counts are of the last scan, and include the directory itself.
	localIsWrong := local.GetDirectories() < remote.GetDirectories()
	if state.GetStatus() == synchronization.Status_HaltedOnRootEmptied {
		localIsWrong = local.GetFiles()+local.GetSymbolicLinks() == 0 && local.GetDirectories() == 1
	}

	if localIsWrong && !remoteLostFiles(state) {
		directory = "local directory " + state.GetSession().GetAlpha().GetPath()
	}

	command := "graft sync --discard-history --to " + quoteForShell(conn.Name()) + " --dest-dir " + quoteForShell(intent.ToRemote)
	if intent.SyncGit {
		command += " --git"
	}

	again := "graft sync"
	if intent.SyncGit {
		again += " --git"
	}

	advice := "If its files should be there, for example because a disk is not mounted, bring them back and run " + again + " again. " +
		"The halt ends when the local daemon restarts, and files that are still missing then count as deleted if others are back. " +
		"So to restore files by hand, fill another directory and move it here when it is complete. " +
		"If .gitignore ignored all files, correct it and run " + again + " --reset-ignores. " +
		"To fill it from the other side instead, which can lose files (see graft sync --help), run"
	if state.GetStatus() == synchronization.Status_HaltedOnRootTypeChange {
		advice = "Move away what is there now, and then run"
	}

	return errors.Errorf("the sync is halted and changes no files, because the %s %s. %s:\n\t%s %s",
		directory, reason, advice, command, quoteForShell(intent.FromLocal))
}

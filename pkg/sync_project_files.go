package graft

import (
	"context"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"unicode"

	"github.com/mutagen-io/mutagen/pkg/synchronization"
	"github.com/mutagen-io/mutagen/pkg/synchronization/core"

	"github.com/edaniels/graft/errors"
)

const (
	// projectFileName is the name of the files that graft connect reads.
	projectFileName = "graft.yaml"
	// projectFileProblem is the problem of a project file that differs on the remote.
	projectFileProblem = notSyncedProblem + " from the remote, because graft or git on this machine goes by it. " +
		"Make it the same on both sides, here or there"
	// maxProjectFileProblems is how many of them are reported one by one.
	maxProjectFileProblems = 20
)

// isProjectFile returns whether a path is a graft.yaml, or a .git or below one. Mutagen itself leaves out a directory only
// if its name is exactly .git.
func isProjectFile(entryPath string) bool {
	// Some file systems do not tell upper from lower case, and HFS+ skips characters that are not visible.
	visible := strings.Map(func(char rune) rune {
		if unicode.Is(unicode.Cf, char) {
			return -1
		}

		return char
	}, entryPath)

	return strings.EqualFold(path.Base(visible), projectFileName) ||
		slices.ContainsFunc(strings.Split(visible, "/"), func(name string) bool { return strings.EqualFold(name, gitDirName) })
}

// projectFilesSyncEndpoint is the local side of a sync session. It leaves out all changes of project files, so that the
// remote does not decide what graft connect and git do.
type projectFilesSyncEndpoint struct {
	synchronization.Endpoint

	ancestor *core.Entry // of the last scan
}

// Scan remembers what both sides had in common, which stays so for what is left out.
//
//nolint:revive // mutagen's Endpoint interface puts error before the retry flag
func (e *projectFilesSyncEndpoint) Scan(ctx context.Context, ancestor *core.Entry, full bool) (*core.Snapshot, error, bool) {
	e.ancestor = ancestor
	snapshot, err, tryAgain := e.Endpoint.Scan(ctx, ancestor, full)

	return snapshot, errors.Wrap(err), tryAgain
}

// Transition makes what is left of a change, which can be several for a directory, and puts their results together.
func (e *projectFilesSyncEndpoint) Transition(
	ctx context.Context, transitions []*core.Change,
) ([]*core.Entry, []*core.Problem, bool, error) {
	var (
		made    []*core.Change
		refused []*core.Problem
	)

	// partsOf has what is made of each transition, with paths below its own.
	partsOf := make([][]*core.Change, len(transitions))

	for i, change := range transitions {
		partsOf[i] = []*core.Change{{Old: change.GetOld(), New: change.GetNew()}}

		refusedBefore := len(refused)
		if left := withoutProjectFiles(change.GetPath(), change.GetOld(), change.GetNew(), &refused); len(refused) > refusedBefore {
			partsOf[i] = core.Diff(change.GetOld(), left)
		}

		for _, part := range partsOf[i] {
			made = append(made, &core.Change{Path: path.Join(change.GetPath(), part.GetPath()), Old: part.GetOld(), New: part.GetNew()})
		}
	}

	madeResults, problems, missingFiles, err := e.Endpoint.Transition(ctx, made)
	if err != nil {
		return nil, nil, false, errors.Wrap(err)
	}

	results := make([]*core.Entry, len(transitions))

	for i, change := range transitions {
		for _, part := range partsOf[i] {
			part.New, madeResults = madeResults[0], madeResults[1:]
		}

		results[i] = entryAt(e.ancestor, change.GetPath())

		// Parts below a directory that both sides did not have in common are left to the next cycle.
		if isWhole := len(partsOf[i]) == 1 && partsOf[i][0].GetPath() == ""; isWhole || results[i] != nil {
			if result, applyErr := core.Apply(results[i], partsOf[i]); applyErr == nil {
				results[i] = result
			}
		}
	}

	if hidden := len(refused) - maxProjectFileProblems; hidden > 0 {
		refused = refused[:maxProjectFileProblems]
		refused[0].Error = fmt.Sprintf("%s. The same goes for %d files that are not named", projectFileProblem, hidden)
	}

	return results, append(problems, refused...), missingFiles, nil
}

// withoutProjectFiles returns after with each project file as it is in before, and adds a problem for each that differs.
func withoutProjectFiles(entryPath string, before, after *core.Entry, problems *[]*core.Problem) *core.Entry {
	if isProjectFile(entryPath) && ((before == nil) != (after == nil) || !sameContent(before, after)) {
		*problems = append(*problems, &core.Problem{Path: entryPath, Error: projectFileProblem})

		return before
	}

	var contents map[string]*core.Entry

	keep := func(name string) {
		entry := after.GetContents()[name]

		kept := withoutProjectFiles(path.Join(entryPath, name), before.GetContents()[name], entry, problems)
		if kept == entry {
			return
		}

		if contents == nil {
			contents = map[string]*core.Entry{}
			maps.Copy(contents, after.GetContents())
		}

		if contents[name] = kept; kept == nil {
			delete(contents, name)
		}
	}

	for name := range before.GetContents() {
		keep(name)
	}

	for name := range after.GetContents() {
		if _, wasBefore := before.GetContents()[name]; !wasBefore {
			keep(name)
		}
	}

	if contents == nil {
		return after
	}

	return &core.Entry{Kind: core.EntryKind_Directory, Contents: contents}
}

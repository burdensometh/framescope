package completion

import (
	"fmt"
	"sort"

	"framescope/metadata"
	"framescope/protocol"
)

type BranchFinal struct {
	Branch string
	Final  Final
}

// Aggregate returns OK when all branches succeeded, PARTIAL when at least one
// succeeded and at least one failed, otherwise a stable representative error.
func Aggregate(branches []BranchFinal) Final {
	if len(branches) == 0 {
		return Final{Status: protocol.ErrorStatus(protocol.CodeInvalidArgument, "no branches"), Cause: CauseRemote, Trailer: metadata.Empty()}
	}
	copyBranches := append([]BranchFinal(nil), branches...)
	sort.SliceStable(copyBranches, func(i, j int) bool { return copyBranches[i].Branch < copyBranches[j].Branch })
	succeeded := 0
	failed := 0
	trailerInputs := make([]metadata.MergeSource, 0, len(copyBranches))
	details := make(map[string]string)
	for _, branch := range copyBranches {
		if branch.Final.Status.Success() {
			succeeded++
		} else {
			failed++
			details[branch.Branch] = branch.Final.Status.Error()
		}
		trailerInputs = append(trailerInputs, metadata.MergeSource{Source: branch.Branch, Bag: branch.Final.Trailer, Status: branch.Final.Status})
	}
	// Failed branches still contribute their trailers, matching the legacy
	// all-values merge, while the audit trail records which sources failed.
	merged := metadata.MergeSources(trailerInputs, metadata.MergePolicy{})
	b := metadata.NewBuilder(256 << 10)
	for _, key := range merged.Keys() {
		for _, value := range merged.Values[key] {
			_ = b.AddValue(key, value.Value)
		}
	}
	status := protocol.OK()
	if failed > 0 && succeeded > 0 {
		status = protocol.Status{Code: protocol.CodePartial, Message: fmt.Sprintf("%d succeeded, %d failed", succeeded, failed), Details: details}
	} else if failed > 0 {
		status = copyBranches[0].Final.Status.Clone()
		status.Details = details
	}
	return Final{Status: status, Trailer: b.Seal(), TrailerSources: merged.Sources, Cause: CauseRemote}
}

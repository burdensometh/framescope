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
	trailerInputs := make([]metadata.SourceBag, 0, len(copyBranches))
	details := make(map[string]string)
	for _, branch := range copyBranches {
		if branch.Final.Status.Success() {
			succeeded++
		} else {
			failed++
			details[branch.Branch] = branch.Final.Status.Error()
		}
		trailerInputs = append(trailerInputs, metadata.SourceBag{Source: branch.Branch, Bag: branch.Final.Trailer})
	}
	merged := metadata.MergeStable(trailerInputs)
	b := metadata.NewBuilder(256 << 10)
	for _, key := range merged.Keys() {
		for _, value := range merged.Values[key] {
			_ = b.Add(key, value.Value.Bytes)
		}
	}
	status := protocol.OK()
	if failed > 0 && succeeded > 0 {
		status = protocol.Status{Code: protocol.CodePartial, Message: fmt.Sprintf("%d succeeded, %d failed", succeeded, failed), Details: details}
	} else if failed > 0 {
		status = copyBranches[0].Final.Status.Clone()
		status.Details = details
	}
	return Final{Status: status, Trailer: b.Seal(), Cause: CauseRemote}
}

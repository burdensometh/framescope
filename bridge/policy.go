package bridge

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"framescope/protocol"
)

// ErrContractNotMet is returned by ContractError when a result carries a
// failed aggregation contract. Callers that prefer error-style handling can
// use it alongside Result.Status (which carries protocol.CodeContractUnmet).
var ErrContractNotMet = errors.New("bridge: aggregation contract not met")

// ContractError returns ErrContractNotMet (wrapped with the contract message)
// when r was produced by a policy and its verdict failed. It returns nil for
// results without a policy or with a satisfied contract.
func ContractError(r Result) error {
	if r.Contract != nil && !r.Contract.Met {
		return fmt.Errorf("%w: %s", ErrContractNotMet, r.Status.Message)
	}
	return nil
}

// Contract is the declarative form of the headline call contract: at least
// MinSuccesses receipts must succeed and, when Primary is non-empty, the
// designated primary branch's canonical receipt must succeed. Set
// RequireAll to additionally demand that every submitted branch succeeded.
//
// Contract is a Policy factory and itself satisfies Strategy via Evaluate,
// so a declarative contract can be passed wherever a Policy is expected:
//
//	contract := bridge.Contract{MinSuccesses: 2, Primary: "main"}
//	result := fanout.RunAllWithPolicy(requests, contract.Policy())
type Contract struct {
	MinSuccesses int
	Primary      string
	RequireAll   bool
}

// NewContract builds the quorum-plus-primary contract.
func NewContract(minSuccesses int, primary string) Contract {
	return Contract{MinSuccesses: minSuccesses, Primary: primary}
}

// Policy composes the declarative clauses into a reusable Policy.
func (c Contract) Policy() Policy {
	clauses := make([]Policy, 0, 3)
	clauses = append(clauses, RequireSuccessCount(c.MinSuccesses))
	if c.Primary != "" {
		clauses = append(clauses, RequirePrimary(c.Primary))
	}
	if c.RequireAll {
		clauses = append(clauses, RequireAllSucceeded())
	}
	return AllOf(clauses...)
}

// Evaluate implements Strategy.
func (c Contract) Evaluate(receipts []Receipt) Decision { return c.Policy()(receipts) }

// Check evaluates the contract and returns whether it held plus a stable
// human-readable explanation of the outcome.
func (c Contract) Check(receipts []Receipt) (bool, string) {
	d := c.Policy()(receipts)
	return d.Met, d.Message
}

// Decision is the deterministic verdict of one aggregation clause.
// Combinators carry child decisions in Children so a caller can inspect
// exactly which clauses failed without re-running the policy.
type Decision struct {
	// Name is the stable clause identifier, e.g. "require-success-count".
	Name string
	// Met reports whether the clause held for the complete receipt set.
	Met bool
	// Message is a human-readable, order-stable explanation.
	Message string
	// Details carries machine-readable observations (counts, branch names).
	Details map[string]string
	// Children holds the verdicts of the clauses a combinator composed.
	Children []Decision
}

// Unmet returns the direct child decisions that did not satisfy the clause.
func (d Decision) Unmet() []Decision {
	var out []Decision
	for _, child := range d.Children {
		if !child.Met {
			out = append(out, child)
		}
	}
	return out
}

// Policy is a composable aggregation strategy. It is a function type so an
// ad-hoc contract can be supplied as a literal; the built-in constructors
// and combinators return Policies that can be nested arbitrarily.
//
// A policy always receives the COMPLETE receipt set of a fan-out: every
// submitted branch, including successes, failures, cancellations and late
// arrivals. Policies must be pure with respect to the receipts and must not
// depend on map iteration or wall-clock order.
type Policy func(receipts []Receipt) Decision

// Evaluate implements Strategy.
func (p Policy) Evaluate(receipts []Receipt) Decision { return p(receipts) }

// PolicyFunc is the repository-style adapter name for a function policy;
// it is an alias of Policy so function literals convert directly.
type PolicyFunc = Policy

// Strategy is the interface view of a Policy. Every Policy satisfies it
// through Evaluate, so named strategy implementations and function policies
// compose through the same entry points.
type Strategy interface {
	Evaluate(receipts []Receipt) Decision
}

// StrategyFunc adapts a bare function to the Strategy interface, mirroring
// InvokerFunc in this package.
type StrategyFunc func(receipts []Receipt) Decision

// Evaluate implements Strategy.
func (f StrategyFunc) Evaluate(receipts []Receipt) Decision { return f(receipts) }

// EvaluatePolicy runs p against receipts. A nil policy is treated as an
// always-satisfied no-op contract.
func EvaluatePolicy(p Policy, receipts []Receipt) Decision {
	if p == nil {
		return Decision{Name: "no-policy", Met: true, Message: "no aggregation policy configured"}
	}
	return p(receipts)
}

// AggregateWith first runs the ordinary stable Aggregate (which retains every
// receipt, every success value and the merged metadata), then evaluates
// policy against the complete receipt set and replaces the outward Status
// with the contract verdict. The factual three-way status is preserved on
// Result.Factual and the verdict tree on Result.Contract.
//
// When policy is nil the result is exactly Aggregate(receipts).
func AggregateWith(receipts []Receipt, policy Policy) Result {
	result := Aggregate(receipts)
	ApplyPolicy(&result, policy)
	return result
}

// ApplyPolicy evaluates policy on r in place. It never removes receipts or
// values and never changes Receipts, Values, Header or Trailer. A failed
// contract yields protocol.CodeContractUnmet (never CodePartial); the raw
// partial/full facts remain reachable through r.Factual and r.Receipts.
func ApplyPolicy(r *Result, policy Policy) {
	if r == nil || policy == nil {
		return
	}
	// An empty fan-out has a single deterministic outcome regardless of the
	// clauses: INVALID_ARGUMENT. A count clause with threshold zero must not
	// turn "no branches" into a satisfied contract.
	if len(r.Receipts) == 0 {
		d := Decision{
			Name:    "empty-fanout",
			Met:     false,
			Message: "aggregation contract cannot be evaluated: no branches were submitted",
			Details: map[string]string{"reason": "no-branches"},
		}
		r.Contract = &ContractVerdict{Name: d.Name, Met: false, Decision: d}
		r.Status = protocol.ErrorStatus(protocol.CodeInvalidArgument, d.Message)
		return
	}

	decision := policy(r.Receipts)
	name := decision.Name
	if name == "" {
		name = "aggregation-policy"
	}
	r.Contract = &ContractVerdict{Name: name, Met: decision.Met, Decision: decision}

	if decision.Met {
		// The contract itself is the caller's success definition. Any
		// minority failures are still preserved in Receipts/Factual.
		r.Status = protocol.OK()
		return
	}

	details := make(map[string]string, len(r.Factual.Details)+len(decision.Details)+2)
	// Failure receipts keyed by their stable source (branch or branch#attempt).
	for source, text := range r.Factual.Details {
		details[source] = text
	}
	if decision.Message != "" {
		details["contract"] = decision.Message
	}
	for key, value := range decision.Details {
		details["contract."+key] = value
	}
	r.Status = protocol.Status{
		Code:    protocol.CodeContractUnmet,
		Message: contractFailureMessage(decision),
		Details: details,
	}
}

// RequireSuccessCount demands at least min successful receipts. Every
// receipt counts separately, so a retried or duplicated submission is
// accounted for explicitly; use RequireSuccessfulBranches for a
// distinct-branch quorum.
func RequireSuccessCount(min int) Policy {
	if min < 0 {
		min = 0
	}
	return func(receipts []Receipt) Decision {
		succeeded := 0
		for _, receipt := range receipts {
			if receipt.Success() {
				succeeded++
			}
		}
		d := Decision{
			Name:    "require-success-count",
			Met:     succeeded >= min,
			Message: fmt.Sprintf("require at least %d successful receipts, observed %d", min, succeeded),
			Details: map[string]string{
				"required": strconv.Itoa(min),
				"observed": strconv.Itoa(succeeded),
			},
		}
		if min == 0 {
			d.Met = true
			d.Message = "require at least 0 successful receipts"
		}
		return d
	}
}

// MinSuccesses is the readability alias for RequireSuccessCount.
func MinSuccesses(min int) Policy { return RequireSuccessCount(min) }

// RequireAtLeastSuccesses is another alias for RequireSuccessCount.
func RequireAtLeastSuccesses(min int) Policy { return RequireSuccessCount(min) }

// RequireSuccessfulBranches demands at least min DISTINCT branch names whose
// canonical (highest-attempt / latest stable) receipt succeeded. Duplicate
// submissions of one branch therefore count once.
func RequireSuccessfulBranches(min int) Policy {
	if min < 0 {
		min = 0
	}
	return func(receipts []Receipt) Decision {
		canonical := canonicalByBranch(receipts)
		succeeded := 0
		names := make([]string, 0, len(canonical))
		for branch, receipt := range canonical {
			names = append(names, branch)
			if receipt.Success() {
				succeeded++
			}
		}
		sort.Strings(names)
		d := Decision{
			Name:    "require-successful-branches",
			Met:     succeeded >= min,
			Message: fmt.Sprintf("require at least %d successful distinct branches, observed %d", min, succeeded),
			Details: map[string]string{
				"required":   strconv.Itoa(min),
				"observed":   strconv.Itoa(succeeded),
				"branches":   strings.Join(names, ","),
				"successful": strings.Join(successfulBranchNames(canonical), ","),
			},
		}
		if min == 0 {
			d.Met = true
		}
		return d
	}
}

// RequireBranch demands that the named branch's canonical receipt succeeded.
// The canonical receipt is the last one in stable (Branch, Attempt) order,
// matching the value the Aggregate map keeps for the branch. A missing
// branch, a failed canonical receipt or a cancellation all fail the clause
// with a stable explanation.
func RequireBranch(branch string) Policy {
	return func(receipts []Receipt) Decision {
		ordered := stableOrdered(receipts)
		canonical := Receipt{}
		matched := 0
		for _, receipt := range ordered {
			if receipt.Branch == branch {
				matched++
				canonical = receipt // last match in stable order is canonical
			}
		}
		d := Decision{
			Name: "require-branch",
			Details: map[string]string{
				"branch":    branch,
				"submitted": strconv.Itoa(matched),
			},
		}
		switch {
		case matched == 0:
			d.Met = false
			d.Message = fmt.Sprintf("required branch %q was not submitted", branch)
			d.Details["reason"] = "missing"
		case canonical.Success():
			d.Met = true
			d.Message = fmt.Sprintf("required branch %q succeeded", branch)
			d.Details["attempt"] = strconv.FormatUint(uint64(canonical.Attempt), 10)
		default:
			d.Met = false
			d.Message = fmt.Sprintf("required branch %q did not succeed: %s", branch, canonical.Status.Error())
			d.Details["reason"] = "failed"
			d.Details["code"] = canonical.Status.Code.String()
			d.Details["attempt"] = strconv.FormatUint(uint64(canonical.Attempt), 10)
		}
		return d
	}
}

// RequirePrimary is RequireBranch with the clause labeled as the designated
// primary branch of the call contract.
func RequirePrimary(primary string) Policy {
	rule := RequireBranch(primary)
	return func(receipts []Receipt) Decision {
		d := rule(receipts)
		d.Name = "require-primary"
		if d.Details == nil {
			d.Details = map[string]string{}
		}
		d.Details["role"] = "primary"
		return d
	}
}

// MustSucceed is the concise alias for RequirePrimary.
func MustSucceed(branch string) Policy { return RequirePrimary(branch) }

// RequireBranchSuccess is an alias for RequireBranch.
func RequireBranchSuccess(branch string) Policy { return RequireBranch(branch) }

// RequireAllSucceeded demands that every submitted branch's canonical
// receipt succeeded and that at least one branch was submitted.
func RequireAllSucceeded() Policy {
	return func(receipts []Receipt) Decision {
		canonical := canonicalByBranch(receipts)
		failed := make([]string, 0)
		for branch, receipt := range canonical {
			if !receipt.Success() {
				failed = append(failed, branch)
			}
		}
		sort.Strings(failed)
		d := Decision{
			Name:    "require-all-succeeded",
			Met:     len(canonical) > 0 && len(failed) == 0,
			Message: fmt.Sprintf("require every branch to succeed (%d branches, %d failed)", len(canonical), len(failed)),
			Details: map[string]string{"branches": strconv.Itoa(len(canonical)), "failed": strings.Join(failed, ",")},
		}
		if len(canonical) == 0 {
			d.Message = "require every branch to succeed but no branches were submitted"
		}
		return d
	}
}

// AllOf composes clauses with logical AND: the contract holds only when
// every clause holds. Clause order is preserved in the decision tree and
// failure messages, so evaluation is deterministic. A nil clause is a
// deterministic failure rather than a panic.
func AllOf(policies ...Policy) Policy {
	return func(receipts []Receipt) Decision {
		children := make([]Decision, 0, len(policies))
		unmet := make([]string, 0)
		for i, policy := range policies {
			if policy == nil {
				d := Decision{Name: fmt.Sprintf("clause-%d", i), Met: false, Message: "nil aggregation policy"}
				children = append(children, d)
				unmet = append(unmet, d.Message)
				continue
			}
			d := policy(receipts)
			if d.Name == "" {
				d.Name = fmt.Sprintf("clause-%d", i)
			}
			children = append(children, d)
			if !d.Met {
				unmet = append(unmet, summarizeClause(d))
			}
		}
		return Decision{
			Name:     "all-of",
			Met:      len(unmet) == 0,
			Message:  composeMessage("all-of", len(policies), unmet),
			Children: children,
			Details: map[string]string{
				"clauses": strconv.Itoa(len(policies)),
				"unmet":   strconv.Itoa(len(unmet)),
			},
		}
	}
}

// All and And are aliases for AllOf.
func All(policies ...Policy) Policy { return AllOf(policies...) }

// And is the infix-style alias for AllOf.
func And(policies ...Policy) Policy { return AllOf(policies...) }

// AnyOf composes clauses with logical OR: the contract holds when at least
// one clause holds.
func AnyOf(policies ...Policy) Policy {
	return func(receipts []Receipt) Decision {
		children := make([]Decision, 0, len(policies))
		satisfied := 0
		for i, policy := range policies {
			if policy == nil {
				d := Decision{Name: fmt.Sprintf("clause-%d", i), Met: false, Message: "nil aggregation policy"}
				children = append(children, d)
				continue
			}
			d := policy(receipts)
			if d.Name == "" {
				d.Name = fmt.Sprintf("clause-%d", i)
			}
			children = append(children, d)
			if d.Met {
				satisfied++
			}
		}
		met := satisfied > 0
		message := fmt.Sprintf("any-of contract satisfied by %d/%d clauses", satisfied, len(policies))
		if !met {
			message = fmt.Sprintf("any-of contract not met: none of %d clauses held", len(policies))
		}
		return Decision{
			Name:     "any-of",
			Met:      met,
			Message:  message,
			Children: children,
			Details: map[string]string{
				"clauses":   strconv.Itoa(len(policies)),
				"satisfied": strconv.Itoa(satisfied),
			},
		}
	}
}

// Any and Or are aliases for AnyOf.
func Any(policies ...Policy) Policy { return AnyOf(policies...) }

// Or is the infix-style alias for AnyOf.
func Or(policies ...Policy) Policy { return AnyOf(policies...) }

// Not inverts a clause. A nil clause produces a deterministic failure.
func Not(policy Policy) Policy {
	return func(receipts []Receipt) Decision {
		if policy == nil {
			return Decision{Name: "not", Met: false, Message: "cannot invert a nil aggregation policy"}
		}
		child := policy(receipts)
		name := "not:" + child.Name
		d := Decision{
			Name:     name,
			Met:      !child.Met,
			Message:  fmt.Sprintf("negation of %q: clause was %s", child.Name, metWord(child.Met)),
			Children: []Decision{child},
			Details:  map[string]string{"inner_met": strconv.FormatBool(child.Met)},
		}
		return d
	}
}

// QuorumWithPrimary builds the headline call contract from the task: at
// least quorum successful receipts AND the designated primary branch's
// canonical receipt succeeded. The two clauses are composed with AllOf, so
// the policy is itself composable with further clauses via AllOf.
func QuorumWithPrimary(quorum int, primary string) Policy {
	return AllOf(RequireSuccessCount(quorum), RequirePrimary(primary))
}

// RequireQuorumAndPrimary is an explicit-name alias for QuorumWithPrimary.
func RequireQuorumAndPrimary(quorum int, primary string) Policy {
	return QuorumWithPrimary(quorum, primary)
}

// AggregateWithPolicy is an alias for AggregateWith.
func AggregateWithPolicy(receipts []Receipt, policy Policy) Result {
	return AggregateWith(receipts, policy)
}

// AggregateContract evaluates the headline quorum-plus-primary contract over
// receipts and returns the fully retained Result with the contract verdict.
func AggregateContract(receipts []Receipt, quorum int, primary string) Result {
	return AggregateWith(receipts, QuorumWithPrimary(quorum, primary))
}

// stableOrdered returns a deterministically ordered copy of receipts:
// Branch ascending, then Attempt ascending, with the input order preserved
// for exact ties (stable sort). Aggregate already orders its Result this
// way; re-ordering here keeps policies correct when called directly.
func stableOrdered(receipts []Receipt) []Receipt {
	ordered := append([]Receipt(nil), receipts...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Branch == ordered[j].Branch {
			return ordered[i].Attempt < ordered[j].Attempt
		}
		return ordered[i].Branch < ordered[j].Branch
	})
	return ordered
}

// canonicalByBranch maps each branch to its canonical receipt: the last
// receipt in stable (Branch, Attempt) order, i.e. the highest attempt with
// submission order breaking ties.
func canonicalByBranch(receipts []Receipt) map[string]Receipt {
	ordered := stableOrdered(receipts)
	out := make(map[string]Receipt, len(ordered))
	for _, receipt := range ordered {
		out[receipt.Branch] = receipt
	}
	return out
}

func successfulBranchNames(canonical map[string]Receipt) []string {
	names := make([]string, 0, len(canonical))
	for branch, receipt := range canonical {
		if receipt.Success() {
			names = append(names, branch)
		}
	}
	sort.Strings(names)
	return names
}

func summarizeClause(d Decision) string {
	if d.Message != "" {
		return d.Message
	}
	return d.Name
}

func composeMessage(combinator string, total int, unmet []string) string {
	if len(unmet) == 0 {
		return fmt.Sprintf("%s contract satisfied: all %d clauses held", combinator, total)
	}
	return fmt.Sprintf("%s contract not met: %d/%d clauses failed: %s",
		combinator, len(unmet), total, strings.Join(unmet, "; "))
}

func contractFailureMessage(d Decision) string {
	if d.Message != "" {
		return d.Message
	}
	return "fan-out aggregation contract not met"
}

func metWord(met bool) string {
	if met {
		return "satisfied"
	}
	return "unsatisfied"
}

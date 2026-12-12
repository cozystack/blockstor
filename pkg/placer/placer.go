// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package placer is the autoplacer: given a target replica count and
// constraints, pick free pools and create Resource objects there. Used
// by both the REST autoplace handler and the eviction-driven migration
// reconciler — both have the same job (add N replicas where N is the
// gap between current and desired), differing only in the trigger.
package placer

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// CapacityShortfallError reports that no candidate pool has enough
// FreeCapacity to host the RD's largest volume. Surfaced by Place
// when the post-capacity-filter candidate set is empty AND the RD
// carries a non-zero required size. REST handlers translate this
// into a 409 with operator-actionable text.
//
// Origin (Bug 35 / 7.15 e2e): without this gate, autoplace returned
// 200 even when every candidate pool reported FreeCapacity=0 — the
// satellite then failed opaquely on volume create. The placer must
// fail-fast at the controller before any Resource is stamped.
type CapacityShortfallError struct {
	RequiredKib int64
	MaxFreeKib  int64
	// VirtualKib is set when RequiredKib is the LV a qcow2 volume of
	// this virtual size starts with (docs/shared-lun-qcow2.md 4.2): the
	// space's growth policy, not the volume's size, is what does not fit.
	VirtualKib int64
}

// Error formats the actionable shortfall message. Format is stable:
// "not enough free capacity on candidate pools: required N KiB, max free M KiB".
// Operators grep for the prefix; tools surface the numbers verbatim.
func (e *CapacityShortfallError) Error() string {
	msg := fmt.Sprintf(
		"not enough free capacity on candidate pools: required %d KiB, max free %d KiB",
		e.RequiredKib, e.MaxFreeKib,
	)

	if reason := e.Qcow2Reason(); reason != "" {
		msg += " (" + reason + ")"
	}

	return msg
}

// Qcow2Reason names why a qcow2 volume needs more than its virtual size,
// or is empty when the shortfall is the volume's size.
func (e *CapacityShortfallError) Qcow2Reason() string {
	if e.VirtualKib <= 0 {
		return ""
	}

	return fmt.Sprintf("a qcow2 volume of %d KiB starts with an LV of %d KiB: the space's extendBelowMiB "+
		"plus minExtendStepMiB, at most its cap, the fully allocated image plus the larger of 1 %% of the "+
		"virtual size and suspendBelowMiB", e.VirtualKib, e.RequiredKib)
}

// OversubRatioKind names which over-subscription cap a pool tripped on.
// Used by OversubscriptionShortfallError so operators can see the exact
// property to tune.
//   - OversubRatioFree:   MaxFreeCapacityOversubscriptionRatio  (7.W09 / 7.19)
//   - OversubRatioTotal:  MaxTotalCapacityOversubscriptionRatio (7.W10 / 7.20)
//   - OversubRatioMaster: MaxOversubscriptionRatio              (7.W11 / 7.21)
//     The master backstop is only reported when the specific Free/Total
//     property is unset and the umbrella fell through to it; otherwise
//     the specific kind is named even if its effective value came from
//     the umbrella fallback chain.
type OversubRatioKind string

const (
	OversubRatioFree   OversubRatioKind = "MaxFreeCapacityOversubscriptionRatio"
	OversubRatioTotal  OversubRatioKind = "MaxTotalCapacityOversubscriptionRatio"
	OversubRatioMaster OversubRatioKind = "MaxOversubscriptionRatio"
)

// OversubscriptionShortfallError reports that every candidate pool's
// effective over-subscription cap (the lesser of free×freeRatio and
// total×totalRatio, with the umbrella MaxOversubscriptionRatio as the
// final backstop) is below the volume the placer must land. Surfaced
// by Place when the FreeCapacity floor cleared but no pool can host
// the request once the ratio caps are applied — the placer's mirror
// of the spawn-layer 409 gate (pkg/rest/spawn.go's
// rejectIfExceedsOversubGate), needed because autoplace and spawn are
// independent code paths.
//
// Origin (scenarios 7.W10 / 7.W11): without this gate the placer
// would accept a pool whose FreeCapacity covers the request but whose
// `MaxTotalCapacityOversubscriptionRatio` (or the master backstop)
// already caps the per-pool logical budget below the ask — leading
// to a successful Resource create followed by an opaque satellite
// failure when the next ZVOL extend trips the same ratio cap.
//
// The error names the pool that was CLOSEST to satisfying the ask
// (largest EffectiveCapKib among rejected pools) plus the specific
// ratio kind the operator must tune. REST handlers translate this
// into a 409 with operator-actionable text.
type OversubscriptionShortfallError struct {
	RequiredKib     int64
	PoolName        string
	NodeName        string
	Ratio           OversubRatioKind
	RatioValue      float64
	EffectiveCapKib int64
}

// Error formats the actionable shortfall message. Format is stable:
// "over-subscription cap on pool <pool>@<node>: required N KiB exceeds
// MaxVolumeSize M KiB (raise <Ratio> currently V on the storage pool
// or controller, or shrink the request)".
// Operators grep for the prefix; tools surface the numbers verbatim.
func (e *OversubscriptionShortfallError) Error() string {
	return fmt.Sprintf(
		"over-subscription cap on pool %s@%s: required %d KiB exceeds MaxVolumeSize %d KiB "+
			"(raise %s currently %g on the storage pool or controller, or shrink the request)",
		e.PoolName, e.NodeName,
		e.RequiredKib, e.EffectiveCapKib,
		e.Ratio, e.RatioValue,
	)
}

// storPoolNameProp is the Resource Spec prop key that pins a replica to
// a backing storage pool. Mirrors the literal the REST handlers and the
// satellite dispatcher key on; centralised here so the placer's
// create-and-promote paths can't drift on the spelling.
const storPoolNameProp = apiv1.KeyStorPoolName

// Placer adds replicas to satisfy a placement filter. Construct via
// New; one instance per autoplace call (it does no internal caching).
type Placer struct {
	store store.Store
}

// placing serializes placement per definition across every Placer in the
// process. The REST autoplace, the resource-group reconcilers and node
// replacement all place, each counting the replicas there are and adding
// the rest; two at once each count the other's replicas as missing and
// the definition ends up with more than it asked for.
//
//nolint:gochecknoglobals // one lock set for every Placer in the process
var placing sync.Map

func lockDefinition(rdName string) func() {
	mu, _ := placing.LoadOrStore(naming.Key(rdName), &sync.Mutex{})
	lock, _ := mu.(*sync.Mutex)
	lock.Lock()

	return lock.Unlock
}

// New constructs a Placer over the given store. The store reference
// is stashed; callers that share state across goroutines should pass
// the same store.Store the rest of the controller uses.
func New(st store.Store) *Placer {
	return &Placer{store: st}
}

// Place creates new Resources for `rdName` until either filter.PlaceCount
// is reached or the candidate set is exhausted. Returns the count
// actually placed plus the requested count so the caller can decide
// between 200 / 409 / partial.
//
// The filter governs both pool selection (StoragePool, NodeNameList,
// disabled-node skip) and topology constraints (replicas_on_same /
// replicas_on_different against Aux/* props on the Node CRD).
//
// Existing replicas on non-disabled nodes count toward PlaceCount.
// Replicas hosted on EVICTED / LOST nodes are NOT counted — that's
// the migration semantic: even if 2 replicas exist, if one is on an
// evicted node the placer will create a third on a healthy peer.
func (p *Placer) Place(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter) (int, int, error) {
	res, err := p.PlaceDeployed(ctx, rdName, filter)

	return res.Placed, res.Want, err
}

// Placement is what a Place call did: the diskful count it reached,
// the count it was asked for, and the nodes whose replica this call
// created or promoted from a diskless witness.
type Placement struct {
	Placed int
	Want   int
	// Deployed lists the nodes this call put a replica on, as LINSTOR's
	// autoplace collects its deployedResources: the replicas that were
	// there before the call are not in it.
	Deployed []string
}

// PlaceDeployed is Place that also reports which nodes it deployed to,
// so the REST autoplace can wait for those replicas only, as LINSTOR
// waits for the resources the call created and not for the ones the
// definition already had.
func (p *Placer) PlaceDeployed(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter) (Placement, error) {
	var created []string

	return p.place(ctx, rdName, filter, &created)
}

// PlaceCreating is Place that also names the nodes it created a replica
// on, for a caller that may have to take back what this call did and
// nothing else: a replica that was already there, one another writer
// created meanwhile, and a diskless witness promoted in place are not
// on the list. It holds whatever was created before an error, too.
func (p *Placer) PlaceCreating(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter) ([]string, int, int, error) {
	var created []string

	res, err := p.place(ctx, rdName, filter, &created)

	return created, res.Placed, res.Want, err
}

// place runs one placement. created receives the nodes the call
// created a replica on, which is narrower than Placement.Deployed: a
// witness promoted in place is deployed to but not created.
func (p *Placer) place(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter, created *[]string) (Placement, error) {
	defer lockDefinition(rdName)()

	// Bug 038: an RD born from a snapshot restore / clone must never
	// gain a diskful replica on a foreign backend or a snapshot-less
	// node — enforce the restore-source constraints HERE so every
	// Place caller (REST autoplace, RG apply, RG rebalance, node
	// replacement) honours them, not just the REST edge.
	filter = p.constrainFilterToRestoreSource(ctx, rdName, filter)

	plan, err := p.buildPlan(ctx, rdName, filter)
	if err != nil {
		return Placement{}, err
	}

	defer func() {
		if plan.state != nil {
			*created = plan.state.created
		}
	}()

	if plan.capacityShortfall {
		// Fail-fast: no pool can host the largest volume. Surface the
		// actionable error so REST returns 409 instead of 200 + a
		// downstream satellite failure (Bug 35 / 7.15 e2e).
		return Placement{Want: int(filter.PlaceCount)}, plan.shortfallError()
	}

	placed := countDiskfulReplicas(plan.existing, plan.disabled)
	want := int(filter.PlaceCount)

	// Every replica with a disk takes a DRBD peer slot on every replica
	// of the definition. LINSTOR places all of them in one transaction,
	// through the check a single resource create runs, so a placement
	// the slots cannot hold fails whole, with nothing created
	// (CtrlRscCrtApiHelper.checkPeerSlotsForNewPeer). Checked here for
	// all of them at once: the replicas this call writes are not in the
	// cache the per-replica check reads until a moment later. A count no
	// candidate set can reach is checked for the replicas it can place,
	// and fails as a shortfall, as LINSTOR's fails for want of nodes
	// before it creates anything.
	if n := min(want-placed, candidateNodeCount(plan.preferred, plan.lastResort)); n > 0 {
		err = store.CheckPeerSlotsForNewPeers(ctx, p.store, rdName, make([]string, n))
		if err != nil {
			return Placement{Want: want}, errors.Wrapf(err, "place %d replicas of %s", n, rdName)
		}
	}

	err = plan.state.chooseSpace(want-placed, plan.preferred, plan.lastResort)
	if err != nil {
		return Placement{Want: want}, err
	}

	defer p.holdWitness(ctx, rdName, want-placed)()

	placed, err = p.placeDiskful(ctx, rdName, plan.state, plan.preferred, placed, want)
	if err != nil {
		return plan.state.placement(placed, want), err
	}

	placed, err = p.placeDiskful(ctx, rdName, plan.state, plan.lastResort, placed, want)
	if err != nil {
		return plan.state.placement(placed, want), err
	}

	if filter.DisklessOnRemaining && placed >= want {
		err = p.placeDisklessOnRemaining(ctx, rdName, plan.state)
		if err != nil {
			return plan.state.placement(placed, want), err
		}
	}

	return plan.state.placement(placed, want), plan.partialShortfall(placed, want)
}

// candidateNodeCount is the number of nodes the candidate pools are on,
// the most replicas a placement can add.
func candidateNodeCount(sets ...[]apiv1.StoragePool) int {
	nodes := map[string]struct{}{}

	for _, set := range sets {
		for i := range set {
			nodes[naming.Key(set[i].NodeName)] = struct{}{}
		}
	}

	return len(nodes)
}

// placePlan bundles everything Place needs after the read-side
// store lookups complete. Pulled into a struct so the main Place
// function stays under the gocyclo budget once the Bug 35 capacity
// gate added two more branches.
//
// capacityShortfall=true means buildPlan has already determined that
// no pool can host the largest volume and the rest of placement
// must be skipped; requiredKib + maxFreeKib then carry the numbers
// for the actionable CapacityShortfallError envelope.
type placePlan struct {
	state             *state
	preferred         []apiv1.StoragePool
	lastResort        []apiv1.StoragePool
	existing          []apiv1.Resource
	disabled          map[string]struct{}
	requiredKib       int64
	maxFreeKib        int64
	qcow2Floor        int64
	capacityShortfall bool
	// oversubShortfall carries the closest-miss over-subscription
	// rejection from candidatePools. Surfaced by Place when no pool
	// survived the ratio gates (scenarios 7.W09 / 7.W10 / 7.W11) and
	// the FreeCapacity floor did NOT also trip — the two errors are
	// mutually exclusive so REST can render a single 409 naming the
	// exact ratio the operator needs to tune.
	oversubShortfall *OversubscriptionShortfallError
}

// shortfallError is the error of a plan with capacityShortfall set.
//
// Precedence: the physical FreeCapacity floor (Bug 35) is the more
// fundamental gate, so a non-zero maxFreeKib wins over an oversub
// witness — operators see the hard floor first. Only when the floor was
// clean (every rejected pool tripped a ratio cap, not the floor) do we
// surface the OversubscriptionShortfall envelope so the relevant ratio
// (Free / Total / Master) is named in the 409 (scenarios 7.W10 /
// 7.W11).
func (pl *placePlan) shortfallError() error {
	if pl.maxFreeKib == 0 && pl.oversubShortfall != nil {
		return pl.oversubShortfall
	}

	return pl.floorShortfall()
}

// floorShortfall is the CapacityShortfallError of the plan: what the
// closest pool rejected by the floor needed, and for a qcow2 pool the
// virtual size that floor comes from.
func (pl *placePlan) floorShortfall() *CapacityShortfallError {
	if pl.qcow2Floor > 0 {
		return &CapacityShortfallError{RequiredKib: pl.qcow2Floor, MaxFreeKib: pl.maxFreeKib, VirtualKib: pl.requiredKib}
	}

	return &CapacityShortfallError{RequiredKib: pl.requiredKib, MaxFreeKib: pl.maxFreeKib}
}

// partialShortfall is the error a placement that fell short of want
// returns (Bug 35 + scenarios 7.W10 / 7.W11): the diskful loop ran out
// of candidates because the capacity or over-subscription gate dropped
// pools that would otherwise have qualified, so the REST 409 names the
// missing capacity OR the over-subscription cap. It is nil when
// neither gate was the rejecter; a shortfall caused purely by
// topology/anti-affinity still falls through to the generic "not
// enough candidate storage pools" path.
//
// Precedence: physical floor (maxFreeKib > 0) wins over oversub, see
// the capacityShortfall branch of place for the rationale.
func (pl *placePlan) partialShortfall(placed, want int) error {
	if placed >= want || pl.requiredKib <= 0 {
		return nil
	}

	if pl.maxFreeKib > 0 {
		return pl.floorShortfall()
	}

	if pl.oversubShortfall != nil {
		return pl.oversubShortfall
	}

	return nil
}

// buildPlan does the read-side legwork: load VDs, candidate pools,
// existing resources, disabled / node-prop maps, and the topology-
// partitioned candidate buckets. When the capacity gate has already
// rejected every pool it returns a plan with capacityShortfall=true
// and only the shortfall numbers populated — the caller fail-fasts
// with CapacityShortfallError without touching the unset fields.
func (p *Placer) buildPlan(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter) (*placePlan, error) {
	// Capacity-gate sizing (Bug 35): every volume of an RD provisions
	// against the same pool, so any candidate pool must accommodate
	// the biggest of them. requiredKib==0 (no VDs yet, e.g. a
	// definitions-only spawn) leaves the capacity filter a no-op.
	requiredKib, err := p.requiredKib(ctx, rdName)
	if err != nil {
		return nil, err
	}

	candidates, gates, err := p.candidatePools(ctx, rdName, filter, requiredKib)
	if err != nil {
		return nil, err
	}

	if requiredKib > 0 && len(candidates) == 0 {
		return &placePlan{
			requiredKib:       requiredKib,
			maxFreeKib:        gates.maxFreeBelow,
			qcow2Floor:        gates.qcow2FloorBelow,
			capacityShortfall: true,
			oversubShortfall:  gates.oversubBest,
		}, nil
	}

	candidates = p.pinRestoreCopyPools(ctx, rdName, candidates)

	candidates, err = p.keepSharedVolumePools(ctx, rdName, candidates)
	if err != nil {
		return nil, err
	}

	return p.assemblePlan(ctx, rdName, filter, candidates, requiredKib, gates)
}

// assemblePlan finishes off buildPlan once the capacity gate has
// passed. Split out so buildPlan stays under the gocyclo budget.
func (p *Placer) assemblePlan(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter, candidates []apiv1.StoragePool, requiredKib int64, gates candidateGates) (*placePlan, error) {
	existing, err := store.LiveReplicas(ctx, p.store, rdName)
	if err != nil {
		return nil, errors.Wrap(err, "list resources by definition")
	}

	candidates, err = p.filterByBlockSize(ctx, rdName, existing, candidates)
	if err != nil {
		return nil, err
	}

	disabled, err := p.disabledNodes(ctx)
	if err != nil {
		return nil, err
	}

	nodes, err := p.nodesByName(ctx)
	if err != nil {
		return nil, err
	}

	allPools, err := p.store.StoragePools().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list storage pools")
	}

	// Scenario 6.W07: read the controller-scope
	// `AllowMixingStoragePoolDriver` opt-in once per Place call so
	// every candidate evaluation in this run sees the same value (a
	// concurrent operator flip won't tear the placement decision
	// mid-loop). False (missing / unparseable / not "true") preserves
	// the Bug 76 same-kind default.
	allowPoolDriverMixing, err := p.loadAllowPoolDriverMixing(ctx)
	if err != nil {
		return nil, err
	}

	// do-not-place-with anti-affinity (scenarios 2.10 / 2.11): exclude
	// every candidate pool whose node already hosts a replica of an RD
	// named in NotPlaceWithRsc (verbatim) or matching
	// NotPlaceWithRscRegex (compiled pattern). Resources of the RD
	// being placed are ignored — otherwise the very first replica
	// locks out the rest of the cluster. Invalid regex is a silent
	// no-op so operator typos don't strand placement.
	candidates, err = p.applyNotPlaceWith(ctx, rdName, filter, candidates)
	if err != nil {
		return nil, err
	}

	// Scenario 9.W06: `--replicas-on-same Aux/<key>=<val>` value-pin
	// form drops every candidate whose node's real Aux value doesn't
	// match the pinned value (and every node missing the property).
	// This runs BEFORE pickSameGroup so the group partitioner only
	// sees nodes the operator declared as the target value bucket.
	candidates = filterSamePinned(candidates, nodes, filter.ReplicasOnSame)

	state := newState(filter, existing, nodes, allPools, allowPoolDriverMixing)

	if state.sameTuple == nil && len(filter.ReplicasOnSame) > 0 {
		candidates, state.sameTuple = pickSameGroup(candidates, nodes,
			filter.ReplicasOnSame, int(filter.PlaceCount))
	}

	// replicas_on_different in "key=value" form is a soft-exclusion:
	// nodes carrying that exact pair are considered LAST. Split the
	// candidate set into preferred (no excluded pair) and last-resort
	// (excluded pair present) so we exhaust preferred before touching
	// the excluded bucket — see UG9 §replicasOnDifferent.
	preferred, lastResort := partitionByExclusion(candidates, nodes, filter.ReplicasOnDifferent)

	return &placePlan{
		state:            state,
		preferred:        preferred,
		lastResort:       lastResort,
		existing:         existing,
		disabled:         disabled,
		requiredKib:      requiredKib,
		maxFreeKib:       gates.maxFreeBelow,
		qcow2Floor:       gates.qcow2FloorBelow,
		oversubShortfall: gates.oversubBest,
	}, nil
}

// countDiskfulReplicas returns the number of existing replicas that
// satisfy place_count: diskful (no DISKLESS flag), active (no INACTIVE
// flag), and not on an EVICTED/LOST node.
//
// DISKLESS replicas — including auto-tiebreaker witnesses, which carry
// both DISKLESS and TIE_BREAKER — do NOT count. place_count is the
// diskful-replica target. A 3-replica RG sitting at 2 diskful + 1
// diskless witness must be treated as 1-short so the placer fills the
// gap rather than declaring satisfaction.
//
// INACTIVE replicas do NOT count either. An INACTIVE replica is
// `drbdadm down` (Bug 350): it serves no I/O, casts no quorum vote,
// and is dropped from every sibling's .res file (see the dispatcher's
// regenerateResFile INACTIVE filter). So an RD sitting at 2 active
// diskful + 1 INACTIVE diskful with place_count=3 is effectively
// 1-short on active redundancy, and the placer must gap-fill a
// replacement active diskful on a healthy node rather than declaring
// satisfaction. This mirrors the active-replica accounting used by the
// satellite/dispatcher INACTIVE filters (Bugs 350/387).
func countDiskfulReplicas(existing []apiv1.Resource, disabled map[string]struct{}) int {
	count := 0

	for i := range existing {
		if _, off := disabled[naming.Key(existing[i].NodeName)]; off {
			continue
		}

		if slices.Contains(existing[i].Flags, apiv1.ResourceFlagDiskless) {
			continue
		}

		if slices.Contains(existing[i].Flags, apiv1.ResourceFlagInactive) {
			continue
		}

		count++
	}

	return count
}

// placeDiskful is the inner loop of Place — tries each candidate pool
// in order until placed reaches want. Pulled out of Place to keep the
// main path under the cyclomatic-complexity budget.
func (p *Placer) placeDiskful(ctx context.Context, rdName string, state *state, candidates []apiv1.StoragePool, placed, want int) (int, error) {
	for i := range candidates {
		if placed >= want {
			break
		}

		ok, err := state.tryPlace(ctx, p.store, rdName, &candidates[i])
		if err != nil {
			return placed, err
		}

		if ok {
			placed++
		}
	}

	return placed, nil
}

// placeDisklessOnRemaining ensures every healthy node not already
// hosting a replica gets a DISKLESS one. Upstream LINSTOR uses this
// for "cluster-wide attachable" volumes — any consumer Pod can mount
// the PVC because every node has at least the DRBD-network presence.
//
// Only runs after the diskful place_count is satisfied; we never
// substitute diskless for diskful when the diskful target hasn't been
// met.
func (p *Placer) placeDisklessOnRemaining(ctx context.Context, rdName string, state *state) error {
	for nodeName, hostProps := range state.nodes {
		if _, busy := state.taken[naming.Key(nodeName)]; busy {
			continue
		}

		_ = hostProps // topology constraints don't apply to diskless witnesses

		res := apiv1.Resource{
			Name:     rdName,
			NodeName: nodeName,
			Flags:    []string{"DISKLESS"},
		}

		err := p.store.Resources().Create(ctx, &res)
		if err != nil && !errors.Is(err, store.ErrAlreadyExists) {
			return errors.Wrap(err, "create diskless witness")
		}

		if err == nil {
			state.deployed = append(state.deployed, nodeName)
			state.created = append(state.created, nodeName)
		}

		state.taken[naming.Key(nodeName)] = struct{}{}
	}

	return nil
}

// state holds the per-call lookup tables. Pulled out of Placer so a
// concurrent Placer call doesn't share the mutable bookkeeping.
type state struct {
	// created names the nodes this Place call created a replica on.
	created    []string
	nodes      map[string]map[string]string
	taken      map[string]struct{}
	sameTuple  map[string]string
	diffSeen   map[string]struct{}
	sharedSeen map[string]struct{} // sharedSpaceIDs already used by an existing replica
	// space is the shared space of a definition in a pool of a shared
	// kind (docs/shared-lun.md 10.2): there the space id is the one copy
	// of the data that every replica attaches, so the rule inverts and
	// every replica must land in that one space. Set by the first
	// replica in a shared pool, existing or placed.
	space  string
	pools  map[string]apiv1.StoragePool
	filter *apiv1.AutoSelectFilter
	// firstKind is the ProviderKind of the first diskful replica
	// either already on the RD (seeded from `existing`) or placed
	// during this Place call. Subsequent diskful candidates are
	// rejected unless IsProviderKindMixingAllowed(firstKind, pool,
	// allowPoolDriverMixing) returns true (Bug 76: mirror upstream
	// LINSTOR's same-kind constraint). Empty string means "no diskful
	// replica yet, no constraint" — the first replica is free to pick
	// any kind.
	firstKind string
	// allowPoolDriverMixing is the resolved controller-scope value of
	// the AllowMixingStoragePoolDriver prop
	// (apiv1.PropAllowMixingStoragePoolDriver). When true, the placer
	// opens the LVM_THIN ↔ ZFS_THIN cell of IsProviderKindMixingAllowed
	// (scenario 6.W07). Captured into state at newState time so a
	// single Place call uses one consistent value even if the prop
	// changes mid-loop. False (the default) preserves the Bug 76
	// same-kind behaviour.
	allowPoolDriverMixing bool
	// xBuckets enforces XReplicasOnDifferentMap (scenario 9.W08 /
	// wave1 2.8). Per <key,N> entry the placer caps the number of
	// replicas that share the same Aux/<key> value at N. Keys here
	// are "<key>=<value>"; counts include both pre-existing replicas
	// (seeded in newState) and replicas placed in the current call.
	// A node whose property is unset still occupies the empty-value
	// bucket "<key>=", matching upstream LINSTOR's behaviour where
	// "missing property" is just another value of that key.
	xBuckets map[string]int
	// upgradeable maps a node name to the diskless replica (DISKLESS /
	// TIE_BREAKER witness) it currently holds. corner-D2b: a node that
	// hosts ONLY a diskless witness is NOT "taken" for diskful purposes
	// — upstream LINSTOR upgrades the witness to a diskful replica
	// in place when `--auto-place +1` (or an absolute place_count) needs
	// the node. Such nodes are deliberately kept OUT of `taken` so
	// candidateNodeProps still considers them; tryPlace then promotes
	// the existing witness (strip DISKLESS+TIE_BREAKER, stamp
	// StorPoolName) instead of creating a fresh Resource, reusing the
	// exact transition pkg/rest.promoteDisklessReplica performs for the
	// explicit `r c <node> --storage-pool` toggle-disk path.
	upgradeable map[string]string
	// deployed lists, in order, the nodes this call created a replica
	// on or promoted a witness on. A Create that found the replica
	// already there does not count.
	deployed []string
}

// placement renders the call's result.
func (s *state) placement(placed, want int) Placement {
	return Placement{Placed: placed, Want: want, Deployed: s.deployed}
}

func newState(filter *apiv1.AutoSelectFilter, existing []apiv1.Resource, nodes map[string]map[string]string, pools []apiv1.StoragePool, allowPoolDriverMixing bool) *state {
	s := &state{
		nodes:                 nodes,
		taken:                 make(map[string]struct{}, len(existing)),
		sameTuple:             topologyTuple(existing, nodes, filter.ReplicasOnSame),
		diffSeen:              topologySeen(existing, nodes, filter.ReplicasOnDifferent),
		sharedSeen:            make(map[string]struct{}),
		pools:                 poolsByKey(pools),
		filter:                filter,
		xBuckets:              make(map[string]int, len(filter.XReplicasOnDifferentMap)),
		allowPoolDriverMixing: allowPoolDriverMixing,
		upgradeable:           make(map[string]string),
	}

	for i := range existing {
		replica := &existing[i]

		// corner-D2b: a node whose only replica is a diskless witness
		// (DISKLESS, typically also TIE_BREAKER) is NOT taken for
		// diskful placement — it's an UPGRADE candidate. Record it so
		// tryPlace can promote the witness in place, and crucially do
		// NOT add it to `taken` (which would make candidateNodeProps
		// reject it the way a real diskful peer is rejected). Diskful
		// replicas still claim the node via `taken` below.
		if slices.Contains(replica.Flags, apiv1.ResourceFlagDiskless) {
			s.upgradeable[naming.Key(replica.NodeName)] = replica.Props[storPoolNameProp]

			continue
		}

		s.taken[naming.Key(replica.NodeName)] = struct{}{}

		// Seed XReplicasOnDifferentMap buckets from this diskful
		// replica. DISKLESS witnesses (handled by the continue above)
		// don't occupy a topology bucket — they're network-only
		// attachments and upstream LINSTOR doesn't count them toward
		// x-replicas either (mirrors place_count's diskful-only
		// semantic).
		nodeProps := nodes[naming.Key(replica.NodeName)]
		for key := range filter.XReplicasOnDifferentMap {
			s.xBuckets[xBucketKey(key, nodeProps)]++
		}

		// Pre-seed shared-space anti-affinity: if an existing replica
		// already lives on a shared-LUN pool, no new replica may land
		// on a pool sharing that LUN identifier.
		stor := replica.Props[storPoolNameProp]
		if stor == "" {
			continue
		}

		pool, ok := s.pools[poolKey(replica.NodeName, stor)]
		if !ok {
			continue
		}

		s.recordSpace(&pool)

		// Pre-seed Bug 76 same-kind constraint from the first
		// diskful replica already on the RD. DISKLESS replicas
		// (handled by the continue above) don't claim a backing pool
		// so they never reach here — see IsProviderKindMixingAllowed
		// for the rationale.
		if s.firstKind == "" {
			s.firstKind = pool.ProviderKind
		}
	}

	return s
}

// candidateNodeProps returns the node props for pool.NodeName when
// every per-candidate constraint passes, plus an ok flag. Pulled out
// of tryPlace to keep that function under the gocyclo budget: each
// constraint is a short-circuit branch that adds to the count and
// the list grew long enough (taken / replicas_on_same / _different /
// x_replicas / shared-LUN / provider-kind-mix) to need its own frame.
// Returns (nil, false) on rejection so the caller stays a single
// if-not-ok-return.
func (s *state) candidateNodeProps(pool *apiv1.StoragePool) (map[string]string, bool) {
	if _, busy := s.taken[naming.Key(pool.NodeName)]; busy {
		return nil, false
	}

	nodeProps := s.nodes[naming.Key(pool.NodeName)]

	if !matchesTuple(nodeProps, s.filter.ReplicasOnSame, s.sameTuple) {
		return nil, false
	}

	if collidesWithDiff(nodeProps, s.filter.ReplicasOnDifferent, s.diffSeen) {
		return nil, false
	}

	// X-replicas-on-different bucket cap (scenario 9.W08): for each
	// <key, N> entry, reject the candidate when its bucket is full.
	// `--x-replicas-on-different site 1` becomes a hard "all-different"
	// rule; N=2 lets two replicas share a value (e.g. two per rack)
	// while still spreading the remaining replicas across other values.
	if s.exceedsXBucket(nodeProps) {
		return nil, false
	}

	if !s.fitsSpace(pool) {
		return nil, false
	}

	// A node without the space's node property cannot contribute its
	// topology key yet: no replica goes there (docs/shared-lun.md D26).
	if apiv1.IsSharedPoolKind(pool.ProviderKind) && !apiv1.NodeInSharedSpace(nodeProps, pool.SharedSpaceID) {
		return nil, false
	}

	// ProviderKind mixing gate (Bug 76): see allowsKindMix doc.
	if !s.allowsKindMix(pool.ProviderKind) {
		return nil, false
	}

	return nodeProps, true
}

// fitsSpace is the shared-space rule for a candidate pool.
//
// On the local kinds a sharedSpaceID is an anti-affinity label: pools
// sharing a backing LUN identifier cannot host two replicas of the same
// RD — at the physical layer they are the same disk, so a 2-replica
// placement onto the same SharedSpaceID would offer zero redundancy.
//
// On the shared kinds the rule inverts (docs/shared-lun.md 10.2): a
// replica there attaches the space's single copy, so every replica of
// the definition must be in the same space.
func (s *state) fitsSpace(pool *apiv1.StoragePool) bool {
	if apiv1.IsSharedPoolKind(pool.ProviderKind) {
		return s.space == "" || s.space == pool.SharedSpaceID
	}

	if pool.SharedSpaceID == "" {
		return true
	}

	_, dup := s.sharedSeen[pool.SharedSpaceID]

	return !dup
}

// recordSpace notes the space of a pool that holds a replica.
func (s *state) recordSpace(pool *apiv1.StoragePool) {
	if pool.SharedSpaceID == "" {
		return
	}

	if apiv1.IsSharedPoolKind(pool.ProviderKind) {
		if s.space == "" {
			s.space = pool.SharedSpaceID
		}

		return
	}

	s.sharedSeen[pool.SharedSpaceID] = struct{}{}
}

// exceedsXBucket reports whether placing a replica on the candidate
// node would push any XReplicasOnDifferentMap bucket past its cap.
// Scenario 9.W08: a bare `--replicas-on-different <key>` says "all
// replicas on different values"; `--x-replicas-on-different <key> N`
// loosens that to "at most N replicas per value of <key>", supporting
// stretched-DR layouts like 2 replicas per site × 2 sites.
//
// Nodes without the Aux property hash into the empty-value bucket,
// matching upstream LINSTOR — missing-property nodes are not special-
// cased the way bare `--replicas-on-different` treats them (see
// scenario 9.W07's "different from any value" gotcha).
func (s *state) exceedsXBucket(nodeProps map[string]string) bool {
	for key, maxPerBucket := range s.filter.XReplicasOnDifferentMap {
		if maxPerBucket <= 0 {
			// Defensive: a non-positive cap would silently lock the
			// cluster out of every node. Treat it as "no constraint"
			// so an operator's typo (`--x-replicas-on-different a 0`)
			// degrades gracefully instead of breaking placement.
			continue
		}

		if s.xBuckets[xBucketKey(key, nodeProps)] >= int(maxPerBucket) {
			return true
		}
	}

	return false
}

// xBucketKey returns the bucket-counter key for a node's value of
// the given X-replicas property. Format mirrors topologySeen's
// "<key>=<value>" so a future debug dump can render both maps with
// the same legend.
func xBucketKey(key string, nodeProps map[string]string) string {
	return key + "=" + nodeProps[auxKey(key)]
}

// allowsKindMix is the Bug 76 same-kind gate. Once the RD has one
// diskful replica, every subsequent diskful replica must land on a
// pool whose ProviderKind is compatible with the first one. This
// mirrors upstream LINSTOR's DeviceProviderKind.isMixingAllowed
// and prevents `r c test --auto-place 2` from spreading replicas
// across e.g. FILE_THIN + LVM_THIN — the symptom Bug 76 reports.
//
// Returns true when no diskful replica has been pinned yet
// (firstKind is the empty string) — the first replica is free to
// pick any kind.
func (s *state) allowsKindMix(kind string) bool {
	if s.firstKind == "" {
		return true
	}

	return IsProviderKindMixingAllowed(s.firstKind, kind, s.allowPoolDriverMixing)
}

func (s *state) tryPlace(ctx context.Context, st store.Store, rdName string, pool *apiv1.StoragePool) (bool, error) {
	nodeProps, ok := s.candidateNodeProps(pool)
	if !ok {
		return false, nil
	}

	created, err := s.writeReplica(ctx, st, rdName, pool)
	if errors.Is(err, errReplicaTerminating) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	// A witness taken over, whether seen before the placement or found
	// by the create, is deployed to but not created: the autoplace
	// waits for it, and a caller taking back what this call created
	// leaves it alone.
	s.deployed = append(s.deployed, pool.NodeName)
	if created {
		s.created = append(s.created, pool.NodeName)
	}

	s.taken[naming.Key(pool.NodeName)] = struct{}{}
	delete(s.upgradeable, naming.Key(pool.NodeName))

	if s.sameTuple == nil && len(s.filter.ReplicasOnSame) > 0 {
		s.sameTuple = lookupKeys(nodeProps, s.filter.ReplicasOnSame)
	}

	for _, spec := range s.filter.ReplicasOnDifferent {
		if _, _, hasValue := parseDiffSpec(spec); hasValue {
			continue
		}

		k := spec
		s.diffSeen[k+"="+nodeProps[auxKey(k)]] = struct{}{}
	}

	// Increment the X-replicas buckets after a successful placement
	// so subsequent candidates see the updated counts.
	for key := range s.filter.XReplicasOnDifferentMap {
		s.xBuckets[xBucketKey(key, nodeProps)]++
	}

	s.recordSpace(pool)

	// Lock in the RD's ProviderKind from the first diskful replica
	// (Bug 76). Subsequent tryPlace calls compare against this
	// captured value via IsProviderKindMixingAllowed.
	if s.firstKind == "" {
		s.firstKind = pool.ProviderKind
	}

	return true, nil
}

// writeReplica lands the diskful replica tryPlace chose on pool.
//
// corner-D2b: when the candidate node already hosts a diskless
// witness (recorded in `upgradeable` at newState time), promote it
// to diskful in place instead of creating a fresh Resource — a
// Create would hit ErrAlreadyExists and the witness would never gain
// a backing disk. The promote strips DISKLESS+TIE_BREAKER and stamps
// the chosen StorPoolName, the exact transition the explicit
// `r c <node> --storage-pool` toggle-disk path performs via
// pkg/rest.promoteDisklessReplica. A create that finds a replica
// written since newState goes through takeOverReplicaWrittenMeanwhile.
func (s *state) writeReplica(ctx context.Context, st store.Store, rdName string, pool *apiv1.StoragePool) (bool, error) {
	// Each replica with a disk takes a DRBD peer slot on every replica of
	// the definition. LINSTOR's autoplace creates its replicas through the
	// resource create, which refuses the one the slots cannot hold; the
	// placement stops there, with the replicas before it in place.
	err := store.CheckPeerSlotsForNewPeer(ctx, st, rdName, pool.NodeName)
	if err != nil {
		return false, errors.Wrapf(err, "place a replica of %s on %s", rdName, pool.NodeName)
	}

	if _, isWitness := s.upgradeable[naming.Key(pool.NodeName)]; isWitness {
		return false, s.promoteWitness(ctx, st, rdName, pool)
	}

	res := apiv1.Resource{
		Name:     rdName,
		NodeName: pool.NodeName,
		Props:    map[string]string{storPoolNameProp: pool.StoragePoolName},
	}

	err = st.Resources().Create(ctx, &res)
	if err == nil {
		return true, nil
	}

	if errors.Is(err, store.ErrAlreadyExists) {
		err = s.takeOverReplicaWrittenMeanwhile(ctx, st, rdName, pool)
	}

	return false, errors.Wrap(err, "create resource")
}

// promoteWitness converts the diskless witness already on pool.NodeName
// into a diskful replica backed by pool.StoragePoolName (corner-D2b).
// It strips DISKLESS + TIE_BREAKER and stamps StorPoolName via
// PatchResourceSpec — the same store-level transition that
// pkg/rest.promoteDisklessReplica performs for the explicit
// `r c <node> --storage-pool` toggle-disk path. The flag transition
// itself is shared through apiv1.PromoteWitnessFlags so both paths can
// never drift.
//
// The patch is conflict-safe: PatchResourceSpec re-runs the closure
// against the freshly-fetched live replica on every optimistic-
// concurrency retry, so a racing satellite Status write converges
// instead of clobbering the promote. The closure decides on that live
// replica, not on what the placement read earlier:
//
//   - a replica that turned diskful meanwhile is left as it is and
//     counts as placed;
//   - a replica being deleted is not promoted: the patch would land on
//     an object about to vanish, and the placement would count a
//     replica that is gone a moment later. errReplicaTerminating tells
//     the caller the node is not placed on;
//   - a replica that is gone (a concurrent witness-collapse) gets a
//     fresh diskful create so the placement still lands. When that
//     create finds a replica again, written in between, the next round
//     decides on it the same way rather than counting it unseen.
func (s *state) promoteWitness(ctx context.Context, st store.Store, rdName string, pool *apiv1.StoragePool) error {
	for range witnessTakeOverRounds {
		err := st.Resources().PatchResourceSpec(ctx, rdName, pool.NodeName, func(live *apiv1.Resource) error {
			if slices.Contains(live.Flags, apiv1.ResourceFlagDelete) {
				return errReplicaTerminating
			}

			if !isDisklessReplica(live.Flags) {
				return errReplicaDiskful
			}

			keep, _ := apiv1.PromoteWitnessFlags(live.Flags, true)
			live.Flags = keep

			if live.Props == nil {
				live.Props = map[string]string{}
			}

			live.Props[storPoolNameProp] = pool.StoragePoolName

			return nil
		})

		switch {
		case err == nil, errors.Is(err, errReplicaDiskful):
			return nil
		case errors.Is(err, errReplicaTerminating):
			return errReplicaTerminating
		case !errors.Is(err, store.ErrNotFound):
			return errors.Wrap(err, "promote witness to diskful")
		}

		res := apiv1.Resource{
			Name:     rdName,
			NodeName: pool.NodeName,
			Props:    map[string]string{storPoolNameProp: pool.StoragePoolName},
		}

		err = st.Resources().Create(ctx, &res)
		if !errors.Is(err, store.ErrAlreadyExists) {
			return errors.Wrap(err, "create resource after witness vanished")
		}
	}

	return errors.Wrapf(errReplicaKeptChanging, "replica of %s on %s", rdName, pool.NodeName)
}

// witnessTakeOverRounds bounds how often promoteWitness re-reads a
// replica that vanished and reappeared under it. One writer, the
// tiebreaker reconciler, can do that at most once per definition
// change, so a few rounds settle it.
const witnessTakeOverRounds = 3

// errReplicaTerminating is a replica the placement would take over
// that is being deleted. The node is not placed on.
var errReplicaTerminating = errors.New("replica is being deleted")

// errReplicaKeptChanging is a replica that vanished and came back on
// every round of promoteWitness.
var errReplicaKeptChanging = errors.New("kept changing during the placement")

// errReplicaDiskful stops a witness promotion that finds the replica
// diskful already: it is left as it is.
var errReplicaDiskful = errors.New("replica is diskful already")

// isDisklessReplica reports whether flags are those of a replica the
// placement takes over: a diskless replica or a TieBreaker witness.
func isDisklessReplica(flags []string) bool {
	return slices.Contains(flags, apiv1.ResourceFlagDiskless) ||
		slices.Contains(flags, apiv1.ResourceFlagTieBreaker)
}

// takeOverReplicaWrittenMeanwhile settles a create that found a replica
// of rdName already on pool.NodeName, written after the placement read
// the definition's replicas. The one writer that does that is the
// controller's tiebreaker reconciler: it watches the replicas the
// placement creates one by one, and at the two diskful replicas of a
// three-replica placement puts a TIE_BREAKER witness on the very node
// the third one is for. Counting that witness as the replica placed
// left the definition one diskful replica short, with a witness in its
// quorum, until a later placement promoted it minutes on. LINSTOR
// places a diskful replica over a TieBreaker by taking the witness
// over, as this placer does for a witness it saw before it started, so
// the replica found here goes through the same promoteWitness, which
// leaves a diskful one as it is.
func (s *state) takeOverReplicaWrittenMeanwhile(ctx context.Context, st store.Store, rdName string, pool *apiv1.StoragePool) error {
	return s.promoteWitness(ctx, st, rdName, pool)
}

// poolKey is the composite (node, pool) lookup key used to find a
// StoragePool from a Resource's StorPoolName + NodeName pair. The
// replica and the pool listing each spell the node their own way, so
// both halves are keys.
func poolKey(node, pool string) string {
	return naming.Key(node) + "\x1f" + naming.Key(pool)
}

func poolsByKey(pools []apiv1.StoragePool) map[string]apiv1.StoragePool {
	out := make(map[string]apiv1.StoragePool, len(pools))
	for i := range pools {
		out[poolKey(pools[i].NodeName, pools[i].StoragePoolName)] = pools[i]
	}

	return out
}

// applyNotPlaceWith drops every candidate pool whose node already hosts
// a replica of an RD named verbatim in filter.NotPlaceWithRsc OR matching
// filter.NotPlaceWithRscRegex (scenarios 2.10 / 2.11). Replicas of the RD
// being placed are skipped so the first replica doesn't lock the placer
// out of the cluster. An invalid regex is a silent no-op — operator typos
// must not strand placement.
//
// Returns the filtered candidates slice. When neither field is set the
// input is returned unchanged (zero allocations on the common path).
func (p *Placer) applyNotPlaceWith(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter, candidates []apiv1.StoragePool) ([]apiv1.StoragePool, error) {
	if len(filter.NotPlaceWithRsc) == 0 && filter.NotPlaceWithRscRegex == "" {
		return candidates, nil
	}

	var pattern *regexp.Regexp

	if filter.NotPlaceWithRscRegex != "" {
		// Compile-error is a silent no-op per spec: an operator typo
		// must never strand placement. The verbatim list still applies.
		re, compileErr := regexp.Compile(filter.NotPlaceWithRscRegex)
		if compileErr == nil {
			pattern = re
		}
	}

	all, err := p.store.Resources().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list resources for not-place-with filter")
	}

	excluded := make(map[string]struct{})

	for i := range all {
		// Skip resources of the RD being placed — otherwise the first
		// replica we land locks every subsequent placement out.
		if naming.Same(all[i].Name, rdName) {
			continue
		}

		if slices.Contains(filter.NotPlaceWithRsc, all[i].Name) {
			excluded[naming.Key(all[i].NodeName)] = struct{}{}

			continue
		}

		if pattern != nil && pattern.MatchString(all[i].Name) {
			excluded[naming.Key(all[i].NodeName)] = struct{}{}
		}
	}

	if len(excluded) == 0 {
		return candidates, nil
	}

	out := candidates[:0:0]

	for i := range candidates {
		if _, blocked := excluded[naming.Key(candidates[i].NodeName)]; blocked {
			continue
		}

		out = append(out, candidates[i])
	}

	return out, nil
}

// candidateGates bundles the rejection metadata produced by
// candidatePools alongside the surviving pool set. Pulled into a
// struct so candidatePools can report BOTH the FreeCapacity-floor
// witness (Bug 35) and the over-subscription cap witness (scenarios
// 7.W10 / 7.W11) without growing a four-return signature.
//
// maxFreeBelow: largest FreeCapacity among pools rejected by the
// physical floor. Zero when no pool tripped that gate.
//
// oversubBest: the over-subscription rejection with the LARGEST
// effective cap (i.e. the pool that came CLOSEST to satisfying the
// request after applying the ratio gates). Nil when no pool tripped
// the oversub gate. The caller surfaces this in
// OversubscriptionShortfallError so operators see the most relevant
// ratio to tune.
type candidateGates struct {
	maxFreeBelow int64
	// qcow2FloorBelow is the initial LV size the pool of maxFreeBelow
	// needed when it is a qcow2 pool; zero otherwise.
	qcow2FloorBelow int64
	oversubBest     *OversubscriptionShortfallError
}

// candidatePools returns the pool set eligible for a placement, after
// applying all filter constraints (kind, node list, pool list, provider
// list), the FreeCapacity floor (Bug 35) and the three over-subscription
// ratio caps (scenarios 7.W09 / 7.W10 / 7.W11). The returned
// candidateGates carries the witnesses needed to render an actionable
// 409 when placement ultimately falls short.
//
// minFreeKib==0 disables both gates (definitions-only or test paths
// with no VDs).
func (p *Placer) candidatePools(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter, minFreeKib int64) ([]apiv1.StoragePool, candidateGates, error) {
	all, err := p.store.StoragePools().List(ctx)
	if err != nil {
		return nil, candidateGates{}, errors.Wrap(err, "list storage pools")
	}

	all, err = SharedSpaceCapacity(ctx, p.store, all, rdName)
	if err != nil {
		return nil, candidateGates{}, err
	}

	disabled, err := p.disabledNodes(ctx)
	if err != nil {
		return nil, candidateGates{}, err
	}

	// Fold AutoplaceTarget=false nodes into the target-exclusion set
	// used by the candidate-pool filter ONLY. Kept separate from the
	// EVICTED/LOST `disabled` set on purpose: AutoplaceTarget excludes a
	// node from NEW placements but leaves existing replicas counting
	// toward place_count (no migration), whereas `disabled` also drops
	// existing replicas from the count so the gap is re-filled. Merging
	// the two for matchesPoolFilter is safe (both forbid landing a new
	// replica on the node); the divergence only matters for the
	// existing-replica accounting in countDiskfulReplicas, which keeps
	// using the EVICTED/LOST-only `disabled` set.
	excludedTargets, err := p.autoplaceExcludedNodes(ctx, disabled)
	if err != nil {
		return nil, candidateGates{}, err
	}

	ctrlProps, err := p.store.ControllerProps().Get(ctx)
	if err != nil {
		return nil, candidateGates{}, errors.Wrap(err, "get controller props")
	}

	floors, err := physicalFloors(ctx, p.store, all, minFreeKib)
	if err != nil {
		return nil, candidateGates{}, err
	}

	out, gates := applyCapacityAndOversubGates(all, filter, excludedTargets, ctrlProps, minFreeKib, floors)

	weights, err := p.loadWeights(ctx)
	if err != nil {
		return nil, candidateGates{}, err
	}

	rscPerNode, err := p.resourcesPerNode(ctx)
	if err != nil {
		return nil, candidateGates{}, err
	}

	rankCandidates(out, weights, rscPerNode)

	return out, gates, nil
}

// applyCapacityAndOversubGates is the gate-loop core split out of
// candidatePools so the latter stays under the funlen budget. Returns
// the surviving pool slice plus the closest-miss witnesses for the
// FreeCapacity floor (Bug 35) and the three over-subscription ratio
// caps (scenarios 7.W09 / 7.W10 / 7.W11).
func applyCapacityAndOversubGates(all []apiv1.StoragePool, filter *apiv1.AutoSelectFilter, disabled map[string]struct{}, ctrlProps map[string]string, minFreeKib int64, floors map[string]int64) ([]apiv1.StoragePool, candidateGates) {
	out := make([]apiv1.StoragePool, 0, len(all))
	gates := candidateGates{}

	for i := range all {
		pool := all[i]

		if !matchesPoolFilter(&pool, filter, disabled) {
			continue
		}

		// Capacity gate (Bug 35): drop pools that physically can't
		// host the largest volume of this RD. Track the largest
		// FreeCapacity among rejected pools so the caller can render
		// the actionable 409 ("required N KiB, max free M KiB").
		// This is the hard floor that protects against the 0-KiB-free
		// pool race seen in 7.15 e2e. A qcow2 pool takes from its
		// volume group only the volume's initial allocation; its
		// virtual size is the over-subscription gate's (QN5).
		floor, qcow2 := minFreeKib, false

		if pool.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
			if initial, ok := floors[pool.SharedSpaceID]; ok {
				floor, qcow2 = initial, true
			}
		}

		if minFreeKib > 0 && pool.FreeCapacity < floor {
			if pool.FreeCapacity >= gates.maxFreeBelow {
				gates.maxFreeBelow = pool.FreeCapacity
				gates.qcow2FloorBelow = 0

				if qcow2 {
					gates.qcow2FloorBelow = floor
				}
			}

			continue
		}

		// Over-subscription gate (scenarios 7.W09 / 7.W10 / 7.W11):
		// even if the physical floor passes, the per-pool logical
		// budget set by MaxFreeCapacityOversubscriptionRatio /
		// MaxTotalCapacityOversubscriptionRatio / MaxOversubscriptionRatio
		// can be below the request — accepting such a pool would
		// produce a successful Resource create followed by an opaque
		// satellite failure when the volume is sized.
		if minFreeKib > 0 && oversubRejects(&pool, ctrlProps, minFreeKib, &gates) {
			continue
		}

		out = append(out, pool)
	}

	return out, gates
}

// oversubRejects evaluates the over-subscription gate for a single
// pool and, on rejection, updates the closest-miss witness on gates.
// Returns true to signal the caller to drop the pool.
//
// "Closest miss" = the pool with the LARGEST effective cap among
// rejections — that's the one operators are closest to unlocking by
// raising the named ratio.
func oversubRejects(pool *apiv1.StoragePool, ctrlProps map[string]string, minFreeKib int64, gates *candidateGates) bool {
	capKib, kind, ratioValue := effectiveOversubCaps(pool, ctrlProps)
	if capKib >= minFreeKib {
		return false
	}

	if gates.oversubBest == nil || capKib > gates.oversubBest.EffectiveCapKib {
		gates.oversubBest = &OversubscriptionShortfallError{
			RequiredKib:     minFreeKib,
			PoolName:        pool.StoragePoolName,
			NodeName:        pool.NodeName,
			Ratio:           kind,
			RatioValue:      ratioValue,
			EffectiveCapKib: capKib,
		}
	}

	return true
}

// weights bundles the four `Autoplacer/Weights/*` controller-scope
// multipliers consumed by the scoring path. Default (unset) is 1.0 for
// every weight so a cluster that never touches the knobs gets "all four
// strategies equally weighted", which is the UG9 default.
type weights struct {
	maxFreeSpace     float64
	minReservedSpace float64
	minRscCount      float64
	maxThroughput    float64
}

// loadWeights reads the controller-scope props bag and decodes the four
// scoring weights. Missing or unparseable keys default to 1.0 so the
// composite score remains well-defined for fresh clusters. A negative
// weight is clamped to 0 — operators that fat-finger a "-1" shouldn't
// invert the strategy.
func (p *Placer) loadWeights(ctx context.Context) (weights, error) {
	props, err := p.store.ControllerProps().Get(ctx)
	if err != nil {
		return weights{}, errors.Wrap(err, "get controller props")
	}

	return weights{
		maxFreeSpace:     parseWeight(props[apiv1.PropAutoplacerWeightMaxFreeSpace]),
		minReservedSpace: parseWeight(props[apiv1.PropAutoplacerWeightMinReservedSpace]),
		minRscCount:      parseWeight(props[apiv1.PropAutoplacerWeightMinRscCount]),
		maxThroughput:    parseWeight(props[apiv1.PropAutoplacerWeightMaxThroughput]),
	}, nil
}

// loadAllowPoolDriverMixing reads the controller-scope
// `AllowMixingStoragePoolDriver` prop (scenario 6.W07) and returns the
// resolved boolean. Missing / empty / not-"true" → false, which keeps
// the placer on the Bug 76 same-kind default. Match is
// case-insensitive against "true" so an operator typing "True" or
// "TRUE" via REST still gets the override — mirroring upstream LINSTOR
// `Boolean.parseBoolean` semantics on this prop.
//
// Pulled out of assemblePlan so the read sits next to the existing
// controller-props consumer (loadWeights) and a future RG/RD-scope
// override (the natural follow-up cell) can extend the same path.
func (p *Placer) loadAllowPoolDriverMixing(ctx context.Context) (bool, error) {
	props, err := p.store.ControllerProps().Get(ctx)
	if err != nil {
		return false, errors.Wrap(err, "get controller props")
	}

	return strings.EqualFold(props[apiv1.PropAllowMixingStoragePoolDriver], "true"), nil
}

// parseWeight returns the float value of raw, defaulting to 1.0 for the
// empty string and clamping negative values to 0. Unparseable inputs
// fall back to the default to keep a typo from breaking placement.
func parseWeight(raw string) float64 {
	if raw == "" {
		return 1.0
	}

	weight, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 1.0
	}

	if weight < 0 {
		return 0
	}

	return weight
}

// resourcesPerNode counts every Resource the cluster is hosting,
// grouped by NodeName. Feeds the MinRscCount strategy's per-pool score
// of 1/(1+numResourcesOnNode).
func (p *Placer) resourcesPerNode(ctx context.Context) (map[string]int, error) {
	all, err := p.store.Resources().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list resources")
	}

	out := make(map[string]int, len(all))
	for i := range all {
		out[naming.Key(all[i].NodeName)]++
	}

	return out, nil
}

// rankCandidates sorts pools in place by descending composite score,
// breaking ties on NodeName (stable, matches the legacy sort's
// secondary key so downstream tests pinning specific node orders stay
// green). The composite score is sum(weight_i * score_i) with each
// strategy scored as:
//   - MaxFreeSpace:     FreeCapacity / TotalCapacity, or 0 when total=0
//   - MinReservedSpace: 1 - reservedKib/totalKib (reserved from
//     pool.Props[Aux/blockstor.org/reserved-kib], 0 if absent)
//   - MinRscCount:      1 / (1 + numResourcesOnNode(pool.NodeName))
//   - MaxThroughput:    throughput / maxThroughputInSet (0 when nobody
//     advertises a hint, or when this pool's hint is 0)
func rankCandidates(pools []apiv1.StoragePool, w weights, rscPerNode map[string]int) {
	if len(pools) < 2 {
		return
	}

	maxThroughput := 0.0

	for i := range pools {
		t := throughputHint(&pools[i])
		if t > maxThroughput {
			maxThroughput = t
		}
	}

	scores := make([]float64, len(pools))
	for i := range pools {
		scores[i] = composite(&pools[i], w, rscPerNode, maxThroughput)
	}

	sort.SliceStable(pools, func(i, j int) bool {
		if scores[i] != scores[j] {
			return scores[i] > scores[j]
		}

		return pools[i].NodeName < pools[j].NodeName
	})
}

// composite is the single-pool weighted score. Each per-strategy score
// is in [0..1] (so the four weights are commensurable); the function
// short-circuits when a strategy has weight 0 to avoid e.g. a divide-
// by-zero in the throughput path when no pool advertises a hint.
func composite(pool *apiv1.StoragePool, w weights, rscPerNode map[string]int, maxThroughput float64) float64 {
	score := 0.0

	if w.maxFreeSpace > 0 && pool.TotalCapacity > 0 {
		score += w.maxFreeSpace * (float64(pool.FreeCapacity) / float64(pool.TotalCapacity))
	}

	if w.minReservedSpace > 0 && pool.TotalCapacity > 0 {
		reserved := min(reservedKib(pool), pool.TotalCapacity)
		score += w.minReservedSpace * (1.0 - float64(reserved)/float64(pool.TotalCapacity))
	}

	if w.minRscCount > 0 {
		score += w.minRscCount * (1.0 / float64(1+rscPerNode[naming.Key(pool.NodeName)]))
	}

	if w.maxThroughput > 0 && maxThroughput > 0 {
		score += w.maxThroughput * (throughputHint(pool) / maxThroughput)
	}

	return score
}

// reservedKib reads the optional `Aux/blockstor.org/reserved-kib` pool
// prop. Missing/unparseable values score 0 — the MinReservedSpace
// strategy degrades to "no reservation reported", same as a literal 0.
func reservedKib(pool *apiv1.StoragePool) int64 {
	raw := pool.Props[apiv1.PropAuxPoolReservedKib]
	if raw == "" {
		return 0
	}

	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0
	}

	return v
}

// throughputHint reads the optional `Autoplacer/MaxThroughput` pool
// prop (bytes/sec — scenario 6.W11, mirrors upstream LINSTOR's
// `Autoplacer/MaxThroughput` long). Missing/unparseable returns 0 —
// the MaxThroughput strategy treats it as "unknown" and the pool
// contributes 0 to that strategy.
//
// Unit is bytes/sec (integer), but we decode through float64 so the
// composite scorer can normalise without a second int→float cast.
// Negative values clamp to 0 — an operator typo must not invert the
// strategy.
func throughputHint(pool *apiv1.StoragePool) float64 {
	raw := pool.Props[apiv1.PropAutoplacerMaxThroughput]
	if raw == "" {
		return 0
	}

	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 {
		return 0
	}

	return v
}

// matchesPoolFilter is the AutoSelectFilter eligibility check for a
// single pool: drops the DISKLESS provider kind, drops pools on
// target-excluded nodes (the EVICTED / LOST `disabled` set plus
// `AutoplaceTarget=false` nodes — see autoplaceExcludedNodes), and
// enforces every name-list / provider-list constraint on the filter.
// The `disabled` map the caller passes here is the target-exclusion
// set, NOT the EVICTED/LOST-only set used for existing-replica
// accounting. Returns true when the pool clears every
// non-capacity gate; the capacity gate stays in candidatePools so it
// can also track the largest rejected FreeCapacity for the error
// envelope. Split out to keep candidatePools under the gocyclo budget.
func matchesPoolFilter(pool *apiv1.StoragePool, filter *apiv1.AutoSelectFilter, disabled map[string]struct{}) bool {
	if pool.ProviderKind == apiv1.StoragePoolKindDiskless {
		return false
	}

	if _, off := disabled[naming.Key(pool.NodeName)]; off {
		return false
	}

	// Drop pools whose satellite has marked them as missing
	// (backing zpool / VG / FILE_THIN dir was destroyed out-of-band).
	// Without this gate the placer would happily land a replica on a
	// pool whose ZVOL create is guaranteed to fail, leaving DRBD slot
	// up on the healthy peer and resync stuck at 1%.
	if pool.PoolMissing {
		return false
	}

	// A pool whose storage was declared lost takes nothing again
	// (docs/storage-pool-lost.md 4.1).
	if pool.Lost != nil {
		return false
	}

	if filter.StoragePool != "" && !naming.Same(pool.StoragePoolName, filter.StoragePool) {
		return false
	}

	// A pool of a shared kind is picked only when the filter names it:
	// a replica there is an attachment of one copy, without DRBD, so an
	// autoplace that did not ask for the space must not land in it
	// (docs/shared-lun.md 10.2).
	if apiv1.IsSharedPoolKind(pool.ProviderKind) && !FilterNamesPool(filter, pool) {
		return false
	}

	if len(filter.StoragePoolList) > 0 && !slices.ContainsFunc(filter.StoragePoolList, func(n string) bool { return naming.Same(n, pool.StoragePoolName) }) {
		return false
	}

	if len(filter.NodeNameList) > 0 && !slices.ContainsFunc(filter.NodeNameList, func(n string) bool { return naming.Key(n) == naming.Key(pool.NodeName) }) {
		return false
	}

	// Provider-kind filter (Bug 15 / snapshot-restore-resource):
	// `zfs send` and `dd`/`lvm` payloads are not interchangeable,
	// so cloning from a snapshot on a ZFS_THIN pool onto an
	// LVM_THIN target fails opaquely at satellite send/recv time.
	// Fail-fast at the placer layer by dropping pools whose
	// ProviderKind isn't in the caller's allow-list.
	if len(filter.ProviderList) > 0 && !slices.Contains(filter.ProviderList, pool.ProviderKind) {
		return false
	}

	return true
}

// FilterNamesPool reports whether filter names pool by its name or its
// kind. A pool of a shared kind is a candidate only when it is named.
func FilterNamesPool(filter *apiv1.AutoSelectFilter, pool *apiv1.StoragePool) bool {
	if filter == nil {
		return false
	}

	if filter.StoragePool != "" && naming.Same(pool.StoragePoolName, filter.StoragePool) {
		return true
	}

	if slices.ContainsFunc(filter.StoragePoolList, func(n string) bool { return naming.Same(n, pool.StoragePoolName) }) {
		return true
	}

	return slices.Contains(filter.ProviderList, pool.ProviderKind)
}

// requiredKib returns the SizeKib of the largest VolumeDefinition on
// the named RD. Every volume of an RD provisions against the same pool
// (upstream LINSTOR contract), so the per-pool capacity gate must clear
// the biggest of them. Returns 0 — no filter — when the RD has no VDs
// yet (e.g. definitions-only spawn path where the autoplacer races
// ahead of spawnVolumeDefinitions, or a bare-RD autoplace before any
// resize). A storage backend reporting an empty VD list is the
// idempotent "nothing to gate" case, not an error.
func (p *Placer) requiredKib(ctx context.Context, rdName string) (int64, error) {
	vds, err := p.store.VolumeDefinitions().List(ctx, rdName)
	if err != nil {
		return 0, errors.Wrap(err, "list volume definitions")
	}

	var maxKib int64

	for i := range vds {
		if vds[i].SizeKib > maxKib {
			maxKib = vds[i].SizeKib
		}
	}

	return maxKib, nil
}

// disabledNodes is the union of EVICTED + LOST flagged nodes. Autoplace
// must never pick them — eviction is the operator's signal to drain.
func (p *Placer) disabledNodes(ctx context.Context) (map[string]struct{}, error) {
	nodes, err := p.store.Nodes().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list nodes")
	}

	return disabledNodeSet(nodes), nil
}

// DiskfulReplicaCount is how many of a definition's replicas Place
// counts toward the place count, given the cluster's nodes. A caller
// that already holds both can tell from it, without a read of its own,
// that Place would add no diskful replica.
func DiskfulReplicaCount(existing []apiv1.Resource, nodes []apiv1.Node) int {
	return countDiskfulReplicas(existing, disabledNodeSet(nodes))
}

// disabledNodeSet is disabledNodes over a node list already read.
func disabledNodeSet(nodes []apiv1.Node) map[string]struct{} {
	out := make(map[string]struct{}, len(nodes))

	for i := range nodes {
		for _, f := range nodes[i].Flags {
			if f == apiv1.NodeFlagEvicted || f == apiv1.NodeFlagLost {
				out[naming.Key(nodes[i].Name)] = struct{}{}

				break
			}
		}
	}

	return out
}

// autoplaceExcludedNodes returns the set of nodes that may not host a
// NEW replica: the EVICTED / LOST `disabled` set plus every node whose
// `AutoplaceTarget` prop parses to an explicit false. The returned map
// is a fresh copy so the caller's `disabled` set (used for the
// existing-replica accounting in countDiskfulReplicas, which must NOT
// pick up the AutoplaceTarget exclusion) stays untouched.
//
// AutoplaceTarget is the maintenance-drain opt-out
// (kb.linbit.com/linstor/preventing-linstor-resource-placement-on-a-node):
// existing replicas on the node are left alone and still count toward
// place_count, but the autoplacer never selects the node for a new
// replica. Only a parseable false excludes the node — any other value
// (true, unset, an operator typo) keeps the node eligible, so a
// fat-fingered prop can never silently drain the cluster off the node.
func (p *Placer) autoplaceExcludedNodes(ctx context.Context, disabled map[string]struct{}) (map[string]struct{}, error) {
	nodes, err := p.store.Nodes().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list nodes")
	}

	out := make(map[string]struct{}, len(disabled)+len(nodes))
	for name := range disabled {
		out[name] = struct{}{}
	}

	for i := range nodes {
		raw, ok := nodes[i].Props[apiv1.PropAutoplaceTarget]
		if !ok {
			continue
		}

		v, perr := strconv.ParseBool(raw)
		if perr == nil && !v {
			out[naming.Key(nodes[i].Name)] = struct{}{}
		}
	}

	return out, nil
}

func (p *Placer) nodesByName(ctx context.Context) (map[string]map[string]string, error) {
	return NodeProps(ctx, p.store)
}

// --- topology helpers ---------------------------------------------------

func topologyTuple(existing []apiv1.Resource, nodes map[string]map[string]string, keys []string) map[string]string {
	if len(keys) == 0 || len(existing) == 0 {
		return nil
	}

	return lookupKeys(nodes[naming.Key(existing[0].NodeName)], keys)
}

func topologySeen(existing []apiv1.Resource, nodes map[string]map[string]string, keys []string) map[string]struct{} {
	out := map[string]struct{}{}

	for _, spec := range keys {
		// "key=value" form is a soft-exclusion, not anti-affinity —
		// don't pre-seed it into the diff seen-set. Such entries are
		// handled by partitionByExclusion + the two-pass place loop.
		if _, _, hasValue := parseDiffSpec(spec); hasValue {
			continue
		}

		k := spec

		for i := range existing {
			value := nodes[naming.Key(existing[i].NodeName)][auxKey(k)]
			out[k+"="+value] = struct{}{}
		}
	}

	return out
}

func matchesTuple(nodeProps map[string]string, keys []string, want map[string]string) bool {
	if want == nil {
		return true
	}

	for _, spec := range keys {
		// `key=value` form (scenario 9.W06): only the key half is
		// looked up in nodeProps; want already carries the pinned
		// value. Bare-key form falls through to the same comparison.
		key, _, _ := parseSameSpec(spec)
		if nodeProps[auxKey(key)] != want[auxKey(key)] {
			return false
		}
	}

	return true
}

func collidesWithDiff(nodeProps map[string]string, keys []string, seen map[string]struct{}) bool {
	for _, spec := range keys {
		// Value-form entries don't participate in anti-affinity; they
		// are soft-exclusions handled at the candidate-partitioning
		// layer. Skip them so a key="zone=us-east" filter doesn't
		// accidentally collide with itself.
		if _, _, hasValue := parseDiffSpec(spec); hasValue {
			continue
		}

		k := spec
		if _, dup := seen[k+"="+nodeProps[auxKey(k)]]; dup {
			return true
		}
	}

	return false
}

func lookupKeys(nodeProps map[string]string, keys []string) map[string]string {
	out := make(map[string]string, len(keys))
	for _, spec := range keys {
		// `key=value` value-pin form (scenario 9.W06): tuple slot
		// stores the pinned value directly so matchesTuple compares
		// nodeProps against the operator-declared value, not against
		// whatever the first-placed replica happened to carry.
		key, value, hasValue := parseSameSpec(spec)
		if hasValue {
			out[auxKey(key)] = value

			continue
		}

		out[auxKey(key)] = nodeProps[auxKey(key)]
	}

	return out
}

func auxKey(key string) string {
	const prefix = "Aux/"
	if strings.HasPrefix(key, prefix) {
		return key
	}

	return prefix + key
}

// parseDiffSpec splits a replicas_on_different entry into its key and
// optional value half. Per UG9, a bare "key" means "spread replicas
// across distinct values of key" (anti-affinity); a "key=value" form
// means "nodes carrying that exact pair are LAST resort" (soft
// exclusion). The third return tells the caller which mode this spec
// is in.
func parseDiffSpec(spec string) (string, string, bool) {
	k, v, ok := strings.Cut(spec, "=")
	if !ok {
		return spec, "", false
	}

	return k, v, true
}

// parseSameSpec splits a replicas_on_same entry into its key and
// optional value half. Per UG9 (scenario 9.W06), a bare "key" means
// "all replicas must share the same value of key" (group affinity);
// a "key=value" form means "all replicas must carry exactly that
// pair" (value pinning — nodes without the property or with a
// different value are EXCLUDED). The third return tells the caller
// which mode this spec is in. Mirrors parseDiffSpec.
func parseSameSpec(spec string) (string, string, bool) {
	k, v, ok := strings.Cut(spec, "=")
	if !ok {
		return spec, "", false
	}

	return k, v, true
}

// partitionByExclusion separates the candidate pool list into a
// "preferred" bucket (nodes that don't carry any of the soft-exclusion
// `key=value` pairs from replicas_on_different) and a "last-resort"
// bucket (nodes that carry at least one). The placer drains preferred
// first; only when preferred is exhausted does it touch last-resort,
// matching the UG9 contract: value-form excludes those nodes from
// normal selection but does not hard-forbid them.
//
// When the filter carries no value-form entries, every candidate ends
// up in preferred — the function is a no-op for the common case.
func partitionByExclusion(candidates []apiv1.StoragePool, nodes map[string]map[string]string, keys []string) ([]apiv1.StoragePool, []apiv1.StoragePool) {
	// Fast path: no value-form entries → everything is preferred.
	hasAnyValueForm := false

	for _, spec := range keys {
		if _, _, hv := parseDiffSpec(spec); hv {
			hasAnyValueForm = true

			break
		}
	}

	if !hasAnyValueForm {
		return candidates, nil
	}

	var (
		preferred  []apiv1.StoragePool
		lastResort []apiv1.StoragePool
	)

	for i := range candidates {
		pool := candidates[i]
		nodeProps := nodes[naming.Key(pool.NodeName)]

		if matchesAnyExcludedPair(nodeProps, keys) {
			lastResort = append(lastResort, pool)

			continue
		}

		preferred = append(preferred, pool)
	}

	return preferred, lastResort
}

// matchesAnyExcludedPair returns true when at least one value-form
// entry in keys matches the node's Aux/<key> property. This is the
// per-node test that drives partitionByExclusion's bucketing.
func matchesAnyExcludedPair(nodeProps map[string]string, keys []string) bool {
	for _, spec := range keys {
		k, v, hasValue := parseDiffSpec(spec)
		if !hasValue {
			continue
		}

		if nodeProps[auxKey(k)] == v {
			return true
		}
	}

	return false
}

// filterSamePinned drops every candidate whose node violates a
// `replicas_on_same Aux/<key>=<val>` value-pin (scenario 9.W06).
// Nodes whose Aux property is unset or carries a different value are
// excluded outright — operator intent is "place ONLY on the pinned
// bucket". Bare-key specs are unaffected; the function is a no-op
// when no value-pin entries are present (zero allocations on the
// common path).
func filterSamePinned(candidates []apiv1.StoragePool, nodes map[string]map[string]string, keys []string) []apiv1.StoragePool {
	hasAnyValueForm := false

	for _, spec := range keys {
		if _, _, hv := parseSameSpec(spec); hv {
			hasAnyValueForm = true

			break
		}
	}

	if !hasAnyValueForm {
		return candidates
	}

	out := candidates[:0:0]

	for i := range candidates {
		nodeProps := nodes[naming.Key(candidates[i].NodeName)]

		if matchesAllSamePins(nodeProps, keys) {
			out = append(out, candidates[i])
		}
	}

	return out
}

// matchesAllSamePins reports whether the node satisfies every value-
// pin spec in keys. Bare-key specs are skipped — they are group-
// affinity constraints handled by pickSameGroup, not exclusion gates.
func matchesAllSamePins(nodeProps map[string]string, keys []string) bool {
	for _, spec := range keys {
		key, value, hasValue := parseSameSpec(spec)
		if !hasValue {
			continue
		}

		if nodeProps[auxKey(key)] != value {
			return false
		}
	}

	return true
}

// pickSameGroup partitions candidates by their `replicas_on_same`
// tuple, picks a group big enough to hold place_count, and returns
// only those candidates plus the locked-in tuple. When no group is
// large enough we return the candidates unchanged — the placer will
// then fail the conflict check honestly.
//
// Group sizing counts UNIQUE nodes, not pools (Bug 44). A node with
// two pools still hosts at most one replica per RD, so a group
// holding `pools=[n1.fast, n1.slow]` can satisfy `want=2` only on
// paper. Counting unique nodes is what matches the placer's per-node
// taken-set semantic and keeps cross-zone leaks from sneaking in via
// multi-pool nodes.
func pickSameGroup(candidates []apiv1.StoragePool, nodes map[string]map[string]string, keys []string, want int) ([]apiv1.StoragePool, map[string]string) {
	type group struct {
		tuple map[string]string
		key   string
		pools []apiv1.StoragePool
		seen  map[string]struct{}
		free  int64
	}

	byKey := map[string]*group{}

	for i := range candidates {
		pool := candidates[i]
		tuple := lookupKeys(nodes[naming.Key(pool.NodeName)], keys)
		key := tupleKey(tuple)

		grp, ok := byKey[key]
		if !ok {
			grp = &group{tuple: tuple, key: key, seen: map[string]struct{}{}}
			byKey[key] = grp
		}

		grp.pools = append(grp.pools, pool)
		grp.seen[naming.Key(pool.NodeName)] = struct{}{}
		grp.free += pool.FreeCapacity
	}

	groups := make([]*group, 0, len(byKey))
	for _, grp := range byKey {
		if len(grp.seen) >= want {
			groups = append(groups, grp)
		}
	}

	if len(groups) == 0 {
		return candidates, nil
	}

	sort.SliceStable(groups, func(i, j int) bool {
		if groups[i].free != groups[j].free {
			return groups[i].free > groups[j].free
		}

		return groups[i].key < groups[j].key
	})

	winner := groups[0]

	return winner.pools, winner.tuple
}

func tupleKey(tuple map[string]string) string {
	const fieldSep = "\x1f"

	propKeys := make([]string, 0, len(tuple))
	for propKey := range tuple {
		propKeys = append(propKeys, propKey)
	}

	sort.Strings(propKeys)

	var buf strings.Builder

	for i, propKey := range propKeys {
		if i > 0 {
			buf.WriteString(fieldSep)
		}

		buf.WriteString(propKey)
		buf.WriteByte('=')
		buf.WriteString(tuple[propKey])
	}

	return buf.String()
}

// restoreFromSnapshotProp is the RD prop the snapshot-restore /
// clone REST handlers stamp on a restored target
// (`<srcRD>:<snapName>`). The placer keys its Bug 038 restore-source
// constraints on it; the literal mirrors pkg/rest and pkg/dispatcher.
const restoreFromSnapshotProp = "BlockstorRestoreFromSnapshot"

// constrainFilterToRestoreSource applies the restore-source BACKEND
// pin for an RD that was materialised from a snapshot
// (BlockstorRestoreFromSnapshot prop): candidate pools are pinned to
// the source replica's ProviderKind, or once the source is gone, the
// backend of the pool the snapshot records its copies in. Returns the
// caller's filter
// untouched when the RD carries no restore marker (the overwhelmingly
// common case).
//
// Bug 038 (release gate): the REST autoplace handler applied the
// provider pin at the wire edge, but the controller-side Place callers
// (ResourceGroup apply, RG rebalance, node replacement) fed the placer
// the RAW RG SelectFilter. On a clone whose source lived on a FILE_THIN
// pool, the RG reconciler's pass landed the target replica on a ZFS
// pool — the satellite then piped the FILE_THIN snapshot stream into
// `zfs recv`, which looped forever on `cannot receive: invalid stream
// (bad magic number)` and the clone never reached UpToDate. Enforcing
// the BACKEND pin inside Place closes the cross-backend gap for every
// current and future caller.
//
// The provider pin overrides any caller-supplied ProviderList (same
// contract as the REST autoplace handler): snapshot streams of
// different backends are not interchangeable, so a wider caller list
// can never be honoured safely.
//
// We deliberately DO NOT pin NodeNameList to the snapshot's nodes here.
// An earlier revision did, but that broke legitimate STAGED cross-node
// bring-up: after the node-local restore lands on the snapshot nodes,
// an operator (or linstor-csi) adds a further replica on a fresh node
// via `rd ap`, and the satellite populates it over the wire — DRBD
// network resync from the restored peer (or the CrossNodeFetcher
// `zfs send | recv` ship path). Hard-pinning the candidate set to the
// snapshot's nodes made the controller-side RG reconciler refuse to
// ever place that cross-node replica. The same-backend pin is what
// prevents the bad-magic loop; node selection stays the operator's /
// autoplacer's call, and the REST `--node-name` Bug 397 guard already
// rejects an explicit diskful replica on a snapshot-less node up front.
//
// Every lookup is best-effort: when the marker is malformed, or neither
// the source's live replicas nor the snapshot's recorded pools name a
// backend, the filter passes through unchanged and the regular placement gates
// apply (satellite-side Bug 397 blank-fallback seeding still protects
// data integrity in those edge cases).
func (p *Placer) constrainFilterToRestoreSource(ctx context.Context, rdName string, filter *apiv1.AutoSelectFilter) *apiv1.AutoSelectFilter {
	rd, err := p.store.ResourceDefinitions().Get(ctx, rdName)
	if err != nil {
		return filter
	}

	stamp := rd.Props[restoreFromSnapshotProp]
	if stamp == "" {
		return filter
	}

	kind := RestoreSourceProviderKind(ctx, p.store, stamp)
	if kind == "" {
		return filter
	}

	// Copy so the constraint never leaks into the caller's filter
	// (RG reconcilers reuse their filter across sibling RDs).
	out := *filter
	out.ProviderList = []string{kind}

	return &out
}

// RestoreSourceProviderKind is the ProviderKind a replica of a definition
// restored from stamp (`<srcRD>:<snapName>`) has to be placed on: the
// backend of the source's live replicas, or, once the source has none
// left, the backend of the pool the snapshot records holding a copy in.
// Without that fallback the backend pin disappeared exactly when the
// source was deleted, and a clone could land on a pool of another backend
// whose snapshot stream it cannot receive. "" when neither names one.
func RestoreSourceProviderKind(ctx context.Context, st store.Store, stamp string) string {
	srcRD, snapName, ok := strings.Cut(stamp, ":")
	if !ok || srcRD == "" {
		return ""
	}

	if kind := SourceProviderKind(ctx, st, srcRD); kind != "" {
		return kind
	}

	if snapName == "" {
		return ""
	}

	snap, err := st.Snapshots().Get(ctx, srcRD, snapName)
	if err != nil {
		return ""
	}

	for i := range snap.Snapshots {
		kind := poolProviderKind(ctx, st, snap.Snapshots[i].NodeName, snap.Snapshots[i].StoragePool)
		if kind != "" {
			return kind
		}
	}

	return ""
}

// RestoreCopyPools names, per node (keyed by naming.Key), the pool the
// snapshot behind stamp records holding that node's copy in. A replica
// placed on such a node is cloned from that copy, so it has to land in
// that pool: on a node with two pools of one backend another pool holds
// no snapshot to clone from. Nil when stamp names no snapshot or the
// snapshot records no pool.
func RestoreCopyPools(ctx context.Context, st store.Store, stamp string) map[string]string {
	srcRD, snapName, ok := strings.Cut(stamp, ":")
	if !ok || srcRD == "" || snapName == "" {
		return nil
	}

	snap, err := st.Snapshots().Get(ctx, srcRD, snapName)
	if err != nil {
		return nil
	}

	var pools map[string]string

	for i := range snap.Snapshots {
		if pool := snap.Snapshots[i].StoragePool; pool != "" {
			if pools == nil {
				pools = map[string]string{}
			}

			pools[naming.Key(snap.Snapshots[i].NodeName)] = pool
		}
	}

	return pools
}

// pinRestoreCopyPools drops, for a definition restored from a snapshot,
// every candidate pool on a node whose copy the snapshot records in another
// pool of that node. Nodes without a recorded copy are left to the backend
// pin.
func (p *Placer) pinRestoreCopyPools(ctx context.Context, rdName string, candidates []apiv1.StoragePool) []apiv1.StoragePool {
	rd, err := p.store.ResourceDefinitions().Get(ctx, rdName)
	if err != nil {
		return candidates
	}

	pinned := RestoreCopyPools(ctx, p.store, rd.Props[restoreFromSnapshotProp])
	if len(pinned) == 0 {
		return candidates
	}

	out := make([]apiv1.StoragePool, 0, len(candidates))

	for i := range candidates {
		pool, ok := pinned[naming.Key(candidates[i].NodeName)]
		if ok && pool != candidates[i].StoragePoolName {
			continue
		}

		out = append(out, candidates[i])
	}

	return out
}

// poolProviderKind is the backend of pool on node, or "" when it is not
// known or is diskless.
func poolProviderKind(ctx context.Context, st store.Store, node, pool string) string {
	if pool == "" {
		return ""
	}

	sp, err := st.StoragePools().Get(ctx, node, pool)
	if err != nil || sp.ProviderKind == apiv1.StoragePoolKindDiskless {
		return ""
	}

	return sp.ProviderKind
}

// SourceProviderKind returns the ProviderKind of the pool backing the
// named RD's first non-Diskless replica, or "" when none is
// resolvable. Shared by the placer's restore-source constraint and
// the REST autoplace handler's clone provider pin — `zfs send` and
// dd/lvm payloads are not interchangeable, so a clone target must
// stay on the source's backend.
func SourceProviderKind(ctx context.Context, st store.Store, srcRDName string) string {
	resList, err := st.Resources().ListByDefinition(ctx, srcRDName)
	if err != nil {
		return ""
	}

	for i := range resList {
		res := &resList[i]
		if slices.Contains(res.Flags, apiv1.ResourceFlagDiskless) {
			continue
		}

		pool := res.Props[storPoolNameProp]
		if pool == "" {
			continue
		}

		sp, err := st.StoragePools().Get(ctx, res.NodeName, pool)
		if err != nil {
			continue
		}

		if sp.ProviderKind == "" || sp.ProviderKind == apiv1.StoragePoolKindDiskless {
			continue
		}

		return sp.ProviderKind
	}

	return ""
}

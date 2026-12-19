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

package cli

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/passphrase"
	"github.com/cozystack/blockstor/pkg/propwhitelist"
	"github.com/cozystack/blockstor/pkg/store"

	"github.com/cozystack/blockstor/internal/cli/command"
	"github.com/cozystack/blockstor/internal/cli/view"
)

// propertyAccessor reads and writes one object's property bag. Every
// noun that supports set-property/list-properties plugs into the same
// two handlers through this, so the empty-value-deletes rule below
// cannot drift between them.
type propertyAccessor struct {
	// args is how many positionals identify the object (1 for a node
	// or definition, 0 for the controller).
	args int
	get  func(context.Context, store.Store, []string) (map[string]string, error)
	// edit applies `change` to the object's own property map inside
	// the store's fetch → mutate → patch retry loop.
	//
	// It replaced a `set(whole map)` shape, which read the bag, edited
	// it locally and wrote the result back wholesale: a key another
	// writer added in between was reverted, silently and with no
	// error. That is not hypothetical — the satellite and the
	// migration reconciler both stamp per-replica properties, and a
	// `resource set-property` racing one of them undid its work.
	edit func(ctx context.Context, st store.Store, ident []string, change func(map[string]string) error) error
	// whitelist is the LINSTOR whitelist object the bag belongs to; a
	// DrbdOptions key it does not list, or a value its rule refuses, is
	// refused before the bag is touched, as on the REST door. Set from
	// propertyNouns; the zero value judges nothing.
	whitelist propwhitelist.Object
	// namedKey judges the key an operator NAMED, before the bag is
	// touched. The edit guards judge the resulting state, which cannot
	// see an operator setting an immutable key to the value it already
	// has — REST refuses that, so this door has to as well.
	namedKey func(key string, deleting bool) error
}

// withNamedKeyGuard attaches a named-key guard to an accessor built by
// objectProps, whose signature carries only the state-comparing guards.
func withNamedKeyGuard(accessor propertyAccessor, guard func(string, bool) error) propertyAccessor {
	accessor.namedKey = guard

	return accessor
}

// setProperty implements `<noun> set-property`.
//
// An EMPTY value DELETES the key. That is the upstream behaviour this
// repo's replay workflows depend on: they restore a cluster's
// automatic behaviour by setting a property to "" and then assert the
// key is gone.
func setProperty(accessor propertyAccessor) handler {
	return func(ctx context.Context, run *runContext) error {
		want := accessor.args + 1

		if len(run.Flags.Positionals) < want {
			return fmt.Errorf("%w: set-property needs %d argument(s) plus a key", command.ErrUsage, accessor.args)
		}

		ident := run.Flags.Positionals[:accessor.args]
		key := run.Flags.Positionals[accessor.args]

		value := ""
		if len(run.Flags.Positionals) > want {
			value = run.Flags.Positionals[want]
		}

		if value != "" && passphrase.IsPlaintextPropKey(key) {
			return fmt.Errorf("%w: %s", errPlaintextPassphraseProp, key)
		}

		if value != "" {
			whitelistErr := propwhitelist.Check(accessor.whitelist, key, value)
			if whitelistErr != nil {
				return fmt.Errorf("%w: %w", errUnwhitelistedProp, whitelistErr)
			}

			value = propwhitelist.Normalize(accessor.whitelist, key, value)
		}

		if accessor.namedKey != nil {
			named := accessor.namedKey(key, value == "")
			if named != nil {
				return named
			}
		}

		return accessor.edit(ctx, run.Store, ident, func(props map[string]string) error {
			if value == "" {
				delete(props, key)
			} else {
				props[key] = value
			}

			return nil
		})
	}
}

// listProperties implements `<noun> list-properties`.
func listProperties(accessor propertyAccessor) handler {
	return func(ctx context.Context, run *runContext) error {
		if len(run.Flags.Positionals) < accessor.args {
			return fmt.Errorf("%w: list-properties needs %d argument(s)", command.ErrUsage, accessor.args)
		}

		props, err := accessor.get(ctx, run.Store, run.Flags.Positionals[:accessor.args])
		if err != nil {
			return err
		}

		keys := make([]string, 0, len(props))
		for key := range props {
			keys = append(keys, key)
		}

		sort.Strings(keys)

		if run.Flags.Machine {
			pairs := make([]map[string]string, 0, len(keys))
			for _, key := range keys {
				pairs = append(pairs, map[string]string{"key": key, "value": props[key]})
			}

			return machineOut(run, pairs)
		}

		tbl := &metav1.Table{ColumnDefinitions: view.PropertyColumns()}
		for _, key := range keys {
			tbl.Rows = append(tbl.Rows, metav1.TableRow{Cells: []any{key, props[key]}})
		}

		return run.render(tbl)
	}
}

// objectProps builds an accessor for any kind whose property bag is a
// plain field on a fetch-mutate-update object. Keeping the shape in
// one place is what stops the empty-value-deletes rule from drifting
// between nouns.
//
// `args` is how many positionals name the object: one for a node or a
// definition, two for the composite-keyed kinds (a storage pool is
// (node, pool), a volume definition is (definition, volume number)).
func objectProps[T any](
	kind string,
	args int,
	get func(context.Context, store.Store, []string) (T, error),
	bag func(*T) *map[string]string,
	patch func(ctx context.Context, st store.Store, ident []string, mutate func(*T) error) error,
	guards ...func(before, after map[string]string) error,
) propertyAccessor {
	return propertyAccessor{
		args: args,
		get: func(ctx context.Context, st store.Store, ident []string) (map[string]string, error) {
			obj, err := get(ctx, st, ident)
			if err != nil {
				return nil, fmt.Errorf("get %s %s: %w", kind, strings.Join(ident, "/"), err)
			}

			return maps.Clone(*bag(&obj)), nil
		},
		edit: func(ctx context.Context, st store.Store, ident []string, change func(map[string]string) error) error {
			err := patch(ctx, st, ident, func(obj *T) error {
				props := bag(obj)
				if *props == nil {
					*props = map[string]string{}
				}

				// Snapshot before the caller edits, so a guard can judge
				// the resulting state rather than the requested operation.
				// set, delete and delete-namespace reach the bag by
				// different routes; comparing states catches all of them,
				// including whichever route is added next.
				before := maps.Clone(*props)

				changeErr := change(*props)
				if changeErr != nil {
					return changeErr
				}

				for _, guard := range guards {
					guardErr := guard(before, *props)
					if guardErr != nil {
						return guardErr
					}
				}

				return nil
			})
			if err != nil {
				return fmt.Errorf("update %s %s: %w", kind, strings.Join(ident, "/"), err)
			}

			return nil
		},
	}
}

// rdProps accesses a resource definition's property bag. The props blockstor
// writes to record what a definition is are refused here as on the REST door.
//
//nolint:gochecknoglobals // static accessor table
var rdProps = withNamedKeyGuard(objectProps("resource definition", 1,
	func(ctx context.Context, st store.Store, ident []string) (apiv1.ResourceDefinition, error) {
		return st.ResourceDefinitions().Get(ctx, ident[0])
	},
	func(def *apiv1.ResourceDefinition) *map[string]string { return &def.Props },
	patchDefinitionProps,
	store.RollbackMarkClearRefusal,
), refuseServerOwnedDefinitionProp)

// patchDefinitionProps applies an operator's prop edit to a definition. One
// that deletes the restore marker is first tried on a copy, and goes through
// only once the restore the marker drives is finished; see
// store.RestoreMarkerClearRefusal. The check reads the store, which a patch
// closure must not, so it runs before the patch.
func patchDefinitionProps(
	ctx context.Context, st store.Store, ident []string, mutate func(*apiv1.ResourceDefinition) error,
) error {
	current, err := st.ResourceDefinitions().GetUncached(ctx, ident[0])
	if err == nil && current.Props[store.RestoreFromSnapshotProp] != "" {
		trial := current
		trial.Props = maps.Clone(current.Props)

		if mutate(&trial) == nil && trial.Props[store.RestoreFromSnapshotProp] == "" {
			refusal := store.RestoreMarkerClearRefusal(ctx, st, ident[0])
			if refusal != nil {
				return fmt.Errorf("delete %s of %s: %w", store.RestoreFromSnapshotProp, ident[0], refusal)
			}
		}
	}

	return st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, ident[0], mutate) //nolint:wrapcheck // the accessor wraps with the object
}

// errServerOwnedProp refuses an operator's edit of a prop blockstor sets on a
// definition itself.
var errServerOwnedProp = errors.New("blockstor sets this property itself")

// errUnwhitelistedProp refuses a DrbdOptions property LINSTOR's whitelist
// does not allow on the object, or a value its rule refuses. Stored, it is
// rendered into the .res, and drbdadm refuses the whole file on every node;
// REST refuses the same write.
var errUnwhitelistedProp = errors.New("refusing a property LINSTOR does not allow here")

// errPlaintextPassphraseProp refuses a set-property that would store the
// LUKS master passphrase in a property. A property is kept in plaintext on
// its CR and blockstor never reads the passphrase from one; REST refuses the
// same write. Deleting such a property stays allowed.
var errPlaintextPassphraseProp = errors.New("refusing to store the LUKS master passphrase in a property, " +
	"which is kept in plaintext on its resource; run `encryption create-passphrase`, which keeps it in a Secret")

// refuseServerOwnedDefinitionProp is the named-key guard for rdProps. A
// delete of the rollback mark goes through; see
// store.ServerOwnedPropEditByOperator.
func refuseServerOwnedDefinitionProp(key string, deleting bool) error {
	// The value is not judged, only that one is set; an empty override is
	// read as a delete, so a set is spelled with a value.
	var overrides map[string]string
	if !deleting {
		overrides = map[string]string{key: aSetValue}
	}

	if store.ServerOwnedPropEditByOperator(overrides, []string{key}, nil) != "" {
		return fmt.Errorf("%w: %s records what blockstor did to this definition and is read back "+
			"to decide what to do next", errServerOwnedProp, key)
	}

	return nil
}

// nodeProps accesses a node's property bag.
//
//nolint:gochecknoglobals,dupl // static accessor table; the parallel shape is the point
var nodeProps = objectProps("node", 1,
	func(ctx context.Context, st store.Store, ident []string) (apiv1.Node, error) {
		return st.Nodes().Get(ctx, ident[0])
	},
	func(node *apiv1.Node) *map[string]string { return &node.Props },
	func(ctx context.Context, st store.Store, ident []string, mutate func(*apiv1.Node) error) error {
		return st.Nodes().PatchNodeSpec(ctx, ident[0], mutate)
	},
)

// controllerProps accesses the cluster-wide property bag.
//
//nolint:gochecknoglobals // static accessor table
var controllerProps = propertyAccessor{
	args: 0,
	get: func(ctx context.Context, st store.Store, _ []string) (map[string]string, error) {
		props, err := st.ControllerProps().Get(ctx)
		if err != nil {
			return nil, fmt.Errorf("get controller properties: %w", err)
		}

		return props, nil
	},
	edit: func(ctx context.Context, st store.Store, _ []string, change func(map[string]string) error) error {
		err := st.ControllerProps().PatchProps(ctx, change)
		if err != nil {
			return fmt.Errorf("set controller properties: %w", err)
		}

		return nil
	},
}

// resolvePeerSlots records on a definition about to be created the peer
// slots its replicas get: `--peer-slots`, else the group's, else
// PeerSlotsNewResource, else 7, as LINSTOR resolves them
// (store.ResolvePeerSlots).
func resolvePeerSlots(ctx context.Context, run *runContext, def *apiv1.ResourceDefinition) error {
	var requested int32

	if raw := run.Flags.Values["peer-slots"]; raw != "" {
		n, err := strconv.ParseInt(raw, 10, 32)
		if err != nil {
			return fmt.Errorf("%w: --peer-slots %q is not a number", command.ErrUsage, raw)
		}

		requested = int32(n)

		err = drbd.ValidatePeerSlots(n)
		if err != nil {
			return fmt.Errorf("%w: %w", command.ErrUsage, err)
		}
	}

	err := store.ResolvePeerSlots(ctx, run.Store, def, requested)
	if err != nil {
		return fmt.Errorf("peer slots of %s: %w", def.Name, err)
	}

	return nil
}

// resourceDefinitionCreate implements `resource-definition create`.
func resourceDefinitionCreate(ctx context.Context, run *runContext) error {
	if len(run.Flags.Positionals) < 1 {
		return fmt.Errorf("%w: create needs a resource-definition name", command.ErrUsage)
	}

	def := &apiv1.ResourceDefinition{
		Name:              run.Flags.Positionals[0],
		ResourceGroupName: run.Flags.Values["resource-group"],
	}

	if layers := run.Flags.Values["layer-list"]; layers != "" {
		parsed, err := parseLayerList(layers)
		if err != nil {
			return err
		}

		luksErr := checkLUKSPrerequisite(ctx, run, parsed)
		if luksErr != nil {
			return luksErr
		}

		def.LayerStack = parsed
	}

	err := resolvePeerSlots(ctx, run, def)
	if err != nil {
		return err
	}

	err = store.SeedPeerAuthentication(ctx, run.Store, def, "")
	if err != nil {
		return fmt.Errorf("peer authentication of %s: %w", def.Name, err)
	}

	err = run.Store.ResourceDefinitions().Create(ctx, def)
	if err != nil {
		return fmt.Errorf("create resource definition %s: %w", def.Name, err)
	}

	return nil
}

// resourceDefinitionDelete implements `resource-definition delete`.
//
// Deleting something that is already gone SUCCEEDS: the upstream
// behaviour this repo pins is idempotent, and teardown paths rely on
// it — failing there would break cleanup runs that are otherwise fine.
func resourceDefinitionDelete(ctx context.Context, run *runContext) error {
	if len(run.Flags.Positionals) < 1 {
		return fmt.Errorf("%w: delete needs a resource-definition name", command.ErrUsage)
	}

	name := run.Flags.Positionals[0]

	// Snapshots first, and before anything is torn down. Once the cascade
	// has stamped every replica, a refusal here would leave the cluster
	// half-dismantled — children gone, parent kept, snapshots pointing at
	// neither — and no retry reconciles that.
	snaps, err := run.Store.Snapshots().ListByDefinition(ctx, name)
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("list snapshots of %s: %w", name, err)
	}

	if len(snaps) > 0 {
		// A snapshot a clone took for itself outlives the clone when its
		// reap was skipped, failed or kept it for a restore; nothing else
		// names it now.
		left, leftErr := store.CloneSnapshotsLeftBehind(ctx, run.Store, snaps)
		if leftErr != nil {
			_, _ = fmt.Fprintf(run.Err, "warning: could not tell which snapshots clones left behind: %v\n", leftErr)
		} else if !left.Empty() {
			cause, correction := left.Explain(name)

			return fmt.Errorf("%w: %s has %d snapshot(s): %s; %s",
				errDefinitionHasSnapshots, name, len(snaps), cause, correction)
		}

		return fmt.Errorf("%w: %s has %d snapshot(s); delete them first",
			errDefinitionHasSnapshots, name, len(snaps))
	}

	// Read before the delete: the definition's own props are the only record
	// of the internal snapshot a clone took on its source.
	clonedFrom, err := store.OwnedCloneSnapshot(ctx, run.Store, name)
	if err != nil {
		return fmt.Errorf("delete resource definition %s: %w", name, err)
	}

	// Then the replicas. Dropping the definition alone leaves them with no
	// parent to stamp a deletion on, so the satellite finalizer never runs
	// and the DRBD minor, port and peer entries stay live on every node.
	err = store.MarkDefinitionDeleting(ctx, run.Store, name)
	if err != nil {
		return fmt.Errorf("delete resource definition %s: %w", name, err)
	}

	err = store.CascadeDeleteResources(ctx, run.Store, name)
	if err != nil {
		return fmt.Errorf("delete replicas of %s: %w", name, err)
	}

	// docs/shared-lun.md D12: the definition's deletion removes its
	// shared volumes.
	err = store.DeleteSharedVolumes(ctx, run.Store, name, -1)
	if err != nil {
		return fmt.Errorf("delete resource definition %s: %w", name, err)
	}

	err = run.Store.ResourceDefinitions().Delete(ctx, name)
	if err != nil && !isNotFound(err) {
		return fmt.Errorf("delete resource definition %s: %w", name, err)
	}

	// The internal snapshot the clone took on its source goes with it, the
	// way the REST door reaps it, or the source could never be deleted again.
	// Not fatal: the definition is gone, and a kept snapshot is named by the
	// refusal a later delete of the source meets.
	reapErr := store.ReapClonedSnapshot(ctx, run.Store, clonedFrom)
	if reapErr != nil {
		_, _ = fmt.Fprintf(run.Err, "warning: internal clone snapshot kept: %v\n", reapErr)
	}

	return nil
}

// errDefinitionHasSnapshots refuses a definition delete while snapshots of it
// remain, matching what the REST door answers on the same input.
var errDefinitionHasSnapshots = errors.New("resource definition still has snapshots")

// controllerVersion implements `controller version`.
func controllerVersion(_ context.Context, run *runContext) error {
	_, err := fmt.Fprintf(run.Out, "blockstor %s\n", Version)
	if err != nil {
		return fmt.Errorf("write version: %w", err)
	}

	return nil
}

// Version is stamped at build time; the default keeps a dev build
// honest about what it is.
//
//nolint:gochecknoglobals // set via -ldflags
var Version = "dev"

// isNotFound recognises both the Kubernetes NotFound and the store's
// own sentinel, so idempotent deletes work against either backend.
func isNotFound(err error) bool {
	return apierrors.IsNotFound(err) || errors.Is(err, store.ErrNotFound)
}

// isAlreadyExists is the create-side counterpart, across both
// backends.
func isAlreadyExists(err error) bool {
	return apierrors.IsAlreadyExists(err) || errors.Is(err, store.ErrAlreadyExists)
}

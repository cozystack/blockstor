// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"context"
	"errors"
	"net/http"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

const disappearingSpawnRG = "spawn-group"

type spawnDuringGroupDelete struct {
	store.Store
}

func (s spawnDuringGroupDelete) ResourceGroups() store.ResourceGroupStore {
	return spawnCachedGroup{s.Store.ResourceGroups()}
}

func (s spawnDuringGroupDelete) ResourceDefinitions() store.ResourceDefinitionStore {
	return spawnAfterGroupDelete{s.Store.ResourceDefinitions(), s.Store.ResourceGroups()}
}

type spawnCachedGroup struct{ store.ResourceGroupStore }

func (s spawnCachedGroup) Get(_ context.Context, name string) (apiv1.ResourceGroup, error) {
	return apiv1.ResourceGroup{Name: name}, nil
}

type spawnAfterGroupDelete struct {
	store.ResourceDefinitionStore

	groups store.ResourceGroupStore
}

func (s spawnAfterGroupDelete) Create(ctx context.Context, rd *apiv1.ResourceDefinition) error {
	if err := s.groups.Delete(ctx, rd.ResourceGroupName); err != nil {
		return err //nolint:wrapcheck // preserve the injected store error
	}

	return s.ResourceDefinitionStore.Create(ctx, rd) //nolint:wrapcheck // pass-through test double
}

func TestSpawnDoesNotLeaveDefinitionAfterParentGroupDisappears(t *testing.T) {
	st := store.NewInMemory()

	if err := st.ResourceGroups().Create(t.Context(), &apiv1.ResourceGroup{Name: disappearingSpawnRG}); err != nil {
		t.Fatalf("seed group: %v", err)
	}

	base, stop := startServerWithStore(t, spawnDuringGroupDelete{st})
	defer stop()

	resp := httpPost(t, base+"/v1/resource-groups/"+disappearingSpawnRG+"/spawn",
		[]byte(`{"resource_definition_name":"spawned","volume_sizes":[65536],"definitions_only":true}`))
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("spawn status = %d, want 404", resp.StatusCode)
	}

	if _, err := st.ResourceDefinitions().Get(t.Context(), "spawned"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("spawned definition remains, get error = %v", err)
	}
}

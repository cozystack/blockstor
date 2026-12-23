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

package k8s

import (
	"context"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// SharedRestores implements store.SharedStore.
func (s *Store) SharedRestores() store.SharedRestoreStore {
	return &sharedRestores{c: s.c, apiReader: s.apiReader}
}

type sharedRestores struct {
	c         ctrlclient.Client
	apiReader ctrlclient.Reader
}

// GetDirect implements store.SharedRestoreStore.
func (s *sharedRestores) GetDirect(ctx context.Context, definition string) (store.SharedRestoreState, error) {
	var rd crdv1alpha1.ResourceDefinition

	err := direct(s.c, s.apiReader).Get(ctx, ctrlclient.ObjectKey{Name: naming.Key(definition)}, &rd)
	if err != nil {
		return store.SharedRestoreState{}, sharedErr(err, "resource definition", definition)
	}

	state := store.SharedRestoreState{Generation: rd.Generation}

	cond := apimeta.FindStatusCondition(rd.Status.Conditions, crdv1alpha1.ResourceDefinitionConditionSharedVolumesRestored)
	if cond != nil {
		state.ObservedGeneration, state.Status = cond.ObservedGeneration, string(cond.Status)
		state.Reason, state.Message = cond.Reason, cond.Message
	}

	return state, nil
}

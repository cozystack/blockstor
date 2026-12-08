// SPDX-License-Identifier: Apache-2.0

package layer

import (
	"context"

	"github.com/cozystack/blockstor/pkg/store"
)

// RebackAbove runs the result's rebacking of O for m.
func RebackAbove(ctx context.Context, shared store.SharedStore, m *Merge) error {
	return rebackAbove(ctx, shared, m)
}

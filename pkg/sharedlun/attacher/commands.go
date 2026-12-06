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

package attacher

import (
	"context"
	"time"

	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// commandTimeout bounds a command that changes this node's mappings. Its
// cancel is a SIGKILL, which can leave a device suspended under its
// consumer, so such a command is not cancelled with its pass: it runs to
// this bound of its own.
const commandTimeout = 5 * time.Minute

// formatTimeout bounds the mkfs of a first activation: mkfs discards the
// whole device by default, which on a large LV of a SAN takes long, and a
// mkfs killed midway can leave a superblock the probe no longer reads as
// empty.
const formatTimeout = time.Hour

// detached is ctx without its cancel and deadline, bounded by bound
// instead: the pass's deadline does not kill a command that changes a
// device.
func detached(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), bound)
}

// lvm is a.LVM with the commands that change this node's mappings
// detached from the pass's deadline; reads keep it.
func (a *Attacher) lvm() vg.LVM {
	return detachedLVM{LVM: a.LVM}
}

// detachedLVM runs the commands of vg.Activator on a detached context.
type detachedLVM struct {
	vg.LVM
}

func (d detachedLVM) LVActivate(ctx context.Context, vgName string, devs []string, name string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.LVActivate(ctx, vgName, devs, name) //nolint:wrapcheck // a pass-through
}

func (d detachedLVM) LVActivateReadOnly(ctx context.Context, vgName string, devs []string, name string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.LVActivateReadOnly(ctx, vgName, devs, name) //nolint:wrapcheck // a pass-through
}

func (d detachedLVM) LVDeactivate(ctx context.Context, vgName string, devs []string, name string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.LVDeactivate(ctx, vgName, devs, name) //nolint:wrapcheck // a pass-through
}

func (d detachedLVM) LVRefresh(ctx context.Context, vgName string, devs []string, name string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.LVRefresh(ctx, vgName, devs, name) //nolint:wrapcheck // a pass-through
}

func (d detachedLVM) LVKill(ctx context.Context, vgName string, devs []string, name string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.LVKill(ctx, vgName, devs, name) //nolint:wrapcheck // a pass-through
}

func (d detachedLVM) Wipe(ctx context.Context, device string) error {
	ctx, cancel := detached(ctx, commandTimeout)
	defer cancel()

	return d.LVM.Wipe(ctx, device) //nolint:wrapcheck // a pass-through
}

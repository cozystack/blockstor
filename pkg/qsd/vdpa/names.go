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

package vdpa

// MaxNameLen is the longest VDUSE device name. The kernel's uapi gives
// the name as char name[VDUSE_NAME_MAX] with VDUSE_NAME_MAX 256
// (include/uapi/linux/vduse.h, struct vduse_dev_config), and
// VDUSE_CREATE_DEV and VDUSE_DESTROY_DEV terminate it at index 255
// (drivers/vdpa/vdpa_user/vduse_dev.c). The same name is the vDPA
// device's name and a file name under /dev/vduse.
const MaxNameLen = 255

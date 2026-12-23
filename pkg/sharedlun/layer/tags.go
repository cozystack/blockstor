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

package layer

import (
	"slices"
	"strconv"
	"strings"

	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// The tags of S4, in the prefix form of phase 2's tags (S26): what a
// rebuild of the API from the LUN needs to find a layer, its parent and
// a volume's top.
const (
	// TagSpacePrefix is followed by the shared space's id.
	TagSpacePrefix = "blockstor_space:"
	// TagLayerPrefix is followed by a frozen layer's id.
	TagLayerPrefix = "blockstor_layer:"
	// TagTopPrefix is followed by the id of a volume's top.
	TagTopPrefix = "blockstor_top:"
	// TagParentPrefix is followed by the id of the layer below.
	TagParentPrefix = "blockstor_parent:"
)

// TopTags are the tags of a volume's top: phase 2's volume tags, and the
// top's id, space and parent.
func TopTags(spaceID, definition string, volumeNumber int32, topID, parentID string) []string {
	tags := []string{
		vg.TagDefinitionPrefix + definition,
		vg.TagVolumePrefix + strconv.Itoa(int(volumeNumber)),
		vg.TagQcow2,
		TagSpacePrefix + spaceID,
		TagTopPrefix + topID,
	}

	if parentID != "" {
		tags = append(tags, TagParentPrefix+parentID)
	}

	return tags
}

// FrozenTags are the tags of a frozen layer.
func FrozenTags(spaceID, id, parentID string) []string {
	tags := []string{vg.TagQcow2, TagSpacePrefix + spaceID, TagLayerPrefix + id}
	if parentID != "" {
		tags = append(tags, TagParentPrefix+parentID)
	}

	return tags
}

// FreezeTags is the tag change that turns a top's LV into the layer id's:
// the volume tags go, the layer tags come, in the metadata write that sets
// the permission (S4, S5). A top older than this phase has no top tag;
// its volume tags go all the same.
func FreezeTags(current []string, spaceID, id, parentID string) ([]string, []string) {
	want := FrozenTags(spaceID, id, parentID)

	var add, del []string

	for _, tag := range current {
		if !slices.Contains(want, tag) && volumeTag(tag) {
			del = append(del, tag)
		}
	}

	for _, tag := range want {
		if !slices.Contains(current, tag) {
			add = append(add, tag)
		}
	}

	return add, del
}

// volumeTag: a tag that says the LV is some volume's top, or names a
// layer or parent other than the one being set.
func volumeTag(tag string) bool {
	for _, prefix := range []string{
		vg.TagDefinitionPrefix, vg.TagVolumePrefix, TagTopPrefix, TagLayerPrefix, TagParentPrefix, vg.TagCreating,
	} {
		if strings.HasPrefix(tag, prefix) {
			return true
		}
	}

	return false
}

// IDOf returns the layer id an LV's tags name, as a layer or as a top.
func IDOf(tags []string) (string, bool) {
	for _, tag := range tags {
		if id, ok := strings.CutPrefix(tag, TagLayerPrefix); ok {
			return id, true
		}

		if id, ok := strings.CutPrefix(tag, TagTopPrefix); ok {
			return id, true
		}
	}

	return "", false
}

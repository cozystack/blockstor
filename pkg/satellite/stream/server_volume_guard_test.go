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

package stream

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestHandleSnapshotRejectsUnsupportedVolume proves the stream endpoint
// does not silently serve volume 0 for a non-zero volume request. Provider
// snapshot identities are volume-0 only until multi-volume shipping exists.
func TestHandleSnapshotRejectsUnsupportedVolume(t *testing.T) {
	cases := []struct {
		name string
		vol  string
		want int
	}{
		{name: "non-zero volume", vol: "1", want: http.StatusNotImplemented},
		{name: "negative volume", vol: "-1", want: http.StatusBadRequest},
		{name: "non-numeric volume", vol: "x", want: http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The guard must answer before any provider lookup.
			s := NewServer(nil)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/snapshot/rd/snap/"+tc.vol, nil)
			req.SetPathValue("rd", "rd")
			req.SetPathValue("snap", "snap")
			req.SetPathValue("vol", tc.vol)

			w := httptest.NewRecorder()
			s.handleSnapshot(w, req)

			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d", w.Code, tc.want)
			}
		})
	}
}

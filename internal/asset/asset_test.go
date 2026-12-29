// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package asset_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/siderolabs/image-factory/internal/asset"
)

func TestRedactImagerOutput(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "profile ready",
			input:    "profile ready:\ncustomization:\n  extraKernelArgs:\n    - edge.jointoken=secret",
			expected: "profile ready: [redacted]",
		},
		{
			name:     "kernel command line",
			input:    "kernel command line: talos.platform=openstack edge.jointoken=secret",
			expected: "kernel command line: [redacted]",
		},
		{
			name:     "schematic tarball path",
			input:    "rebuilding initramfs with system extensions...\n    extracting /tmp/image-factory123/schematics/1901a5b99da1f64922c0c0cb354ac9fb9e17f531321f1b8d6d8cfce03461e284-true.tar...",
			expected: "rebuilding initramfs with system extensions...\n    extracting /tmp/image-factory123/schematics/[redacted]-true.tar...",
		},
		{
			name:     "schematic extension version",
			input:    "rebuilding initramfs with system extensions...\n    schematic               1901a5b99da1f64922c0c0cb354ac9fb9e17f531321f1b8d6d8cfce03461e284   Image Factory",
			expected: "rebuilding initramfs with system extensions...\n    schematic               [redacted]   Image Factory",
		},
		{
			name:     "unrelated line",
			input:    "building UKI...",
			expected: "building UKI...",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, test.expected, asset.RedactImagerOutput(test.input))
		})
	}
}

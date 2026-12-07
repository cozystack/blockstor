// SPDX-License-Identifier: Apache-2.0

package lvm

// FilterIn is filterIn for the tests of package lvm_test.
func FilterIn(sysBlockDir, sysRoot, mapperDir string) string {
	return filterIn(sysBlockDir, sysRoot, mapperDir)
}

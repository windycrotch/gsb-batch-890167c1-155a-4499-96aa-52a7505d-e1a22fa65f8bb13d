//go:build !race

/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

// raceEnabled reports whether the test binary was built with the race
// detector. Timing assertions are skipped in that case because the race
// runtime significantly slows down every request.
const raceEnabled = false

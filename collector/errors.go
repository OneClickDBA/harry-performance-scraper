// Copyright (c) 2024, 2026, Oracle and/or its affiliates.
// Licensed under the Universal Permissive License v 1.0 as shown at https://oss.oracle.com/licenses/upl.

package collector

import "errors"

// errZeroResult reports that a metric query completed but returned no rows.
// It is a sentinel so that errors.Is keeps matching once the error has been
// wrapped or joined with other scrape errors.
var errZeroResult = errors.New("no metrics found while parsing, query returned no rows")

func newZeroResultError() error {
	return errZeroResult
}

// shouldLogScrapeError returns false if the error is a zero result error and zero result errors are ignored.
func shouldLogScrapeError(err error, isIgnoreZeroResult bool) bool {
	return !isIgnoreZeroResult || !errors.Is(err, errZeroResult)
}

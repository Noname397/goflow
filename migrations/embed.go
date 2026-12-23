// Package migrations embeds the SQL schema files so the binary can apply them
// at startup without reading the file system.
package migrations

import "embed"

// FS holds every *.sql file in this directory. Files are applied in name order,
// so prefix new ones with the next number (002_..., 003_...).
//
//go:embed *.sql
var FS embed.FS

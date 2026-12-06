package migrations

import "embed"

// Files embeds incremental SQL migrations in lexical order.
//
//go:embed *.sql
var Files embed.FS

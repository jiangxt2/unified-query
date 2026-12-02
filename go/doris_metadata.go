package unifiedquery

import "context"

// DorisCatalogMetadata is a native catalog's name and Doris catalog type.
type DorisCatalogMetadata struct {
	Name        string `json:"name"`
	CatalogType string `json:"catalogType"`
}

// DorisTableReference identifies a visible table or view and its quoted SQL name.
type DorisTableReference struct {
	Catalog       string `json:"catalog"`
	Database      string `json:"database"`
	Name          string `json:"name"`
	QualifiedName string `json:"qualifiedName"`
}

// DorisTableLookupOptions limits an exact lookup to an optional database.
// An empty database searches visible databases and zero MaxResults is unlimited.
type DorisTableLookupOptions struct {
	Database   string
	MaxResults int
}

// DorisTableLookup contains the visible matches and whether a limit omitted a match.
type DorisTableLookup struct {
	Matches   []DorisTableReference `json:"matches"`
	Truncated bool                  `json:"truncated"`
}

type dorisMetadataProvider interface {
	ListDorisCatalogs(context.Context) ([]DorisCatalogMetadata, error)
	ListDorisDatabases(context.Context, string) ([]SchemaMetadata, error)
	ListDorisTables(context.Context, string, string) ([]DorisTableReference, error)
	FindDorisTables(context.Context, string, string, DorisTableLookupOptions) (DorisTableLookup, error)
}

// ListDorisCatalogs lists native catalogs visible to a DIRECT_ONLY Doris resolver.
func (r *MetadataResolver) ListDorisCatalogs(ctx context.Context) (MetadataResult[[]DorisCatalogMetadata], error) {
	return executeDorisMetadata(r, func(p dorisMetadataProvider) ([]DorisCatalogMetadata, error) {
		return p.ListDorisCatalogs(ctx)
	})
}

// ListDorisDatabases lists the visible databases in one native Doris catalog.
func (r *MetadataResolver) ListDorisDatabases(ctx context.Context, catalog string) (MetadataResult[[]SchemaMetadata], error) {
	return executeDorisMetadata(r, func(p dorisMetadataProvider) ([]SchemaMetadata, error) {
		return p.ListDorisDatabases(ctx, catalog)
	})
}

// ListDorisTables lists the visible table references in a native catalog and database.
func (r *MetadataResolver) ListDorisTables(ctx context.Context, catalog, database string) (MetadataResult[[]DorisTableReference], error) {
	return executeDorisMetadata(r, func(p dorisMetadataProvider) ([]DorisTableReference, error) {
		return p.ListDorisTables(ctx, catalog, database)
	})
}

// FindDorisTables looks up an exact table name in one native catalog.
func (r *MetadataResolver) FindDorisTables(
	ctx context.Context, catalog, table string, options ...DorisTableLookupOptions,
) (MetadataResult[DorisTableLookup], error) {
	var lookup DorisTableLookupOptions
	switch len(options) {
	case 0:
	case 1:
		lookup = options[0]
	default:
		return MetadataResult[DorisTableLookup]{}, &MetadataError{
			Class: MetadataInvalidRequest, Msg: "FindDorisTables accepts at most one options value",
		}
	}
	return executeDorisMetadata(r, func(p dorisMetadataProvider) (DorisTableLookup, error) {
		return p.FindDorisTables(ctx, catalog, table, lookup)
	})
}

func executeDorisMetadata[T any](r *MetadataResolver, call func(dorisMetadataProvider) (T, error)) (MetadataResult[T], error) {
	provider, ok := r.direct.(dorisMetadataProvider)
	if r.config.Mode != DirectOnly || !ok || MetadataEngine(r.direct.Engine()).Canonical() != EngineDoris {
		return MetadataResult[T]{}, &MetadataError{
			Class: MetadataUnavailable, Msg: "native Doris metadata requires a DIRECT_ONLY Doris resolver",
		}
	}
	return executeMetadata(r.direct, "", false, "", func(_ MetadataProvider, _ string) (T, error) {
		return call(provider)
	})
}

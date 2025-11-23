package rocksdb

// ColumnFamilyHandle references a logical key domain inside a DB. Initial
// scaffolding only contains the default column family but the handle ensures
// compatibility with future APIs.
type ColumnFamilyHandle struct {
	name string
}

// Name returns the column family name.
func (cf ColumnFamilyHandle) Name() string {
	return cf.name
}

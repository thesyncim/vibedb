package ext

func init() {
	Register(&Extension{
		Name:        "plpgsql",
		Version:     "1.0",
		Comment:     "PL/pgSQL procedural language",
		Schema:      "pg_catalog",
		Relocatable: false,
	})
	Register(&Extension{
		Name:        "btree_gist",
		Version:     "1.7",
		Comment:     "support for indexing common datatypes in GiST",
		Schema:      "public",
		Relocatable: true,
	})
}

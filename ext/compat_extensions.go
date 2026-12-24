package ext

func registerCompatExtensions() {
	mustRegisterBuiltin(&Extension{
		Name:        "plpgsql",
		Version:     "1.0",
		Comment:     "PL/pgSQL procedural language",
		Schema:      "pg_catalog",
		Relocatable: false,
	})
	mustRegisterBuiltin(&Extension{
		Name:        "btree_gist",
		Version:     "1.7",
		Comment:     "support for indexing common datatypes in GiST",
		Schema:      "public",
		Relocatable: true,
	})
}

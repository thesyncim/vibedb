package ext

func registerCompatExtensions() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "plpgsql",
		Version:     "1.0",
		Comment:     "PL/pgSQL procedural language",
		Schema:      "pg_catalog",
		Relocatable: false,
	})
	defaultRegistry.MustRegister(&Extension{
		Name:        "btree_gist",
		Version:     "1.7",
		Comment:     "support for indexing common datatypes in GiST",
		Schema:      "public",
		Relocatable: true,
	})
}

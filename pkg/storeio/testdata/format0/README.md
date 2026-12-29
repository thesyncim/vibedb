# Read a Format 0 golden image

[Documentation](../../../../docs/README.md) · [On-disk format](../../../../docs/format.md)

These files preserve the exact bytes that the development codecs must
produce. A matching encoder and decoder can both drift in the same way.
The golden tests catch that drift, including changes to reserved space
and checksum coverage. These are isolated test records. Never use them
as database backups or migration inputs.

## Sparse `.hex` grammar

Start with the first line after the comments. Allocate `size` bytes using
the decimal count on that line and initialize every byte to zero.
Each remaining line gives a hexadecimal byte offset and a hexadecimal
byte string. Place the decoded bytes at that offset. Runs may not overlap.

For example, this image expands to `00 00 ab cd 00 00 00 ff`.

```text
size 8
00000002 abcd
00000007 ff
```

## Inventory

| Fixture | Bytes | Boundary to inspect |
| --- | ---: | --- |
| [empty_inline_superblock.hex](empty_inline_superblock.hex) | 4,096 | Generation 7 with an empty store and no capacity seal |
| [sealed_inline_superblock.hex](sealed_inline_superblock.hex) | 4,096 | Same state with physical capacity sealed at 1 GiB |
| [mutable_prefix_4k.hex](mutable_prefix_4k.hex) | 16,384 | Roots at generations 7 and 8 followed by two empty undo slots |
| [posting_page.hex](posting_page.hex) | 4,096 | Common page header and posting segment |
| [materialization_max_patches.hex](materialization_max_patches.hex) | 4,096 | Seven patches for an 8 KiB target |
| [materialization_max_targets.hex](materialization_max_targets.hex) | 4,096 | Six targets with one 512-byte patch each |

## Regenerate and validate

First identify which field changed and why. From the repository root,
set the selector to the fixture's filename without `.hex`. The test
prints a candidate. It leaves the tracked file untouched.

```sh
STOREIO_FORMAT0_GOLDEN=posting_page go test ./internal/storeio -run '^TestFormat0PrintGolden$' -count=1 -v
```

The candidate is a complete sparse image on standard output, starting:

```text
# storeio development format 0; unspecified bytes are zero
size 4096
00000000 534a504147453030000040000200000000100000630000000700000000000000
```

Compare the changed offsets with the codec and the format guide. For an
intentional layout change, update the guide and copy only the sparse
image from the output. Check both the fixed records and their consumers.

```sh
go test ./internal/storeio -run '^TestFormat0' -count=1
go test ./internal/storeio -count=1
```

## Source map

[Fixture builders and assertions](../../format0_golden_test.go) ·
[Page envelope](../../page.go) · [State root](../../state_root.go) ·
[Root slot](../../inline_superblock.go) · [File prefix](../../mutable_file_layout.go)
· Undo records (`materialization_journal.go`, retired) · [Posting page](../../posting_page.go)

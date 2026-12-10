# agoraeus-derive

Procedural macro crate for `agoraeus-schema`.

It implements `#[derive(Schema)]`, including inherited schemas through
`#[agoraeus(extends = Parent)]`, the `#[agoraeus(parent)]` field, wire-name overrides,
and collection element types. It is normally used through `agoraeus-schema`.

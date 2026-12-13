use std::fmt::Write;

use anyhow::{Context, Result, anyhow};
use specta::Types;
use specta::datatype::{DataType, Field, Fields, NamedDataType, NamedReference, NamedReferenceType, Reference};

use crate::overseer::catalog::{Catalog, SpaceKind, TypeSlot};
use crate::overseer::codec::PrefixLayout;

// The attribute keys specta's derive writes, which it no longer names itself
const SERDE_CONTAINER_RENAME_SERIALIZE: &str = "serde:container:rename_serialize";
const TYPE_OVERRIDE_MARKER: &str = "specta:type_override";

/// The JSON subset the schema is written in, which is also valid TypeScript. Objects keep their
/// insertion order and everything is sorted before it's built, so the output only changes when the
/// schema does.
enum Json {
    Null,
    Bool(bool),
    Number(u64),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(&'static str, Json)>),
}

impl Json {
    fn string(value: impl Into<String>) -> Self {
        Self::String(value.into())
    }

    fn optional(value: Option<impl Into<String>>) -> Self {
        value.map_or(Self::Null, Self::string)
    }

    /// Doc comments as the same text whichever line endings the source was checked out with.
    fn docs(docs: &str) -> Self {
        Self::String(docs.replace("\r\n", "\n"))
    }

    fn render(&self, out: &mut String, indent: usize) {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(value) => {
                let _ = write!(out, "{value}");
            }
            Self::Number(value) => {
                let _ = write!(out, "{value}");
            }
            Self::String(value) => quote(out, value),
            Self::Array(items) => render_entries(out, indent, ['[', ']'], items.iter().map(|item| (None, item))),
            Self::Object(fields) => {
                render_entries(out, indent, ['{', '}'], fields.iter().map(|(key, value)| (Some(*key), value)))
            }
        }
    }
}

/// Writes an array or object one entry per line, or as `[]` or `{}` when it's empty.
fn render_entries<'a>(
    out: &mut String,
    indent: usize,
    [open, close]: [char; 2],
    entries: impl Iterator<Item = (Option<&'a str>, &'a Json)>,
) {
    out.push(open);
    let mut empty = true;
    for (key, value) in entries {
        out.push_str(if empty {
            "\n"
        } else {
            ",\n"
        });
        empty = false;
        pad(out, indent + 1);
        if let Some(key) = key {
            quote(out, key);
            out.push_str(": ");
        }
        value.render(out, indent + 1);
    }
    if !empty {
        out.push('\n');
        pad(out, indent);
    }
    out.push(close);
}

fn pad(out: &mut String, indent: usize) {
    out.extend(std::iter::repeat_n("  ", indent));
}

fn quote(out: &mut String, value: &str) {
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            // Line and paragraph separators end a line in older JavaScript parsers
            c if c.is_control() || c == '\u{2028}' || c == '\u{2029}' => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// The name a named type goes by in the schema: its `#[serde(rename = "...")]`, which is how two
/// stored types with the same Rust name are told apart, or else its Rust name. The rename changes
/// nothing on disk, since zerompk ignores serde's attributes.
fn schema_name(named: &NamedDataType) -> &str {
    let attributes = match &named.ty {
        Some(DataType::Struct(data)) => Some(&data.attributes),
        Some(DataType::Enum(data)) => Some(&data.attributes),
        _ => None,
    };
    attributes
        .and_then(|attributes| attributes.get_as::<String>(SERDE_CONTAINER_RENAME_SERIALIZE))
        .map_or(&named.name, String::as_str)
}

/// How zerompk lays out a struct or enum variant's fields in map mode. A struct is its payload, and
/// a variant is its name as a string when it's a unit, or else `{ name: payload }`.
fn shape(fields: &Fields, named: &'static str) -> &'static str {
    match fields {
        // A struct is nil, a variant just its name
        Fields::Unit => "unit",
        // The one field's value, with no wrapper
        Fields::Unnamed(unnamed) if unnamed.fields.len() == 1 => "newtype",
        // An array of the fields
        Fields::Unnamed(_) => "tuple",
        // A map from field names
        Fields::Named(_) => named,
    }
}

/// Describes `DataType`s against the collection their named types were registered in. A named type
/// is referenced by its schema name, as a bare string when it has no generics, and written out once
/// under `types`.
struct Describer<'a> {
    types: &'a Types,
}

impl Describer<'_> {
    fn data_type(&self, data_type: &DataType) -> Result<Json> {
        Ok(match data_type {
            DataType::Primitive(primitive) => {
                Json::Object(vec![("kind", Json::string("primitive")), ("type", Json::String(format!("{primitive:?}")))])
            }
            DataType::List(list) => Json::Object(vec![
                ("kind", Json::string("list")),
                ("item", self.data_type(&list.ty)?),
                ("length", list.length.map_or(Json::Null, |length| Json::Number(length as u64))),
                ("unique", Json::Bool(list.unique)),
            ]),
            DataType::Map(map) => Json::Object(vec![
                ("kind", Json::string("map")),
                ("key", self.data_type(map.key_ty())?),
                ("value", self.data_type(map.value_ty())?),
            ]),
            DataType::Struct(data) => Json::Object(vec![
                ("kind", Json::string("struct")),
                ("shape", Json::string(shape(&data.fields, "map"))),
                ("fields", self.fields(&data.fields)?),
            ]),
            DataType::Enum(data) => {
                let variants = data
                    .variants
                    .iter()
                    .map(|(name, variant)| {
                        // zerompk stores every variant, so one specta leaves out couldn't be shown or edited
                        if variant.skip || variant.attributes.contains_key(TYPE_OVERRIDE_MARKER) {
                            return Err(anyhow!(
                                "Variant `{name}` is skipped or retyped for specta only, but zerompk stores it as it is"
                            ));
                        }
                        Ok(Json::Object(vec![
                            ("name", Json::string(name.as_ref())),
                            ("docs", Json::docs(&variant.docs)),
                            ("shape", Json::string(shape(&variant.fields, "struct"))),
                            ("fields", self.fields(&variant.fields)?),
                        ]))
                    })
                    .collect::<Result<_>>()?;
                Json::Object(vec![("kind", Json::string("enum")), ("variants", Json::Array(variants))])
            }
            DataType::Tuple(tuple) => Json::Object(vec![("kind", Json::string("tuple")), ("items", self.list(&tuple.elements)?)]),
            DataType::Nullable(inner) => {
                Json::Object(vec![("kind", Json::string("nullable")), ("inner", self.data_type(inner)?)])
            }
            DataType::Intersection(items) => {
                Json::Object(vec![("kind", Json::string("intersection")), ("items", self.list(items)?)])
            }
            DataType::Generic(generic) => {
                Json::Object(vec![("kind", Json::string("generic")), ("name", Json::string(generic.name().as_ref()))])
            }
            DataType::Reference(Reference::Named(reference)) => self.named(reference)?,
            DataType::Reference(Reference::Opaque(reference)) => {
                Json::Object(vec![("kind", Json::string("opaque")), ("name", Json::string(reference.type_name()))])
            }
        })
    }

    fn list(&self, items: &[DataType]) -> Result<Json> {
        Ok(Json::Array(items.iter().map(|item| self.data_type(item)).collect::<Result<_>>()?))
    }

    fn named(&self, reference: &NamedReference) -> Result<Json> {
        let name = || -> Result<String> {
            let named =
                self.types.get(reference).ok_or_else(|| anyhow!("A stored type refers to a type specta never registered"))?;
            Ok(schema_name(named).to_owned())
        };
        Ok(match &reference.inner {
            NamedReferenceType::Inline {
                dt,
                ..
            } => self.data_type(dt)?,
            NamedReferenceType::Reference {
                generics,
                ..
            } if generics.is_empty() => Json::String(name()?),
            NamedReferenceType::Reference {
                generics,
                ..
            } => {
                let generics = generics
                    .iter()
                    .map(|(generic, data_type)| {
                        Ok(Json::Object(vec![
                            ("name", Json::string(generic.name().as_ref())),
                            ("type", self.data_type(data_type)?),
                        ]))
                    })
                    .collect::<Result<_>>()?;
                Json::Object(vec![
                    ("kind", Json::string("ref")),
                    ("name", Json::String(name()?)),
                    ("generics", Json::Array(generics)),
                ])
            }
            NamedReferenceType::Recursive(_) => {
                Json::Object(vec![("kind", Json::string("recursive")), ("name", Json::String(name()?))])
            }
        })
    }

    /// Each field in order, with its name for a map. Unit fields are none.
    fn fields(&self, fields: &Fields) -> Result<Json> {
        let fields: Vec<(Option<&str>, &Field)> = match fields {
            Fields::Unit => Vec::new(),
            Fields::Unnamed(unnamed) => unnamed.fields.iter().map(|field| (None, field)).collect(),
            Fields::Named(named) => named.fields.iter().map(|(name, field)| (Some(name.as_ref()), field)).collect(),
        };
        Ok(Json::Array(
            fields
                .into_iter()
                .enumerate()
                .map(|(index, (name, field))| self.field(index, name, field))
                .collect::<Result<_>>()?,
        ))
    }

    fn field(&self, index: usize, name: Option<&str>, field: &Field) -> Result<Json> {
        // zerompk stores every field, so one specta leaves out or retypes would break edits
        let ty = match &field.ty {
            Some(ty) if !field.attributes.contains_key(TYPE_OVERRIDE_MARKER) => ty,
            _ => {
                let field = name.map_or_else(|| index.to_string(), str::to_owned);
                return Err(anyhow!("Field `{field}` is skipped or retyped for specta only, but zerompk stores it as it is"));
            }
        };
        let mut entries = Vec::with_capacity(4);
        if let Some(name) = name {
            entries.push(("name", Json::string(name)));
        }
        entries.push(("type", self.data_type(ty)?));
        entries.push(("optional", Json::Bool(field.optional)));
        entries.push(("docs", Json::docs(&field.docs)));
        Ok(Json::Object(entries))
    }
}

/// The key, value, holder and reason a space stores.
struct SpaceTypeRoots {
    key: DataType,
    value: Option<DataType>,
    holder: Option<DataType>,
    reason: Option<DataType>,
}

/// Generates `overseer_schema.ts` without its hash line. The same catalog and policy always give
/// the same bytes, since spaces are sorted by id and named types by name. `targets` holds each
/// space's alias target, by index into the catalog. Sealed spaces are listed without their types,
/// and search and system keyspaces aren't spaces at all, so they're left out.
pub(crate) fn generate(catalog: &Catalog, targets: &[Option<usize>]) -> Result<String> {
    // Every type is defined before anything is described, so each reference finds its name
    let mut types = Types::default();
    let roots: Vec<Option<SpaceTypeRoots>> = catalog
        .spaces
        .iter()
        .map(|entry| {
            let mut define = |slot: TypeSlot| (slot.define)(&mut types);
            let space = &entry.space.types;
            (!entry.policy.sealed).then(|| SpaceTypeRoots {
                key: define(space.key),
                value: space.value.map(&mut define),
                holder: space.holder.map(&mut define),
                reason: space.reason.map(&mut define),
            })
        })
        .collect();

    let describer = Describer {
        types: &types,
    };
    let mut order: Vec<usize> = (0..catalog.spaces.len()).collect();
    order.sort_by(|a, b| catalog.spaces[*a].id.cmp(&catalog.spaces[*b].id));
    let spaces = order
        .into_iter()
        .map(|index| {
            let entry = &catalog.spaces[index];
            let space = describe_space(&describer, catalog, index, roots[index].as_ref(), targets[index])
                .with_context(|| format!("Overseer can't describe space '{}'", entry.id))?;
            Ok((entry.id.to_string(), space))
        })
        .collect::<Result<Vec<_>>>()?;
    let named = named_types(&describer)?;

    let mut out = String::from("export const types = ");
    render_entries(&mut out, 0, ['{', '}'], named.iter().map(|(name, json)| (Some(name.as_str()), json)));
    out.push_str(" as const;\n\nexport const spaces = ");
    render_entries(&mut out, 0, ['{', '}'], spaces.iter().map(|(id, json)| (Some(id.as_str()), json)));
    out.push_str(" as const;\n");
    Ok(out)
}

fn describe_space(
    describer: &Describer<'_>,
    catalog: &Catalog,
    index: usize,
    roots: Option<&SpaceTypeRoots>,
    target: Option<usize>,
) -> Result<Json> {
    let entry = &catalog.spaces[index];
    let mut fields = vec![("kind", Json::string(entry.space.kind.name()))];
    let Some(roots) = roots else {
        fields.push(("sealed", Json::Bool(true)));
        return Ok(Json::Object(fields));
    };

    fields.push(("key", describer.data_type(&roots.key)?));
    for (name, root) in [("value", &roots.value), ("holder", &roots.holder), ("reason", &roots.reason)] {
        if let Some(root) = root {
            fields.push((name, describer.data_type(root)?));
        }
    }
    if let SpaceKind::HeldBlob {
        variants,
    } = &entry.space.kind
    {
        fields.push(("variants", Json::Array(variants.iter().map(Json::string).collect())));
    }
    if entry.space.kind.is_alias() {
        fields.push(("target", Json::optional(target.map(|target| catalog.spaces[target].id.to_string()))));
    }
    fields.push(("prefix", prefix(entry.space.layout)));
    fields.push(("sealed", Json::Bool(false)));
    fields.push(("readOnly", Json::optional(entry.read_only())));
    Ok(Json::Object(fields))
}

fn prefix(layout: PrefixLayout) -> Json {
    match layout {
        PrefixLayout::None => Json::Null,
        PrefixLayout::KeyValueVersion {
            key,
            value,
        } => Json::Object(vec![("key", Json::Number(key.into())), ("value", Json::Number(value.into()))]),
        PrefixLayout::KeyVersion {
            key,
        } => Json::Object(vec![("key", Json::Number(key.into()))]),
    }
}

/// Every named type the spaces reach, sorted by schema name. Types specta only ever inlines have no
/// definition of their own and are left out. Two types under one name would make the schema
/// ambiguous, so that fails.
fn named_types(describer: &Describer<'_>) -> Result<Vec<(String, Json)>> {
    let mut defined: Vec<(&str, &NamedDataType, &DataType)> = describer
        .types
        .iter_unsorted()
        .filter_map(|named| Some((schema_name(named), named, named.ty.as_ref()?)))
        .collect();
    defined.sort_by_key(|(name, ..)| *name);

    if let Some(pair) = defined.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        return Err(anyhow!(
            "Two stored types are both named `{}` (in `{}` and `{}`), so give one another name in the schema with #[serde(rename = \"...\")]",
            pair[0].0,
            pair[0].1.module_path,
            pair[1].1.module_path
        ));
    }

    defined
        .into_iter()
        .map(|(name, named, ty)| {
            let mut fields =
                match describer.data_type(ty).with_context(|| format!("Overseer can't describe stored type `{name}`"))? {
                    Json::Object(fields) => fields,
                    other => vec![("kind", Json::string("alias")), ("type", other)],
                };
            fields.push(("docs", Json::docs(&named.docs)));
            fields.push((
                "generics",
                Json::Array(named.generics.iter().map(|generic| Json::string(generic.name.as_ref())).collect()),
            ));
            Ok((name.to_owned(), Json::Object(fields)))
        })
        .collect()
}

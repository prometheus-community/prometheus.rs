// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Builds the shredded `labels` Variant column directly from sorted label sets.
//!
//! The output matches encoding each label set with `VariantArrayBuilder` and passing the result to
//! `shred_variant`, but hot labels never round-trip through the binary Variant encoding.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::builder::{StringViewBuilder, make_view};
use arrow_array::{ArrayRef, BinaryViewArray, StructArray};
use arrow_buffer::{Buffer, NullBuffer, NullBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields};

use crate::pending_labels::LabelSet;
use crate::{Error, Result};

/// Parquet Variant binary encoding specification version.
const VARIANT_SPEC_VERSION: u8 = 1;
const VARIANT_BASIC_PRIMITIVE: u8 = 0;
const VARIANT_BASIC_SHORT_STRING: u8 = 1;
const VARIANT_BASIC_OBJECT: u8 = 2;
const VARIANT_PRIMITIVE_STRING: u8 = 16;
/// Maximum byte length stored in a Variant 1-byte short-string header (6-bit length).
const MAX_SHORT_STRING_BYTES: usize = 0x3F;

#[inline]
const fn packed_int_size(max_value: usize) -> usize {
    match max_value {
        0..=0xFF => 1,
        0x100..=0xFFFF => 2,
        0x1_0000..=0xFF_FFFF => 3,
        _ => 4,
    }
}

#[inline]
fn push_packed_int(dst: &mut Vec<u8>, value: usize, width: usize) {
    dst.extend_from_slice(&value.to_le_bytes()[..width]);
}

#[inline]
const fn encoded_string_len(value: &str) -> usize {
    if value.len() <= MAX_SHORT_STRING_BYTES {
        1 + value.len()
    } else {
        1 + 4 + value.len()
    }
}

#[inline]
fn push_variant_string(dst: &mut Vec<u8>, value: &str) {
    if value.len() <= MAX_SHORT_STRING_BYTES {
        dst.push(((value.len() as u8) << 2) | VARIANT_BASIC_SHORT_STRING);
    } else {
        dst.push((VARIANT_PRIMITIVE_STRING << 2) | VARIANT_BASIC_PRIMITIVE);
        dst.extend_from_slice(&(value.len() as u32).to_le_bytes());
    }
    dst.extend_from_slice(value.as_bytes());
}

/// Appends one Parquet Variant v1 metadata dictionary for strictly sorted unique `names`.
fn write_metadata_dict<'a>(
    dst: &mut Vec<u8>,
    names: impl ExactSizeIterator<Item = &'a str> + Clone,
) -> Result<()> {
    let nkeys = names.len();
    let total_bytes = names
        .clone()
        .fold(0usize, |acc, name| acc.saturating_add(name.len()));
    let offset_size = packed_int_size(total_bytes.max(nkeys));
    // Layout: 1 header byte, `nkeys`, `nkeys + 1` offsets, then concatenated UTF-8 bytes.
    let dict_len = 1usize
        .saturating_add(nkeys.saturating_add(2).saturating_mul(offset_size))
        .saturating_add(total_bytes);
    check_view_buffer_len(
        "label name dictionaries",
        dst.len().saturating_add(dict_len),
    )?;
    dst.reserve(dict_len);

    // Match `parquet-variant`'s `WritableMetadataBuilder` by leaving empty dictionaries unsorted.
    let is_sorted = u8::from(nkeys > 0);
    dst.push(VARIANT_SPEC_VERSION | (is_sorted << 4) | (((offset_size - 1) as u8) << 6));
    push_packed_int(dst, nkeys, offset_size);

    let mut offset = 0usize;
    for name in names.clone() {
        push_packed_int(dst, offset, offset_size);
        offset += name.len();
    }
    push_packed_int(dst, offset, offset_size);
    for name in names {
        dst.extend_from_slice(name.as_bytes());
    }
    Ok(())
}

/// Appends one Parquet Variant v1 object for string `fields` already sorted by dictionary ID.
///
/// Writing the header directly avoids the per-row `IndexMap`, sort, and `Vec::splice` shift done by
/// `parquet_variant::ObjectBuilder`.
fn write_residual_object(dst: &mut Vec<u8>, fields: &[(usize, &str)]) -> Result<()> {
    let num_fields = fields.len();
    // `fields` comes from `LabelSet::residual` in strictly ascending key order, matching the sorted
    // dictionary field IDs written by `write_metadata_dict`.
    let max_id = fields.last().map_or(0, |&(id, _)| id);
    let data_size = fields.iter().fold(0usize, |acc, &(_, value)| {
        acc.saturating_add(encoded_string_len(value))
    });
    let id_size = packed_int_size(max_id);
    let offset_size = packed_int_size(data_size);
    let is_large = num_fields > u8::MAX as usize;
    let count_size = if is_large { 4 } else { 1 };
    let header_size = 1usize
        .saturating_add(count_size)
        .saturating_add(num_fields.saturating_mul(id_size))
        .saturating_add(num_fields.saturating_add(1).saturating_mul(offset_size));
    let total_len = header_size.saturating_add(data_size);
    check_view_buffer_len(
        "labels that are not shredded",
        dst.len().saturating_add(total_len),
    )?;
    dst.reserve(total_len);

    let header = (u8::from(is_large) << 6)
        | (((id_size - 1) as u8) << 4)
        | (((offset_size - 1) as u8) << 2)
        | VARIANT_BASIC_OBJECT;
    dst.push(header);
    push_packed_int(dst, num_fields, count_size);
    for &(id, _) in fields {
        push_packed_int(dst, id, id_size);
    }
    let mut offset = 0usize;
    for &(_, value) in fields {
        push_packed_int(dst, offset, offset_size);
        offset += encoded_string_len(value);
    }
    push_packed_int(dst, offset, offset_size);
    for &(_, value) in fields {
        push_variant_string(dst, value);
    }
    Ok(())
}

/// Deduplicates label-name dictionaries by key sequence without cloning keys into a `Vec`.
#[derive(Clone, Copy)]
struct NamesKey<'a>(LabelSet<'a>);

impl PartialEq for NamesKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.same_names(other.0)
    }
}

impl Eq for NamesKey<'_> {}

impl Hash for NamesKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let names = self.0.names();
        state.write_usize(names.len());
        for name in names {
            name.hash(state);
        }
    }
}

/// Builds the array for `field`, which must come from `labels_variant_field` with the hot labels the
/// `rows` were stored with.
pub(crate) fn build_labels_column(field: &Field, rows: &[LabelSet<'_>]) -> Result<ArrayRef> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(Error::InvalidSchema(
            "`labels` must be a Variant Struct".to_owned(),
        ));
    };
    let metadata = MetadataColumn::build(rows)?;
    let mut columns = vec![
        Arc::new(metadata.to_array()?) as ArrayRef,
        Arc::new(build_residual_values(rows)?) as ArrayRef,
    ];
    if let Some((_, typed_field)) = fields.find("typed_value") {
        let DataType::Struct(hot_fields) = typed_field.data_type() else {
            return Err(Error::InvalidSchema(
                "`labels.typed_value` must be a Struct of shredded hot labels".to_owned(),
            ));
        };
        columns.push(build_hot_values(hot_fields, rows)?);
    }
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        columns,
        None,
    )?))
}

/// Variant metadata (label-name dictionaries), serialized once per distinct set of label names and
/// shared by every row with that set.
struct MetadataColumn {
    /// All serialized dictionaries, back to back.
    bytes: Buffer,
    /// End offset in `bytes` of each dictionary.
    ends: Vec<usize>,
    /// Index into `ends` for each row.
    row_dicts: Vec<usize>,
}

impl MetadataColumn {
    fn build(rows: &[LabelSet<'_>]) -> Result<Self> {
        let mut bytes = Vec::new();
        let mut ends = Vec::new();
        let mut row_dicts: Vec<usize> = Vec::with_capacity(rows.len());
        let mut dict_by_names: HashMap<NamesKey<'_>, usize> = HashMap::new();

        for (i, row) in rows.iter().enumerate() {
            // Sorted rows mostly repeat the label names of the row above, so skip hashing then.
            if i > 0 && row.same_names(rows[i - 1]) {
                row_dicts.push(row_dicts[i - 1]);
                continue;
            }
            let dict = match dict_by_names.entry(NamesKey(*row)) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    write_metadata_dict(&mut bytes, row.names())?;
                    ends.push(bytes.len());
                    *entry.insert(ends.len() - 1)
                }
            };
            row_dicts.push(dict);
        }

        let bytes = Buffer::from_vec(bytes);
        Ok(Self {
            bytes,
            ends,
            row_dicts,
        })
    }

    /// Returns each distinct dictionary as `(offset, bytes)`.
    fn dicts(&self) -> impl Iterator<Item = (usize, &[u8])> {
        self.ends.iter().scan(0, |start, &end| {
            let offset = std::mem::replace(start, end);
            Some((offset, &self.bytes[offset..end]))
        })
    }

    fn to_array(&self) -> Result<BinaryViewArray> {
        let dict_views: Vec<u128> = self
            .dicts()
            .map(|(offset, dict)| make_view(dict, 0, offset as u32))
            .collect();
        let views: ScalarBuffer<u128> = self.row_dicts.iter().map(|&d| dict_views[d]).collect();
        binary_view_array(views, self.bytes.clone(), None)
    }
}

/// Longest value an Arrow view stores inline instead of pointing into a data buffer.
const MAX_INLINE_VIEW_LEN: u32 = 12;

/// Builds an array of `views` into `bytes`, dropping `bytes` when every view is inline.
fn binary_view_array(
    views: ScalarBuffer<u128>,
    bytes: Buffer,
    nulls: Option<NullBuffer>,
) -> Result<BinaryViewArray> {
    // The low 32 bits of a view hold the value length.
    let uses_buffer = views.iter().any(|&view| view as u32 > MAX_INLINE_VIEW_LEN);
    let buffers = if uses_buffer { vec![bytes] } else { Vec::new() };
    Ok(BinaryViewArray::try_new(views, buffers, nulls)?)
}

/// Arrow view offsets are 32-bit, so a buffer that views point into must not outgrow them.
fn check_view_buffer_len(what: &str, len: usize) -> Result<()> {
    if i32::try_from(len).is_err() {
        return Err(Error::InvalidData(format!(
            "{what} in a single batch exceed i32::MAX bytes"
        )));
    }
    Ok(())
}

/// Encodes labels that are not shredded as one Variant object per row.
///
/// When shredding, rows without such labels are null.
fn build_residual_values(rows: &[LabelSet<'_>]) -> Result<BinaryViewArray> {
    let mut values = Vec::new();
    let mut ends = Vec::with_capacity(rows.len());
    let mut nulls = NullBufferBuilder::new(rows.len());
    let mut fields: Vec<(usize, &str)> = Vec::new();
    for row in rows {
        if row.is_shredded() && row.all_hot() {
            ends.push(values.len());
            nulls.append_null();
            continue;
        }
        fields.clear();
        fields.extend(row.residual());
        write_residual_object(&mut values, &fields)?;
        ends.push(values.len());
        nulls.append_non_null();
    }

    let bytes = Buffer::from_vec(values);
    let mut start = 0;
    let views: ScalarBuffer<u128> = ends
        .into_iter()
        .map(|end| {
            let offset = std::mem::replace(&mut start, end);
            make_view(&bytes[offset..end], 0, offset as u32)
        })
        .collect();
    binary_view_array(views, bytes, nulls.finish())
}

/// Builds `typed_value`: one `{value, typed_value}` struct per hot label.
fn build_hot_values(hot_fields: &Fields, rows: &[LabelSet<'_>]) -> Result<ArrayRef> {
    // Label values are always strings, so the binary fallback is null in every row. Share one array.
    let fallback: ArrayRef = Arc::new(BinaryViewArray::new_null(rows.len()));
    let columns = hot_fields
        .iter()
        .enumerate()
        .map(|(i, hot_field)| {
            let DataType::Struct(fields) = hot_field.data_type() else {
                return Err(Error::InvalidSchema(format!(
                    "shredded hot label `{}` must be a Variant field Struct",
                    hot_field.name()
                )));
            };
            let mut typed = StringViewBuilder::with_capacity(rows.len());
            for row in rows {
                typed.append_option(row.hot_value(i));
            }
            let columns = vec![Arc::clone(&fallback), Arc::new(typed.finish()) as ArrayRef];
            let array = StructArray::try_new(fields.clone(), columns, None)?;
            Ok(Arc::new(array) as ArrayRef)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(StructArray::try_new(
        hot_fields.clone(),
        columns,
        None,
    )?))
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use parquet_variant::VariantBuilderExt;
    use parquet_variant_compute::{VariantArrayBuilder, shred_variant};

    use super::*;
    use crate::pending_labels::PendingLabels;
    use crate::schema::labels_variant_field;

    type Labels = Vec<(String, String)>;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn build(hot_labels: &[String], label_sets: &[Labels]) -> ArrayRef {
        let mut pending = PendingLabels::default();
        for set in label_sets {
            let labels = set.iter().map(|(k, v)| (k.as_str(), v.as_str()));
            pending.push("m", labels, hot_labels);
        }
        let rows: Vec<LabelSet<'_>> = (0..label_sets.len()).map(|i| pending.labels(i)).collect();
        build_labels_column(&labels_variant_field(hot_labels), &rows).unwrap()
    }

    /// Reference implementation: encode every label, then shred with `parquet-variant-compute`.
    fn encode_then_shred(hot_labels: &[String], label_sets: &[Labels]) -> StructArray {
        let mut builder = VariantArrayBuilder::new(label_sets.len());
        for set in label_sets {
            let mut object = builder.new_object();
            for (k, v) in set {
                object.insert(k, v.as_str());
            }
            object.finish();
        }
        let unshredded = builder.build();
        if hot_labels.is_empty() {
            return unshredded.into_inner();
        }
        let shred_fields: Fields = hot_labels
            .iter()
            .map(|k| Field::new(k, DataType::Utf8View, true))
            .collect();
        shred_variant(&unshredded, &DataType::Struct(shred_fields))
            .unwrap()
            .into_inner()
    }

    #[test]
    fn matches_encode_then_shred() {
        let long = "v".repeat(300);
        let many: Labels = (0..300)
            .map(|i| (format!("label_{i:03}"), format!("value-{i}")))
            .collect();
        let label_sets = [
            labels(&[("handler", "/metrics"), ("job", "api"), ("pod", "p-1")]),
            labels(&[("handler", "/query"), ("job", "api"), ("pod", "p-2")]),
            labels(&[]),
            labels(&[("job", "only-hot")]),
            labels(&[("zone", "only-residual")]),
            labels(&[("a", "sorts-before-hot"), ("job", &long), ("z", &long)]),
            // Same names as the first row, but not adjacent to it.
            labels(&[("handler", "ü"), ("job", "api"), ("pod", "p-3")]),
            many,
        ];
        for hot in [&["pod", "job"][..], &["absent"], &[]] {
            let hot: Vec<String> = hot.iter().map(|h| (*h).to_owned()).collect();
            for sets in [&label_sets[..], &[]] {
                let actual = build(&hot, sets);
                assert_eq!(actual.as_struct(), &encode_then_shred(&hot, sets));
            }
        }
    }

    #[test]
    fn rejects_buffers_that_outgrow_view_offsets() {
        let max = i32::MAX as usize;
        assert!(check_view_buffer_len("labels", max).is_ok());
        let err = check_view_buffer_len("labels", max + 1).unwrap_err();
        assert!(matches!(err, Error::InvalidData(_)), "{err}");
    }

    #[test]
    fn shares_metadata_between_rows_with_the_same_label_names() {
        // Every row has different label values, so only the names can match.
        let column = build(
            &["job".to_owned()],
            &[
                labels(&[("handler", "/metrics"), ("job", "api")]),
                labels(&[("handler", "/query"), ("job", "web")]),
                labels(&[("handler", "/metrics"), ("region", "eu")]),
                labels(&[("handler", "/rules"), ("job", "db")]),
                labels(&[("handler", "/query"), ("region", "us")]),
            ],
        );
        let metadata = column.as_struct().column(0).as_binary_view();
        // These dictionaries are too long to inline, so equal views point at the same bytes.
        let views = metadata.views();
        assert_eq!(views[1], views[0]);
        assert_eq!(views[3], views[0]);
        assert_eq!(views[4], views[2]);
        assert_ne!(views[2], views[0]);
        let stored: usize = metadata.data_buffers().iter().map(|b| b.len()).sum();
        assert_eq!(stored, metadata.value(0).len() + metadata.value(2).len());
    }

    #[test]
    fn keeps_data_buffers_only_when_a_view_needs_them() {
        let hot = ["job".to_owned()];
        let num_buffers = |sets: &[Labels]| {
            let column = build(&hot, sets);
            assert_eq!(column.as_struct(), &encode_then_shred(&hot, sets));
            [0, 1].map(|i| {
                let array = column.as_struct().column(i).as_binary_view();
                array.data_buffers().len()
            })
        };
        // Short names and values are inlined, and rows with only hot labels are null.
        let inline = labels(&[("le", "0.005")]);
        let only_hot = labels(&[("job", "api")]);
        assert_eq!(num_buffers(&[inline.clone(), only_hot.clone()]), [0, 0]);
        assert_eq!(num_buffers(&[only_hot]), [0, 0]);

        // The encoded `le` object is 5 bytes of header, 1 byte of string header and the value.
        let residual_len = |value: &str| {
            let column = build(&hot, &[labels(&[("le", value)])]);
            column.as_struct().column(1).as_binary_view().value(0).len()
        };
        assert_eq!(residual_len("123456"), 12);
        assert_eq!(num_buffers(&[labels(&[("le", "123456")])]), [0, 0]);
        assert_eq!(residual_len("1234567"), 13);
        // One long value is enough to keep the buffer for the whole column.
        let long = labels(&[("le", "1234567")]);
        assert_eq!(num_buffers(&[inline.clone(), long]), [0, 1]);
        let long_name = labels(&[("a_long_label_name", "x")]);
        assert_eq!(num_buffers(&[inline, long_name]), [1, 0]);
    }

    #[test]
    fn matches_encode_then_shred_across_width_boundaries() {
        let s63 = "a".repeat(63);
        let s64 = "b".repeat(64);
        // 255-byte vs 256-byte total encoded string payload triggers 1-byte -> 2-byte offsets.
        let s250 = "c".repeat(250);
        let s251 = "d".repeat(251);
        // > 65,535-byte string triggers 3-byte offsets in both metadata and residual objects.
        let s70k = "e".repeat(70_000);
        let k255 = "k".repeat(255);
        let k256 = "m".repeat(256);

        let sets = [
            labels(&[("v", &s63)]),
            labels(&[("v", &s64)]),
            labels(&[("v", &s250)]),
            labels(&[("v", &s251)]),
            labels(&[("v", &s70k)]),
            labels(&[(&k255, "1")]),
            labels(&[(&k256, "2")]),
        ];
        let hot = ["job".to_owned()];
        assert_eq!(
            build(&hot, &sets).as_struct(),
            &encode_then_shred(&hot, &sets)
        );
        assert_eq!(
            build(&[], &sets).as_struct(),
            &encode_then_shred(&[], &sets)
        );

        // 256 hot labels plus one residual label at sorted ID 256: `is_large == false`, `id_size == 2`.
        let many_hot: Vec<String> = (0..256).map(|i| format!("h_{i:03}")).collect();
        let mut high_id_row: Labels = many_hot
            .iter()
            .map(|k| (k.clone(), "1".to_owned()))
            .collect();
        high_id_row.push(("zzz_residual".to_owned(), "ok".to_owned()));
        let high_id_sets = [high_id_row];
        assert_eq!(
            build(&many_hot, &high_id_sets).as_struct(),
            &encode_then_shred(&many_hot, &high_id_sets)
        );
    }
}

//! arrow-csv-typed — read CSV → typed Python-friendly columns.
//!
//! Workaround-D shape: bytes in, Vec<NamedColumn> out. arrow-csv's
//! Format::infer_schema picks the column types; we downcast each
//! to one of the four supported variants and return.

use std::io::Cursor;

use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, LargeStringArray, StringArray,
};
use arrow_csv::reader::{Format, ReaderBuilder};
use arrow_schema::DataType;

wit_bindgen::generate!({
    world: "arrow-csv-typed-component",
    path: "wit",
});

use crate::exports::arrow::csv_typed::read as wit;

struct ArrowCsvTyped;
export!(ArrowCsvTyped);

fn err_other(e: impl std::fmt::Display) -> wit::CsvError {
    wit::CsvError::Other(e.to_string())
}

fn err_parse(e: impl std::fmt::Display) -> wit::CsvError {
    wit::CsvError::ParseError(e.to_string())
}

fn err_io(e: impl std::fmt::Display) -> wit::CsvError {
    wit::CsvError::IoError(e.to_string())
}

fn column_from_array(arr: &dyn Array) -> Result<wit::ColumnData, wit::CsvError> {
    let n = arr.len();
    match arr.data_type() {
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(wit::ColumnData::BoolCol(
                (0..n).map(|i| if a.is_null(i) { None } else { Some(a.value(i)) }).collect(),
            ))
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(wit::ColumnData::Int64Col(
                (0..n).map(|i| if a.is_null(i) { None } else { Some(a.value(i)) }).collect(),
            ))
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(wit::ColumnData::Float64Col(
                (0..n).map(|i| if a.is_null(i) { None } else { Some(a.value(i)) }).collect(),
            ))
        }
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(wit::ColumnData::StringCol(
                (0..n)
                    .map(|i| if a.is_null(i) { None } else { Some(a.value(i).to_string()) })
                    .collect(),
            ))
        }
        DataType::LargeUtf8 => {
            let a = arr.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Ok(wit::ColumnData::StringCol(
                (0..n)
                    .map(|i| if a.is_null(i) { None } else { Some(a.value(i).to_string()) })
                    .collect(),
            ))
        }
        // Any other inferred type (Int32/Float32/Date32/...) gets
        // widened to one of the four. For the MVP we cover the most
        // common path; richer inference follows.
        DataType::Int8 | DataType::Int16 | DataType::Int32
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            // Cast to Int64 via a fresh array.
            let cast = arrow_cast::cast(arr, &DataType::Int64).map_err(err_other)?;
            column_from_array(cast.as_ref())
        }
        DataType::Float32 => {
            let cast = arrow_cast::cast(arr, &DataType::Float64).map_err(err_other)?;
            column_from_array(cast.as_ref())
        }
        DataType::Null => Ok(wit::ColumnData::StringCol(
            (0..n).map(|_| None).collect(),
        )),
        other => Err(wit::CsvError::InvalidArgument(format!(
            "unsupported CSV inferred type: {other:?}"
        ))),
    }
}

impl wit::Guest for ArrowCsvTyped {
    fn read_csv(
        bytes: Vec<u8>,
        options: wit::ReadOptions,
    ) -> Result<Vec<wit::NamedColumn>, wit::CsvError> {
        let max_inf = if options.max_records_for_inference == 0 {
            None
        } else {
            Some(options.max_records_for_inference as usize)
        };

        // Step 1 — schema inference. arrow-csv reads the first N rows
        // to determine column types.
        let format = Format::default()
            .with_header(options.has_header)
            .with_delimiter(options.delimiter);

        let mut infer_cursor = Cursor::new(&bytes);
        let (schema, _records_read) = format
            .infer_schema(&mut infer_cursor, max_inf)
            .map_err(err_parse)?;
        let schema = std::sync::Arc::new(schema);

        // Step 2 — parse the whole stream into a single batch.
        // batch_size = total rows for MVP; arrow-csv's StreamReader
        // would let us chunk this for large CSVs.
        let read_cursor = Cursor::new(bytes);
        // batch_size must be a real capacity; usize::MAX overflows
        // arrow-csv's internal Vec::with_capacity. Use a generous
        // single-batch value — caller can stream by chunking if needed.
        let reader = ReaderBuilder::new(schema.clone())
            .with_format(format)
            .with_batch_size(1024 * 1024)
            .build(read_cursor)
            .map_err(err_io)?;

        let mut all_columns: Vec<Vec<wit::ColumnData>> = vec![Vec::new(); schema.fields().len()];
        for batch in reader {
            let batch = batch.map_err(err_parse)?;
            for (i, col) in batch.columns().iter().enumerate() {
                all_columns[i].push(column_from_array(col.as_ref())?);
            }
        }
        // With batch_size = usize::MAX, every column should have
        // exactly one piece; concat is the trivial unwrap path.
        let mut out = Vec::with_capacity(schema.fields().len());
        for (i, mut pieces) in all_columns.into_iter().enumerate() {
            let name = schema.field(i).name().clone();
            let data = match pieces.len() {
                0 => empty_column_data(schema.field(i).data_type()),
                1 => pieces.remove(0),
                _ => concat_column_data(pieces)?,
            };
            out.push(wit::NamedColumn { name, data });
        }
        Ok(out)
    }
}

fn empty_column_data(dt: &DataType) -> wit::ColumnData {
    match dt {
        DataType::Boolean => wit::ColumnData::BoolCol(Vec::new()),
        DataType::Int64 => wit::ColumnData::Int64Col(Vec::new()),
        DataType::Float64 => wit::ColumnData::Float64Col(Vec::new()),
        _ => wit::ColumnData::StringCol(Vec::new()),
    }
}

fn concat_column_data(pieces: Vec<wit::ColumnData>) -> Result<wit::ColumnData, wit::CsvError> {
    // All pieces must share a variant — type-checked by the schema
    // earlier. Concat by variant.
    let first = pieces.into_iter().reduce(|acc, p| match (acc, p) {
        (wit::ColumnData::BoolCol(mut a), wit::ColumnData::BoolCol(b)) => {
            a.extend(b); wit::ColumnData::BoolCol(a)
        }
        (wit::ColumnData::Int64Col(mut a), wit::ColumnData::Int64Col(b)) => {
            a.extend(b); wit::ColumnData::Int64Col(a)
        }
        (wit::ColumnData::Float64Col(mut a), wit::ColumnData::Float64Col(b)) => {
            a.extend(b); wit::ColumnData::Float64Col(a)
        }
        (wit::ColumnData::StringCol(mut a), wit::ColumnData::StringCol(b)) => {
            a.extend(b); wit::ColumnData::StringCol(a)
        }
        (a, _) => a,
    });
    first.ok_or_else(|| wit::CsvError::Other("concat: empty pieces".into()))
}

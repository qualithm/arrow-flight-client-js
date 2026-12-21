//! Writes arrow-rs.json: what arrow-rs's `FlightDataEncoder` sends for two batches whose values
//! ipc-round-trip.test.ts lists. To write it again, run this as an example of any crate that
//! depends on arrow-array, arrow-schema, arrow-flight 60, base64, futures and tokio, and save the
//! output as arrow-rs.json.

use std::sync::Arc;

use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures::TryStreamExt;
use arrow_array::builder::{Int64Builder, ListBuilder, StringBuilder};
use arrow_array::types::Int32Type;
use arrow_array::{
  ArrayRef, Decimal128Array, DictionaryArray, Float64Array, Int64Array, RecordBatch, StringArray,
  StructArray, TimestampMicrosecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field};

fn batch(ids: Vec<Option<i64>>, tags: Vec<Option<&str>>) -> RecordBatch {
  let rows = ids.len();
  let mut lists = ListBuilder::new(StringBuilder::new());
  let mut counts = Int64Builder::new();
  for row in 0..rows {
    for item in 0..row {
      lists.values().append_value(format!("item{item}"));
    }
    lists.append(row != 1);
    counts.append_option((row != 2).then_some(row as i64));
  }
  let micros = (0..rows as i64).map(|r| 1_700_000_000_123_456 + r);
  let nanos = (0..rows as i64).map(|r| 1_700_000_000_123_456_789 + r);
  let price = (0..rows as i128).map(|r| 12_345_678_901_234_567_890_123_456_789 * (1 - 2 * r));
  let reading = StructArray::from(vec![
    (
      Arc::new(Field::new("value", DataType::Float64, true)),
      Arc::new(Float64Array::from_iter((0..rows).map(|r| (r != 1).then_some(r as f64 + 0.5)))) as ArrayRef,
    ),
    (
      Arc::new(Field::new("unit", DataType::Utf8, false)),
      Arc::new(StringArray::from_iter_values((0..rows).map(|r| format!("u{r}")))) as ArrayRef,
    ),
  ]);
  RecordBatch::try_from_iter_with_nullable([
    ("id", Arc::new(Int64Array::from(ids)) as ArrayRef, true),
    ("at", Arc::new(TimestampMicrosecondArray::from_iter_values(micros).with_timezone("UTC")) as ArrayRef, true),
    ("at_ns", Arc::new(TimestampNanosecondArray::from_iter_values(nanos).with_timezone("+13:00")) as ArrayRef, true),
    (
      "price",
      Arc::new(Decimal128Array::from_iter_values(price).with_precision_and_scale(38, 4).unwrap()) as ArrayRef,
      true,
    ),
    ("tag", Arc::new(tags.into_iter().collect::<DictionaryArray<Int32Type>>()) as ArrayRef, true),
    ("list", Arc::new(lists.finish()) as ArrayRef, true),
    ("reading", Arc::new(reading) as ArrayRef, true),
    ("count", Arc::new(counts.finish()) as ArrayRef, true),
  ])
  .unwrap()
}

#[tokio::main]
async fn main() {
  let batches = [
    batch(vec![Some(i64::MAX), None, Some(-9_007_199_254_740_993)], vec![Some("red"), Some("green"), Some("red")]),
    batch(vec![Some(4), Some(5)], vec![Some("blue"), None]),
  ];
  let messages: Vec<_> = FlightDataEncoderBuilder::new()
    .with_dictionary_handling(DictionaryHandling::Resend)
    .build(futures::stream::iter(batches.map(Ok)))
    .try_collect()
    .await
    .unwrap();
  println!("[");
  for (i, message) in messages.iter().enumerate() {
    let comma = if i + 1 < messages.len() { "," } else { "" };
    println!("  {{");
    println!("    \"header\": \"{}\",", BASE64_STANDARD.encode(&message.data_header));
    println!("    \"body\": \"{}\"", BASE64_STANDARD.encode(&message.data_body));
    println!("  }}{comma}");
  }
  println!("]");
}

use arrow_array::{Array, ArrayAccessor, RecordBatch};

pub fn col<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Option<&'a T> {
    batch.column_by_name(name)?.as_any().downcast_ref::<T>()
}

pub fn cell<A: ArrayAccessor>(array: Option<A>, i: usize) -> Option<A::Item> {
    array.filter(|a| a.is_valid(i)).map(|a| a.value(i))
}

// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Independent access to fields in malformed allocator fixtures.

#![expect(clippy::unwrap_used, reason = "wire fixtures must fail immediately")]

type Header = ([u64; 4], bool, bool, u32);

pub(crate) fn edit_header(bytes: &[u8], edit: impl FnOnce(&mut Header)) -> Vec<u8> {
    let (mut header, remaining) = postcard::take_from_bytes::<Header>(&bytes[12..]).unwrap();
    edit(&mut header);
    let mut output = bytes[..12].to_vec();
    output.extend(postcard::to_allocvec(&header).unwrap());
    output.extend(remaining);
    output
}

pub(crate) fn header_flag(bytes: &[u8], index: usize) -> usize {
    counters_end(bytes, 12, 4) + index
}

pub(crate) fn owners_start(bytes: &[u8]) -> usize {
    let (_, remaining) = postcard::take_from_bytes::<Header>(&bytes[12..]).unwrap();
    let start = bytes.len() - remaining.len();
    let fields = if bytes[10] == 1 { 4 + 64 } else { 9 + 74 };
    counters_end(bytes, start, fields) + 1
}

pub(crate) fn counters_end(bytes: &[u8], start: usize, count: usize) -> usize {
    let mut remaining = &bytes[start..];
    for _ in 0..count {
        let (_, rest) = postcard::take_from_bytes::<u64>(remaining).unwrap();
        remaining = rest;
    }
    bytes.len() - remaining.len()
}

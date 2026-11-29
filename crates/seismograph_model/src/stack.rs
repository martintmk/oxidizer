// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Resolved stack frames used by logical snapshot models.

use std::collections::HashMap;
use std::hash::BuildHasher;

use seismograph_rallocator::callers::AddressLookup;

/// Selects all frames or only application frames.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AllocationStackFilter {
    /// Hide frames from telemetry and standard-library internals.
    Application,
    /// Keep all retained frames.
    All,
}

impl AllocationStackFilter {
    /// Returns the other stack-filter mode.
    #[must_use]
    pub const fn toggle(self) -> Self {
        match self {
            Self::Application => Self::All,
            Self::All => Self::Application,
        }
    }
}

/// Resolves an allocation stack.
#[must_use]
pub fn hotspot_stack<S: BuildHasher>(
    stack: &[u64],
    lookups: &HashMap<u64, &AddressLookup, S>,
    filter: AllocationStackFilter,
) -> Vec<String> {
    let frames = stack
        .iter()
        .filter_map(|address| {
            let lookup = lookups.get(address).copied();
            (filter == AllocationStackFilter::All || !is_internal_allocation_frame(lookup)).then(|| format_frame(*address, lookup))
        })
        .collect::<Vec<_>>();
    if filter == AllocationStackFilter::Application && frames.is_empty() && !stack.is_empty() {
        vec!["No application frames after filtering".into()]
    } else {
        frames
    }
}

/// Resolves a primitive-operation stack.
#[must_use]
pub fn primitive_stack<S: BuildHasher>(
    stack: &[u64],
    lookups: &HashMap<u64, &AddressLookup, S>,
    filter: AllocationStackFilter,
) -> Vec<String> {
    let frames = stack
        .iter()
        .filter_map(|address| {
            let lookup = lookups.get(address).copied();
            (filter == AllocationStackFilter::All || !is_internal_primitive_frame(lookup)).then(|| format_frame(*address, lookup))
        })
        .collect::<Vec<_>>();
    if filter == AllocationStackFilter::Application && frames.is_empty() && !stack.is_empty() {
        vec!["No application frames after filtering".into()]
    } else {
        frames
    }
}

fn is_internal_primitive_frame(lookup: Option<&AddressLookup>) -> bool {
    let Some(lookup) = lookup else {
        return false;
    };
    if lookup.symbol.as_deref().is_some_and(|symbol| {
        let symbol = symbol.trim_start_matches('<');
        symbol.starts_with("performables::")
            || symbol.starts_with("seismograph::")
            || symbol.starts_with("std::")
            || symbol.starts_with("alloc::")
            || symbol.starts_with("core::")
            || symbol.starts_with("backtrace::")
    }) {
        return true;
    }
    lookup.filename.as_deref().is_some_and(|filename| {
        let filename = filename.replace('\\', "/").to_ascii_lowercase();
        filename.contains("/performables/")
            || filename.contains("/seismograph/")
            || filename.contains("/library/std/src/")
            || filename.contains("/library/alloc/src/")
            || filename.contains("/library/core/src/")
    })
}

fn is_internal_allocation_frame(lookup: Option<&AddressLookup>) -> bool {
    let Some(lookup) = lookup else {
        return false;
    };
    if lookup.symbol.as_deref().is_some_and(|symbol| {
        let symbol = symbol.trim_start_matches('<');
        symbol.starts_with("rallocator::")
            || symbol.starts_with("seismograph::")
            || symbol.starts_with("seismograph_rallocator::")
            || symbol.starts_with("std::")
            || symbol.starts_with("alloc::")
            || symbol.starts_with("core::")
    }) {
        return true;
    }
    lookup.filename.as_deref().is_some_and(|filename| {
        let filename = filename.replace('\\', "/").to_ascii_lowercase();
        filename.contains("/rallocator/")
            || filename.contains("/seismograph/")
            || filename.contains("/seismograph_rallocator/")
            || filename.contains("/library/std/src/")
            || filename.contains("/library/alloc/src/")
            || filename.contains("/library/core/src/")
    })
}

fn format_frame(address: u64, lookup: Option<&AddressLookup>) -> String {
    let Some(lookup) = lookup else {
        return format!("0x{address:016x}");
    };
    let symbol = lookup.symbol.clone().unwrap_or_else(|| format!("0x{address:016x}"));
    let Some(filename) = &lookup.filename else {
        return symbol;
    };
    let filename = filename.rsplit(['/', '\\']).next().unwrap_or(filename);
    match lookup.line {
        Some(line) => format!("{symbol} ({filename}:{line})"),
        None => format!("{symbol} ({filename})"),
    }
}

/// Removes generic arguments and retains the owner of qualified implementations.
#[must_use]
pub fn symbol_path(symbol: &str) -> Option<String> {
    let symbol = symbol.trim();
    if symbol.is_empty() {
        return None;
    }
    let mut path = if symbol.starts_with('<') {
        let end = angle_end(symbol, 0)?;
        let qualified = &symbol[1..end];
        let owner_end = qualified_owner_end(qualified);
        let owner = symbol_path(&qualified[..owner_end])?;
        let suffix = &symbol[end + 1..];
        if !suffix.starts_with("::") {
            return None;
        }
        format!("{owner}{}", strip_generics(suffix)?)
    } else {
        strip_generics(symbol)?
    };
    if let Some((owner, hash)) = path.rsplit_once("::")
        && hash.len() == 17
        && hash.starts_with('h')
        && hash[1..].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        path.truncate(owner.len());
    }
    path.split("::")
        .all(|part| identifier(part) || part == "{{closure}}" || part == "{{async_block}}")
        .then_some(path)
}

fn identifier(segment: &str) -> bool {
    let segment = segment.strip_prefix("r#").unwrap_or(segment);
    let mut characters = segment.chars();
    characters.next().is_some_and(|c| c == '_' || c.is_alphabetic()) && characters.all(|c| c == '_' || c.is_alphanumeric())
}

fn qualified_owner_end(qualified: &str) -> usize {
    let mut depth = 0_usize;
    for (position, character) in qualified.char_indices() {
        match character {
            '<' => depth = depth.saturating_add(1),
            '>' => depth = depth.saturating_sub(1),
            ' ' if depth == 0 && qualified[position..].starts_with(" as ") => return position,
            _ => {}
        }
    }
    qualified.len()
}

fn angle_end(text: &str, start: usize) -> Option<usize> {
    let mut depth = 0_usize;
    for (offset, byte) in text.as_bytes()[start..].iter().enumerate() {
        let position = start + offset;
        match byte {
            b'<' => depth += 1,
            b'>' if position == 0 || text.as_bytes()[position - 1] != b'-' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(position);
                }
            }
            _ => {}
        }
    }
    None
}

fn strip_generics(text: &str) -> Option<String> {
    let mut path = String::new();
    let mut rest = text;
    while let Some(start) = rest.find('<') {
        path.push_str(&rest[..start]);
        if path.ends_with("::") {
            path.truncate(path.len() - 2);
        }
        let end = angle_end(rest, start)?;
        rest = &rest[end + 1..];
    }
    path.push_str(rest);
    Some(path)
}

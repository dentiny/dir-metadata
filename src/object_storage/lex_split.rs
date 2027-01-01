use super::EndBound;

const MAX_LEX_PREFIX_LEN: usize = 16;

/// Computes strictly ascending lexicographic split boundaries inside `dir_op`
/// lying strictly between `cursor` and `end_bound`.
///
/// Every returned boundary `B` has the form `"{dir_op}{S}"` where `S` is a
/// non-empty ASCII string containing no `'/'`. Because `S` contains no `'/'`,
/// every subdirectory `"{dir_op}{sub}/"` lies 100% strictly on one side of `B`,
/// preserving single-emission bottom-up directory accounting while allowing
/// arbitrary parallel splitting of both wide directories and flat leaf
/// directories.
pub(super) fn compute_lex_splits(
    dir_op: &str,
    cursor: &str,
    end_bound: Option<&EndBound>,
    max_splits: usize,
) -> Vec<String> {
    if max_splits == 0 {
        return Vec::new();
    }
    let Some(cur_rest) = cursor.strip_prefix(dir_op) else {
        return Vec::new();
    };
    let cur_comp = cur_rest.split('/').next().unwrap_or(cur_rest);

    let mut candidates = match end_bound.and_then(|e| e.as_str().strip_prefix(dir_op)) {
        Some(hi_rest) => {
            let hi_comp = hi_rest.split('/').next().unwrap_or(hi_rest);
            bounded_lex_candidates(dir_op, cur_comp, hi_comp)
        }
        None => unbounded_lex_candidates(dir_op, cur_comp, max_splits),
    };

    candidates.sort_unstable();
    candidates.dedup();
    candidates.retain(|c| c.as_str() > cursor && end_bound.is_none_or(|e| c.as_str() < e.as_str()));

    downsample_even(candidates, max_splits)
}

/// Splits a bounded interval `(cur_comp, hi_comp]` inside `dir_op` by finding
/// their longest common ASCII prefix and either fanning out between the first
/// differing bytes or drilling one byte deeper when they are adjacent.
fn bounded_lex_candidates(dir_op: &str, cur_comp: &str, hi_comp: &str) -> Vec<String> {
    if cur_comp >= hi_comp {
        return Vec::new();
    }
    let lcp = ascii_lcp_len(cur_comp, hi_comp);
    let lo_byte = cur_comp.as_bytes().get(lcp).copied();
    let hi_byte = hi_comp.as_bytes().get(lcp).copied();

    let mut candidates = Vec::new();
    match (lo_byte, hi_byte) {
        (Some(lo), Some(hi)) if lo.is_ascii() && hi.is_ascii() => {
            if lo + 1 < hi {
                let prefix = &cur_comp[..lcp];
                for b in (lo + 1)..hi {
                    if b != b'/' && b.is_ascii_graphic() {
                        candidates.push(format!("{dir_op}{prefix}{}", b as char));
                    }
                }
            } else if lo + 1 == hi {
                let prefix = &cur_comp[..=lcp];
                let next_lo = cur_comp.as_bytes().get(lcp + 1).copied();
                for b in next_alphabet_bytes(next_lo, cur_comp) {
                    candidates.push(format!("{dir_op}{prefix}{}", b as char));
                }
            }
        }
        (None, Some(hi)) if hi.is_ascii() => {
            for b in b'0'..hi {
                if b != b'/' && b.is_ascii_alphanumeric() {
                    candidates.push(format!("{dir_op}{cur_comp}{}", b as char));
                }
            }
        }
        _ => {}
    }
    candidates
}

/// Splits an unbounded first-time directory range starting from `cur_comp`.
/// Fans out at position 0 (alphabetical words & UUIDs/hex), position 1 (2-char
/// hex/alnum prefixes), and the first few ASCII digit positions (`part-000123`,
/// dates `2026-01-05`, numeric IDs).
fn unbounded_lex_candidates(dir_op: &str, cur_comp: &str, max_splits: usize) -> Vec<String> {
    let bytes = cur_comp.as_bytes();
    let limit = bytes.len().min(MAX_LEX_PREFIX_LEN);
    let has_upper = bytes.iter().any(|b| b.is_ascii_uppercase());
    let mut digit_positions = 0usize;
    let mut candidates = Vec::new();

    for (i, &b) in bytes.iter().take(limit).enumerate() {
        if !b.is_ascii() {
            break;
        }
        let include_pos = if i <= 1 {
            b.is_ascii_alphanumeric()
        } else if b.is_ascii_digit() && digit_positions < 4 {
            digit_positions += 1;
            true
        } else {
            false
        };
        if !include_pos {
            continue;
        }

        let per_pos_cap = if i == 0 {
            max_splits.min(16)
        } else if b.is_ascii_digit() {
            max_splits.min(10)
        } else {
            max_splits.min(6)
        };
        let prefix = &cur_comp[..i];
        let pos_bytes = downsample_even(position_candidates(b, i, has_upper), per_pos_cap);
        for nb in pos_bytes {
            candidates.push(format!("{dir_op}{prefix}{}", nb as char));
        }
    }
    candidates
}

fn position_candidates(b: u8, pos: usize, has_upper: bool) -> Vec<u8> {
    let mut out = Vec::new();
    if b.is_ascii_digit() {
        out.extend((b + 1)..=b'9');
        if pos <= 1 {
            if has_upper {
                out.extend(b'A'..=b'F');
            }
            out.extend(b'a'..=b'f');
        }
    } else if b.is_ascii_lowercase() {
        out.extend((b + 1)..=b'z');
    } else if b.is_ascii_uppercase() {
        out.extend((b + 1)..=b'Z');
    }
    out
}

fn ascii_lcp_len(a: &str, b: &str) -> usize {
    a.as_bytes()
        .iter()
        .zip(b.as_bytes())
        .take_while(|(x, y)| x == y && x.is_ascii())
        .count()
}

fn next_alphabet_bytes(next_lo: Option<u8>, context: &str) -> Vec<u8> {
    let has_upper = context.bytes().any(|b| b.is_ascii_uppercase());
    match next_lo {
        Some(b) if b.is_ascii_digit() => {
            let mut out: Vec<u8> = ((b + 1)..=b'9').collect();
            if context.bytes().any(|c| matches!(c, b'a'..=b'f')) {
                out.extend(b'a'..=b'f');
            }
            out
        }
        Some(b) if b.is_ascii_lowercase() => ((b + 1)..=b'z').collect(),
        Some(b) if b.is_ascii_uppercase() => ((b + 1)..=b'Z').collect(),
        Some(b) if b.is_ascii() => ((b + 1)..=b'z')
            .filter(|c| c.is_ascii_alphanumeric())
            .collect(),
        None => {
            let mut out: Vec<u8> = (b'0'..=b'9').collect();
            if has_upper {
                out.extend(b'A'..=b'Z');
            }
            out.extend(b'a'..=b'z');
            out
        }
        _ => Vec::new(),
    }
}

fn downsample_even<T>(items: Vec<T>, max_len: usize) -> Vec<T> {
    let len = items.len();
    if len <= max_len || max_len == 0 {
        return items;
    }
    let mut keep = vec![false; len];
    for i in 0..max_len {
        keep[i * len / max_len] = true;
    }
    items
        .into_iter()
        .zip(keep)
        .filter_map(|(item, k)| k.then_some(item))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lex_splits_cover_numeric_hex_date_and_bounded_ranges() {
        let end = EndBound::Exclusive("d0".to_owned());

        // Prefix + decimal digits: part-000123.parquet
        let splits = compute_lex_splits("d/", "d/part-000123.parquet", Some(&end), 32);
        assert!(!splits.is_empty() && splits.len() <= 32);
        assert!(
            splits
                .iter()
                .any(|s| s.starts_with("d/part-") && s.len() == "d/part-1".len())
        );
        assert!(
            splits
                .iter()
                .any(|s| s.starts_with("d/part-0") && s.len() == "d/part-01".len())
        );
        for w in splits.windows(2) {
            assert!(w[0] < w[1]);
        }
        for s in &splits {
            assert!(!s.strip_prefix("d/").unwrap().contains('/'));
            assert!(s.as_str() > "d/part-000123.parquet");
            assert!(s.as_str() < "d0");
        }

        // Hex / UUID keys
        let hex_splits = compute_lex_splits("d/", "d/0042a9f0", Some(&end), 32);
        assert!(hex_splits.iter().any(|s| s == "d/a"));
        assert!(
            hex_splits
                .iter()
                .any(|s| s.starts_with("d/0") && s.len() == 4)
        );

        // Bounded adjacent bytes: ("d/part-1004", "d/part-2"] drills into "d/part-11".."d/part-19"
        let bounded = EndBound::Inclusive("d/part-2".to_owned());
        let sub = compute_lex_splits("d/", "d/part-1004", Some(&bounded), 16);
        assert!(sub.iter().any(|s| s == "d/part-11"));
        assert!(sub.iter().any(|s| s == "d/part-19"));
        assert!(
            sub.iter()
                .all(|s| s.as_str() > "d/part-1004" && s.as_str() < "d/part-2")
        );

        // Non-ASCII cursor is a safe no-op
        let non_ascii = compute_lex_splits("d/", "d/中文文件.txt", Some(&end), 16);
        assert!(non_ascii.is_empty());
    }
}

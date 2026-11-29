pub const MESSAGE_LIMIT: usize = 4096;
pub const TOPIC_LIMIT: usize = 128;

fn split_point(text: &str, limit: usize) -> usize {
    let mut units = 0;
    for (byte, character) in text.char_indices() {
        units += character.len_utf16();
        if units > limit {
            return byte;
        }
    }
    text.len()
}

pub fn truncate(text: &str, limit: usize) -> String {
    if text.encode_utf16().count() <= limit {
        return text.to_owned();
    }
    let (head, _) = text.split_at(split_point(text, limit - 1));
    format!("{head}…")
}

pub fn split(mut text: &str, budget: usize) -> Vec<&str> {
    let mut parts = Vec::new();
    while !text.is_empty() {
        let (head, tail) = text.split_at(split_point(text, budget));
        parts.push(head);
        text = tail;
    }
    parts
}

pub fn chunks(text: &str, prefix: &str) -> Vec<String> {
    let prefix = truncate(prefix, TOPIC_LIMIT);
    let budget = MESSAGE_LIMIT - prefix.encode_utf16().count();
    split(text, budget)
        .into_iter()
        .map(|part| format!("{prefix}{part}"))
        .collect()
}

pub fn conversation_prefix(label: &str) -> String {
    format!("[{}] ", truncate(label, TOPIC_LIMIT - 3))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_leave_space_for_the_prefix_and_preserve_supplementary_characters() {
        let input = "📬".repeat(4_200);
        let parts = chunks(&input, "[agent] ");
        assert_eq!(parts.len(), 3);
        for part in &parts {
            assert!(part.starts_with("[agent] "));
            assert!(part.encode_utf16().count() <= MESSAGE_LIMIT);
        }
        assert_eq!(
            parts
                .iter()
                .filter_map(|part| part.strip_prefix("[agent] "))
                .collect::<String>(),
            input
        );
    }

    #[test]
    fn answer_and_topic_truncation_include_the_ellipsis() {
        let input = format!("✓ Answer: {}", "x".repeat(8000));
        let summary = truncate(&input, MESSAGE_LIMIT);
        assert_eq!(summary.encode_utf16().count(), MESSAGE_LIMIT);
        assert!(summary.ends_with('…'));
        let name = truncate(&"🛠".repeat(80), TOPIC_LIMIT);
        assert!(name.encode_utf16().count() <= TOPIC_LIMIT);
        assert!(name.ends_with('…'));
    }
}

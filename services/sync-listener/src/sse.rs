//! Incremental Server-Sent Events (SSE) parser for NSP v1 live streams.

/// One completed SSE event frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseFrame {
    pub event: String,
    pub id: Option<String>,
    pub data: String,
}

/// Zero-panic incremental parser handling `\r\n`/`\n`, multi-line `data:`, comments, and IDs.
#[derive(Debug, Default)]
pub struct SseParser {
    line_buf: String,
    event: String,
    id: Option<String>,
    data_lines: Vec<String>,
}

impl SseParser {
    /// Creates an empty parser.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Feeds a chunk of UTF-8 text and returns all completed frames.
    pub fn push(&mut self, chunk: &str) -> Vec<SseFrame> {
        let mut frames = Vec::new();
        for ch in chunk.chars() {
            if ch == '\n' {
                let line = self.line_buf.trim_end_matches('\r').to_owned();
                self.line_buf.clear();
                if let Some(frame) = self.process_line(&line) {
                    frames.push(frame);
                }
            } else {
                self.line_buf.push(ch);
            }
        }
        frames
    }

    fn process_line(&mut self, line: &str) -> Option<SseFrame> {
        if line.is_empty() {
            if self.data_lines.is_empty() {
                self.event.clear();
                return None;
            }
            let frame = SseFrame {
                event: if self.event.is_empty() {
                    "message".to_owned()
                } else {
                    std::mem::take(&mut self.event)
                },
                id: self.id.take(),
                data: self.data_lines.join("\n"),
            };
            self.data_lines.clear();
            return Some(frame);
        }
        if line.starts_with(':') {
            return None;
        }
        let (field, raw_value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };
        match field {
            "event" => raw_value.clone_into(&mut self.event),
            "id" => self.id = Some(raw_value.to_owned()),
            "data" => self.data_lines.push(raw_value.to_owned()),
            _ => {}
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_split_chunks_multiline_data_and_comments() {
        let mut parser = SseParser::new();
        assert!(parser.push(": keepalive\r\n").is_empty());
        assert!(parser.push("id: 42\r\nevent: ba").is_empty());
        let frames = parser.push("tch\r\ndata: {\"a\":\ndata: 1}\n\n");
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].event, "batch");
        assert_eq!(frames[0].id.as_deref(), Some("42"));
        assert_eq!(frames[0].data, "{\"a\":\n1}");
    }
}

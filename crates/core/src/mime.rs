//! The closed set of media types a post may attach and `/media/{id}` may render inline.
//!
//! A prefix check is not an allowlist: `image/` admits `image/svg+xml`, which is a script
//! document, and the multipart `Content-Type` header is only a claim by the uploader. The
//! upload path records what the bytes themselves say, the attach path accepts only this
//! set, and the serving path uses the same set to decide whether inline rendering is safe.

/// Media types this server accepts as attachments and may serve inline at `/media/{id}`.
pub const ATTACHABLE_MEDIA_TYPES: &[&str] = &[
    "image/jpeg",
    "image/png",
    "image/gif",
    "image/webp",
    "image/apng",
    "video/mp4",
    "video/webm",
    "video/ogg",
    "video/quicktime",
    "audio/mpeg",
    "audio/ogg",
    "audio/wav",
];

/// Whether `content_type` names one of [`ATTACHABLE_MEDIA_TYPES`], ignoring parameters.
#[must_use]
pub fn is_attachable_media_type(content_type: &str) -> bool {
    let base = content_type.split(';').next().unwrap_or_default().trim();
    ATTACHABLE_MEDIA_TYPES
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(base))
}

/// The allowlisted media type `bytes` start with, from their magic number.
///
/// `None` for everything else, including HTML, SVG and XML. A caller that records a type
/// stores `application/octet-stream` for `None` rather than trusting a request header.
#[must_use]
pub fn sniff_media_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
        return Some("audio/wav");
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        return match &bytes[8..12] {
            b"qt  " => Some("video/quicktime"),
            b"isom" | b"iso2" | b"mp41" | b"mp42" | b"avc1" | b"M4V " | b"dash" => {
                Some("video/mp4")
            }
            _ => None,
        };
    }
    if bytes.starts_with(b"\x1a\x45\xdf\xa3") {
        return Some("video/webm");
    }
    if bytes.starts_with(b"OggS") {
        // Ogg carries Vorbis/Opus audio and Theora video; the first page names which.
        let head = &bytes[..bytes.len().min(64)];
        if head.windows(8).any(|window| window == b"OpusHead")
            || head.windows(7).any(|window| window == b"\x01vorbis")
        {
            return Some("audio/ogg");
        }
        return Some("video/ogg");
    }
    if bytes.starts_with(b"ID3")
        || bytes
            .first()
            .zip(bytes.get(1))
            .is_some_and(|(first, second)| *first == 0xff && second & 0xe0 == 0xe0)
    {
        return Some("audio/mpeg");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_content_types_are_not_attachable() {
        for content_type in [
            "text/html",
            "image/svg+xml",
            "application/xhtml+xml",
            "text/xml",
            "application/javascript",
            "text/plain",
        ] {
            assert!(
                !is_attachable_media_type(content_type),
                "{content_type} must not attach"
            );
        }
    }

    #[test]
    fn media_types_and_their_parameters_are_attachable() {
        assert!(is_attachable_media_type("image/png"));
        assert!(is_attachable_media_type("IMAGE/JPEG"));
        assert!(is_attachable_media_type("image/webp; charset=binary"));
        assert!(!is_attachable_media_type("image/svg+xml; charset=utf-8"));
    }

    #[test]
    fn magic_numbers_name_only_allowlisted_media() {
        assert_eq!(
            sniff_media_type(b"\x89PNG\r\n\x1a\nrest"),
            Some("image/png")
        );
        assert_eq!(
            sniff_media_type(&[0xff, 0xd8, 0xff, 0xe0]),
            Some("image/jpeg")
        );
        assert_eq!(sniff_media_type(b"GIF89a..."), Some("image/gif"));
        assert_eq!(
            sniff_media_type(b"RIFF\x00\x00\x00\x00WEBPVP8 "),
            Some("image/webp")
        );
        assert_eq!(
            sniff_media_type(b"\x00\x00\x00\x18ftypisom"),
            Some("video/mp4")
        );
        assert_eq!(
            sniff_media_type(b"\x00\x00\x00\x14ftypqt  "),
            Some("video/quicktime")
        );
        assert_eq!(
            sniff_media_type(b"\x1a\x45\xdf\xa3\x01\x00\x00\x00"),
            Some("video/webm")
        );
        assert_eq!(
            sniff_media_type(b"OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1e\x01vorbis"),
            Some("audio/ogg")
        );
        assert_eq!(
            sniff_media_type(b"OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x1e\x01OpusHead"),
            Some("audio/ogg")
        );
        assert_eq!(sniff_media_type(b"ID3\x04"), Some("audio/mpeg"));
        assert_eq!(
            sniff_media_type(&[0xff, 0xfb, 0x90, 0x00]),
            Some("audio/mpeg")
        );
    }

    #[test]
    fn markup_and_unknown_bytes_sniff_as_nothing() {
        assert_eq!(
            sniff_media_type(b"<!doctype html><script>alert(1)</script>"),
            None
        );
        assert_eq!(
            sniff_media_type(b"<svg xmlns=\"http://www.w3.org/2000/svg\"><script/></svg>"),
            None
        );
        assert_eq!(sniff_media_type(b"plain text"), None);
        assert_eq!(sniff_media_type(b"\x00\x00\x00\x18ftypheic"), None);
        assert_eq!(sniff_media_type(b""), None);
    }
}

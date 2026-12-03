pub(crate) fn valid_magic(format: &str, bytes: &[u8]) -> bool {
    match format {
        "png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "jpg" | "jpeg" => bytes.starts_with(b"\xff\xd8\xff"),
        "webp" => bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP",
        "mp4" => bytes.len() >= 8 && &bytes[4..8] == b"ftyp",
        "webm" => bytes.starts_with(b"\x1aE\xdf\xa3"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_magic_accepts_supported_signatures_and_rejects_short_or_mismatched_bytes() {
        for (format, bytes) in [
            ("png", b"\x89PNG\r\n\x1a\n".as_slice()),
            ("jpg", b"\xff\xd8\xff".as_slice()),
            ("jpeg", b"\xff\xd8\xff".as_slice()),
            ("webp", b"RIFF\0\0\0\0WEBP".as_slice()),
            ("mp4", b"\0\0\0\x18ftyp".as_slice()),
            ("webm", b"\x1aE\xdf\xa3".as_slice()),
        ] {
            assert!(valid_magic(format, bytes));
            for length in 0..bytes.len() {
                assert!(!valid_magic(format, &bytes[..length]));
            }
            assert!(!valid_magic(format, b"not-media"));
        }
        assert!(!valid_magic("unknown", b"\x89PNG\r\n\x1a\n"));
    }
}

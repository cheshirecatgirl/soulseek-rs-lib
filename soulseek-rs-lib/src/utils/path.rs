use std::path::PathBuf;

/// Extension of the file a download streams into while it is still running.
///
/// Downloads usually land in a shared directory, so the transfer code that
/// creates these and the share scanner that must skip them agree here.
pub const PART_SUFFIX: &str = ".part";

/// The last part of a peer's path, as a name this system can write.
///
/// A peer names its files by its own system's rules: `Who?.mp3` is an
/// ordinary name on Linux and not a name at all on Windows. What cannot be
/// written becomes an underscore, as other clients do.
#[must_use]
pub fn safe_name(remote: &str) -> String {
    let last = remote.rsplit(['/', '\\']).next().unwrap_or(remote);
    writable(last, cfg!(windows))
}

fn writable(name: &str, windows: bool) -> String {
    let mut name: String = name
        .chars()
        .map(|c| {
            let refused = c == '\0'
                || (windows
                    && (c.is_ascii_control() || r#"<>:"|?*"#.contains(c)));
            if refused { '_' } else { c }
        })
        .collect();
    if matches!(name.as_str(), "" | "." | "..") {
        return "_".to_string();
    }
    if windows {
        // Dropped without a word at the end of a name, so the file would not
        // be found again under the one it was given.
        if name.ends_with(['.', ' ']) {
            name.pop();
            name.push('_');
        }
        // Devices, whatever the extension.
        let stem = name.split('.').next().unwrap_or_default().trim_end();
        let upper = stem.to_ascii_uppercase();
        let port = upper
            .strip_prefix("COM")
            .or_else(|| upper.strip_prefix("LPT"))
            .is_some_and(|n| matches!(n.as_bytes(), [b'1'..=b'9']));
        if port || matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL") {
            name.insert(0, '_');
        }
    }
    name
}

#[must_use]
pub fn expand_tilde(path: &str) -> PathBuf {
    if let Some(stripped) = path.strip_prefix('~')
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(stripped.trim_start_matches('/'));
    }
    PathBuf::from(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peers_name_is_made_one_that_can_be_written() {
        for (theirs, linux, windows) in [
            ("01 - Intro.mp3", "01 - Intro.mp3", "01 - Intro.mp3"),
            ("Who?.mp3", "Who?.mp3", "Who_.mp3"),
            (
                "a: \"b\" <c> | *.flac",
                "a: \"b\" <c> | *.flac",
                "a_ _b_ _c_ _ _.flac",
            ),
            ("Vol. 1.", "Vol. 1.", "Vol. 1_"),
            ("con.mp3", "con.mp3", "_con.mp3"),
            ("Com1", "Com1", "_Com1"),
            ("Companion.mp3", "Companion.mp3", "Companion.mp3"),
            ("..", "_", "_"),
            ("", "_", "_"),
        ] {
            assert_eq!(writable(theirs, false), linux);
            assert_eq!(writable(theirs, true), windows);
        }
        assert_eq!(safe_name(r"@@me\Music\Album\02 Song.mp3"), "02 Song.mp3");
        assert_eq!(safe_name(r"@@me\Music\.."), "_");
    }

    #[test]
    fn no_tilde_returned_as_is() {
        assert_eq!(expand_tilde("/abs/path"), PathBuf::from("/abs/path"));
        assert_eq!(expand_tilde("rel/path"), PathBuf::from("rel/path"));
    }

    #[test]
    fn tilde_expanded_when_home_set() {
        // SAFETY: tests run single-threaded by default in this crate; if you
        // ever run with --test-threads >1 this needs serialization.
        unsafe {
            std::env::set_var("HOME", "/home/test");
        }
        assert_eq!(expand_tilde("~"), PathBuf::from("/home/test"));
        assert_eq!(
            expand_tilde("~/Downloads"),
            PathBuf::from("/home/test/Downloads")
        );
    }
}

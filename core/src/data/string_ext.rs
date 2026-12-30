use {
    crate::result::Result,
    regex::{Regex, RegexBuilder},
    serde::Serialize,
    std::borrow::Cow,
    thiserror::Error,
};

#[derive(Error, Serialize, Debug, PartialEq, Eq)]
pub enum StringExtError {
    #[error("unreachable literal unary operation")]
    UnreachablePatternParsing,
    #[error("invalid regular expression {pattern:?}: {error}")]
    InvalidRegexPattern { pattern: String, error: String },
}

pub trait StringExt {
    fn like(&self, pattern: &str, case_sensitive: bool) -> Result<bool>;
    fn regex(&self, pattern: &str, case_sensitive: bool) -> Result<bool>;
}

impl StringExt for str {
    fn like(&self, pattern: &str, case_sensitive: bool) -> Result<bool> {
        like_with_escape(self, pattern, case_sensitive, None)
    }

    fn regex(&self, pattern: &str, case_sensitive: bool) -> Result<bool> {
        Ok(RegexBuilder::new(pattern)
            .case_insensitive(!case_sensitive)
            .build()
            .map_err(|error| StringExtError::InvalidRegexPattern {
                pattern: pattern.to_owned(),
                error: error.to_string(),
            })
            .map(|regex| regex.is_match(self))?)
    }
}

pub(crate) fn like_with_escape(
    input: &str,
    pattern: &str,
    case_sensitive: bool,
    escape: Option<char>,
) -> Result<bool> {
    let match_pattern = like_pattern_to_regex(pattern, escape, case_sensitive);
    let match_string = if case_sensitive {
        Cow::Borrowed(input)
    } else {
        Cow::Owned(input.to_lowercase())
    };

    Ok(Regex::new(&format!("^{match_pattern}$"))
        .map_err(|_| StringExtError::UnreachablePatternParsing)?
        .is_match(&match_string))
}

fn like_pattern_to_regex(pattern: &str, escape: Option<char>, case_sensitive: bool) -> String {
    // Recognize markers before lowercasing, but lowercase literal runs before
    // inserting regex syntax. Both steps can affect Unicode casing context.
    let quote_literal = |text: &str| {
        if case_sensitive {
            regex::escape(text)
        } else {
            regex::escape(&text.to_lowercase())
        }
    };
    let mut regex = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    let mut literal = String::new();

    while let Some(c) = chars.next() {
        if Some(c) == escape {
            // Keep a trailing marker literal if it has no following character.
            literal.push(chars.next().unwrap_or(c));
        } else if matches!(c, '%' | '_') {
            regex.push_str(&quote_literal(&literal));
            literal.clear();
            regex.push_str(if c == '%' { ".*" } else { "." });
        } else {
            literal.push(c);
        }
    }

    regex.push_str(&quote_literal(&literal));
    regex
}

#[cfg(test)]
mod tests {
    use {
        super::{StringExt, StringExtError, like_with_escape},
        crate::result::Error,
    };

    #[test]
    fn regex() {
        assert_eq!("Hello".regex("ell", true), Ok(true));
        assert_eq!("Hello".regex("^hello$", true), Ok(false));
        assert_eq!("Hello".regex("^hello$", false), Ok(true));
        assert!(matches!(
            "Hello".regex("[", true),
            Err(Error::StringExt(StringExtError::InvalidRegexPattern { pattern, .. })) if pattern == "["
        ));
        assert!(matches!(
            "Hello".regex("(?i)[", true),
            Err(Error::StringExt(StringExtError::InvalidRegexPattern { pattern, .. })) if pattern == "(?i)["
        ));
        assert!(matches!(
            "Hello".regex("[", false),
            Err(Error::StringExt(StringExtError::InvalidRegexPattern { pattern, .. })) if pattern == "["
        ));

        // the case-insensitive flag must not leak into the reported parse error
        assert!(matches!(
            "Hello".regex("[", false),
            Err(Error::StringExt(StringExtError::InvalidRegexPattern { error, .. }))
                if !error.contains("(?i)")
        ));
    }

    #[test]
    fn like() {
        assert_eq!("hello".like("h%", true), Ok(true));
        assert_eq!("hello".like("h_llo", true), Ok(true));
        assert_eq!("hello".like("h_lo", true), Ok(false));
        assert_eq!("HELLO".like("h%", false), Ok(true));
        // without ESCAPE, `_` is a wildcard that also matches `+`
        assert_eq!("GLUE_SQL".like("GLUE_SQL", true), Ok(true));
        assert_eq!("GLUE+SQL".like("GLUE_SQL", true), Ok(true));
    }

    #[test]
    fn ilike_preserves_unicode_case_context() {
        // Greek final sigma depends on the surrounding text. Regex punctuation
        // must not change the context used to lowercase the SQL pattern.
        assert_eq!("A.Σ".like("A.Σ", false), Ok(true));
        assert_eq!("AΣ_A".like("AΣ_A", false), Ok(true));
        assert_eq!(like_with_escape("A.Σ", "AX.Σ", false, Some('X')), Ok(true));
    }

    #[test]
    fn escaped_like() {
        // Escaped wildcards are matched literally.
        assert_eq!(
            like_with_escape("GLUE_SQL", "GLUE#_SQL", true, Some('#')),
            Ok(true)
        );
        assert_eq!(
            like_with_escape("GLUE+SQL", "GLUE#_SQL", true, Some('#')),
            Ok(false)
        );
        assert_eq!(like_with_escape("100%", "100#%", true, Some('#')), Ok(true));
        assert_eq!(
            like_with_escape("1000", "100#%", true, Some('#')),
            Ok(false)
        );

        assert_eq!(like_with_escape("a.b", "a#.b", true, Some('#')), Ok(true));
        assert_eq!(like_with_escape("axb", "a#.b", true, Some('#')), Ok(false));
        assert_eq!(like_with_escape("X+", "x_", false, Some('X')), Ok(true));
        assert_eq!(like_with_escape("_", "X_", false, Some('X')), Ok(true));
        assert_eq!(like_with_escape("a_", "a界_", true, Some('界')), Ok(true));
        assert_eq!(
            like_with_escape("a_b.c", "a#_%.c", true, Some('#')),
            Ok(true)
        );
        assert_eq!(
            like_with_escape("axb.c", "a#_%.c", true, Some('#')),
            Ok(false)
        );
        assert_eq!(like_with_escape("a%b", "a%%b", true, Some('%')), Ok(true));

        // the escape character itself can be escaped, and a dangling escape is literal
        assert_eq!(like_with_escape("a#b", "a##b", true, Some('#')), Ok(true));
        assert_eq!(like_with_escape("abc#", "abc#", true, Some('#')), Ok(true));
    }
}

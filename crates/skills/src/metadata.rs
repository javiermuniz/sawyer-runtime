use serde_yaml_ng::Value;

const MAX_NAME_LENGTH: usize = 64;
const MAX_DESCRIPTION_LENGTH: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metadata {
    pub name: String,
    pub description: String,
    pub disable_model_invocation: bool,
}

/// Diagnostics preserve input order; callers own logging and presentation.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Warning {
    DescriptionTooLong { limit: usize },
    Name(&'static str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedMetadata {
    pub metadata: Metadata,
    pub warnings: Vec<Warning>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParseError {
    InvalidFrontmatter(String),
    MissingDescription,
}
impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidFrontmatter(error) => write!(f, "invalid frontmatter: {error}"),
            Self::MissingDescription => f.write_str("description is required"),
        }
    }
}
impl std::error::Error for ParseError {}

/// Parse metadata without retaining a copy of the skill body. Bad names and
/// long descriptions warn; missing description and invalid YAML refuse.
pub fn parse_metadata(text: &str, fallback_name: &str) -> Result<ParsedMetadata, ParseError> {
    let fm = match frontmatter(text) {
        Some(t) if !t.trim().is_empty() => serde_yaml_ng::from_str::<Value>(&t)
            .map_err(|e| ParseError::InvalidFrontmatter(e.to_string()))?,
        _ => Value::Null,
    };
    let name = fm
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_name)
        .to_string();
    let description = fm
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default()
        .to_string();
    if description.is_empty() {
        return Err(ParseError::MissingDescription);
    }
    let mut warnings = Vec::new();
    if description.chars().count() > MAX_DESCRIPTION_LENGTH {
        warnings.push(Warning::DescriptionTooLong {
            limit: MAX_DESCRIPTION_LENGTH,
        });
    }
    warnings.extend(name_issues(&name).into_iter().map(Warning::Name));
    Ok(ParsedMetadata {
        metadata: Metadata {
            name,
            description,
            disable_model_invocation: matches!(
                fm.get("disable-model-invocation").and_then(Value::as_bool),
                Some(true)
            ),
        },
        warnings,
    })
}

// Exactly the old fenced-frontmatter policy, without allocating its unused body.
fn frontmatter(content: &str) -> Option<String> {
    let mut lines = content.lines();
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let mut fm = String::new();
    for line in lines {
        if line.trim_end() == "---" {
            return Some(fm);
        }
        fm.push_str(line);
        fm.push('\n');
    }
    None
}

fn name_issues(name: &str) -> Vec<&'static str> {
    let mut issues = Vec::new();
    if name.chars().count() > MAX_NAME_LENGTH {
        issues.push("exceeds 64 chars");
    }
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        issues.push("must be lowercase a-z, 0-9, hyphens only");
    }
    if name.starts_with('-') || name.ends_with('-') {
        issues.push("must not start or end with a hyphen");
    }
    if name.contains("--") {
        issues.push("must not contain consecutive hyphens");
    }
    issues
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn name_issues_enforces_naming_rules() {
        assert!(name_issues("pdf-processing").is_empty());
        assert!(name_issues("a1-b2").is_empty());
        assert!(!name_issues("PDF-Processing").is_empty()); // uppercase
        assert!(!name_issues("under_score").is_empty()); // underscore
        assert!(!name_issues("-leading").is_empty());
        assert!(!name_issues("trailing-").is_empty());
        assert!(!name_issues("double--hyphen").is_empty());
        assert!(!name_issues(&"x".repeat(65)).is_empty()); // too long
        assert!(!name_issues("").is_empty()); // empty
    }

    proptest! {
        #[test]
        fn prop_fields_and_warnings_match_independent_expectations(
            name in "[a-zA-Z0-9 _-]{0,80}",
            description in "[a-zA-Z0-9é _-]{0,1100}",
            fallback in "[a-z-]{1,20}",
            hidden in any::<bool>(),
        ) {
            let text = format!("---\nname: {}\ndescription: {}\ndisable-model-invocation: {hidden}\n---\nbody",
                serde_json::to_string(&name).unwrap(),serde_json::to_string(&description).unwrap());
            let parsed = parse_metadata(&text,&fallback);
            if description.trim().is_empty() {
                prop_assert_eq!(parsed,Err(ParseError::MissingDescription));
            } else {
                let p=parsed.unwrap();
                let n=if name.trim().is_empty() { fallback.as_str() } else { name.trim() };
                prop_assert_eq!(&p.metadata.name,n);
                prop_assert_eq!(&p.metadata.description,description.trim());
                prop_assert_eq!(p.metadata.disable_model_invocation,hidden);
                let mut expected=Vec::new();
                if description.trim().chars().count()>1024 { expected.push(Warning::DescriptionTooLong{limit:1024}); }
                if n.chars().count()>64 { expected.push(Warning::Name("exceeds 64 chars")); }
                if n.is_empty() || n.bytes().any(|b| !(b.is_ascii_lowercase()||b.is_ascii_digit()||b==b'-')) {
                    expected.push(Warning::Name("must be lowercase a-z, 0-9, hyphens only"));
                }
                if n.as_bytes().first()==Some(&b'-') || n.as_bytes().last()==Some(&b'-') { expected.push(Warning::Name("must not start or end with a hyphen")); }
                if n.as_bytes().windows(2).any(|w|w==b"--") { expected.push(Warning::Name("must not contain consecutive hyphens")); }
                prop_assert_eq!(p.warnings,expected);
            }
        }
        #[test]
        fn prop_body_changes_cannot_change_metadata(body in any::<String>()) {
            let prefix="---\nname: skill\ndescription: useful\n---\n";
            prop_assert_eq!(parse_metadata(&format!("{prefix}{body}"),"fallback"),parse_metadata(prefix,"fallback"));
        }
        #[test]
        fn prop_absent_closing_fence_never_turns_body_into_metadata(body in "[a-zA-Z0-9 :\n]{0,300}") {
            prop_assert_eq!(parse_metadata(&format!("---\nname: present\ndescription: present\n{body}"),"fallback"),Err(ParseError::MissingDescription));
        }
    }

    #[test]
    fn platform_fences_scalar_types_and_crlf_keep_the_existing_policy() {
        let p=parse_metadata("---  \r\nname: 17\r\ndescription: text\r\ndisable-model-invocation: 'true'\r\n--- \r\nbody", " fallback ").unwrap();
        assert_eq!(p.metadata.name, " fallback ");
        assert!(!p.metadata.disable_model_invocation);
        assert_eq!(
            parse_metadata(" ---\nname: x\ndescription: text\n---", "f"),
            Err(ParseError::MissingDescription)
        );
        assert_eq!(
            parse_metadata("---\ndescription: true\n---", "f"),
            Err(ParseError::MissingDescription)
        );
        assert!(matches!(
            parse_metadata("---\nname: [\n---", "f"),
            Err(ParseError::InvalidFrontmatter(_))
        ));
    }
}

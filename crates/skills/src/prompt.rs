/// Borrowed presentation fields. Neither location nor name grants source access.
pub struct PromptEntry<'a> {
    pub name: &'a str,
    pub description: &'a str,
    pub location: Option<&'a str>,
    pub hidden: bool,
}

/// The caller owns both ends, including any tool policy and container tags.
pub fn format_prompt<'a>(
    opener: &str,
    closer: &str,
    entries: impl IntoIterator<Item = PromptEntry<'a>>,
) -> Option<String> {
    let mut visible = entries.into_iter().filter(|entry| !entry.hidden).peekable();
    visible.peek()?;
    let mut out = String::from(opener);
    for entry in visible {
        out.push_str("  <skill>\n");
        out.push_str(&format!("    <name>{}</name>\n", escape_xml(entry.name)));
        out.push_str(&format!(
            "    <description>{}</description>\n",
            escape_xml(entry.description)
        ));
        if let Some(location) = entry.location {
            out.push_str(&format!(
                "    <location>{}</location>\n",
                escape_xml(location)
            ));
        }
        out.push_str("  </skill>\n");
    }
    out.push_str(closer);
    Some(out)
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn oracle(text: &str) -> String {
        text.chars()
            .map(|c| match c {
                '&' => "&amp;".to_owned(),
                '<' => "&lt;".to_owned(),
                '>' => "&gt;".to_owned(),
                '"' => "&quot;".to_owned(),
                '\'' => "&apos;".to_owned(),
                other => other.to_string(),
            })
            .collect()
    }

    proptest! {
        #[test]
        fn prop_visible_fields_escape_once_in_caller_order(
            values in prop::collection::vec((any::<String>(),any::<String>(),prop::option::of(any::<String>()),any::<bool>()),0..20)
        ) {
            let actual=format_prompt("<available_skills>\n", "</available_skills>", values.iter().map(|(n,d,l,h)|PromptEntry {
                name:n,description:d,location:l.as_deref(),hidden:*h,
            }));
            let mut expected=String::from("<available_skills>\n");
            let mut count=0;
            for (n,d,l,h) in &values {
                if *h {continue;}
                count+=1;
                expected.push_str(&format!("  <skill>\n    <name>{}</name>\n    <description>{}</description>\n",oracle(n),oracle(d)));
                if let Some(l)=l {expected.push_str(&format!("    <location>{}</location>\n",oracle(l)));}
                expected.push_str("  </skill>\n");
            }
            expected.push_str("</available_skills>");
            prop_assert_eq!(actual,if count==0 {None} else {Some(expected)});
        }
    }
}

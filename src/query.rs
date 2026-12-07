// Copyright (c) 2026 Edgar Ramírez-Mondragón
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/// The result of parsing a statement's query text.
#[derive(Debug, Default, PartialEq)]
pub struct ParsedQuery {
    /// Unqualified table name, as written.
    pub table: String,
    /// Projection, as written; `None` means SELECT *.
    pub columns: Option<Vec<String>>,
    /// Set when the query has a package predicate.
    pub packages: Option<Vec<String>>,
}

/// Distinguishes malformed SQL from SQL this driver can't evaluate.
#[derive(Debug, PartialEq)]
pub enum QueryError {
    Syntax(String),
    Unsupported(String),
}

fn syntax<T>(msg: impl Into<String>) -> Result<T, QueryError> {
    Err(QueryError::Syntax(msg.into()))
}

fn unsupported<T>(msg: impl Into<String>) -> Result<T, QueryError> {
    Err(QueryError::Unsupported(msg.into()))
}

#[derive(Debug, PartialEq)]
enum Token {
    /// Bare or "quoted" (possibly dotted) identifier. `bare` is true for an
    /// unquoted identifier, i.e. one that may be a keyword.
    Ident { text: String, bare: bool },
    /// 'string literal'
    Str(String),
    /// One of ( ) , = * ;
    Punct(u8),
}

/// Splits q into identifiers, string literals and punctuation. Dotted names
/// such as pypistats.api.system become a single identifier token holding the
/// last segment, since catalog and schema are fixed.
fn tokenize(q: &str) -> Result<Vec<Token>, QueryError> {
    let b = q.as_bytes();
    let is_word = |c: u8| c == b'_' || c.is_ascii_alphanumeric();
    let mut toks = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'(' | b')' | b',' | b'=' | b'*' | b';' => {
                toks.push(Token::Punct(c));
                i += 1;
            }
            b'\'' => {
                let mut s = String::new();
                i += 1;
                loop {
                    let Some(rest) = q.get(i..).filter(|r| !r.is_empty()) else {
                        return syntax("unterminated string literal");
                    };
                    if rest.starts_with("''") {
                        s.push('\'');
                        i += 2;
                    } else if rest.starts_with('\'') {
                        i += 1;
                        break;
                    } else {
                        let ch = rest.chars().next().unwrap();
                        s.push(ch);
                        i += ch.len_utf8();
                    }
                }
                toks.push(Token::Str(s));
            }
            _ if c == b'"' || c == b'.' || is_word(c) => {
                let mut bare = true;
                let last = loop {
                    let seg = if b.get(i) == Some(&b'"') {
                        let Some(end) = q[i + 1..].find('"') else {
                            return syntax("unterminated quoted identifier");
                        };
                        bare = false;
                        let seg = &q[i + 1..i + 1 + end];
                        i += end + 2;
                        seg
                    } else {
                        let start = i;
                        while i < b.len() && is_word(b[i]) {
                            i += 1;
                        }
                        &q[start..i]
                    };
                    if b.get(i) == Some(&b'.') {
                        i += 1;
                        bare = false;
                        continue;
                    }
                    break seg;
                };
                if last.is_empty() {
                    return syntax(format!("unexpected {:?}", c as char));
                }
                toks.push(Token::Ident {
                    text: last.to_owned(),
                    bare,
                });
            }
            _ => {
                let ch = q[i..].chars().next().unwrap();
                return syntax(format!("unexpected character {ch:?}"));
            }
        }
    }
    Ok(toks)
}

struct Parser {
    toks: std::vec::IntoIter<Token>,
    peeked: Option<Token>,
}

impl Parser {
    fn peek(&mut self) -> Option<&Token> {
        if self.peeked.is_none() {
            self.peeked = self.toks.next();
        }
        self.peeked.as_ref()
    }

    fn next(&mut self) -> Option<Token> {
        self.peek();
        self.peeked.take()
    }

    fn is_keyword(&mut self, kw: &str) -> bool {
        matches!(self.peek(), Some(Token::Ident { text, bare: true }) if text.eq_ignore_ascii_case(kw))
    }

    fn accept_keyword(&mut self, kw: &str) -> bool {
        self.is_keyword(kw) && self.next().is_some()
    }

    fn accept_punct(&mut self, p: u8) -> bool {
        self.peek() == Some(&Token::Punct(p)) && self.next().is_some()
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), QueryError> {
        if self.accept_keyword(kw) {
            Ok(())
        } else {
            syntax(format!("expected {}", kw.to_uppercase()))
        }
    }

    fn expect_punct(&mut self, p: u8) -> Result<(), QueryError> {
        if self.accept_punct(p) {
            Ok(())
        } else {
            syntax(format!("expected {:?}", (p as char).to_string()))
        }
    }

    fn expect_string(&mut self) -> Result<String, QueryError> {
        match self.next() {
            Some(Token::Str(s)) => Ok(s),
            _ => syntax("expected a string literal"),
        }
    }

    fn expect_ident(&mut self) -> Option<String> {
        match self.next() {
            Some(Token::Ident { text, .. }) => Some(text),
            _ => None,
        }
    }

    fn parse_package_predicate(&mut self) -> Result<Vec<String>, QueryError> {
        let Some(col) = self.expect_ident() else {
            return syntax("expected a column name after WHERE");
        };
        if !col.eq_ignore_ascii_case("package") {
            return unsupported(format!(
                "cannot filter on column {col:?}; only the package column is supported"
            ));
        }
        let mut pkgs = Vec::new();
        if self.accept_punct(b'=') {
            pkgs.push(self.expect_string()?);
        } else if self.accept_keyword("in") {
            self.expect_punct(b'(')?;
            loop {
                pkgs.push(self.expect_string()?);
                if !self.accept_punct(b',') {
                    break;
                }
            }
            self.expect_punct(b')')?;
        } else {
            return unsupported("only = and IN are supported on package");
        }
        // Preserve order, drop blanks and duplicates so each package is fetched once.
        let mut out: Vec<String> = Vec::new();
        for s in pkgs.iter().map(|s| s.trim()).filter(|s| !s.is_empty()) {
            if !out.iter().any(|o| o == s) {
                out.push(s.to_owned());
            }
        }
        if out.is_empty() {
            return syntax("package predicate has no package names");
        }
        Ok(out)
    }
}

/// Accepts
///
/// ```text
/// <table>
/// SELECT * | <column>[, <column>...] FROM <table> [WHERE package = '<pkg>' | package IN ('<pkg>', ...)] [;]
/// ```
///
/// Table names may be qualified (pypistats.api.<table>) and are matched
/// case-insensitively. Any other SQL is rejected: ignoring a clause the driver
/// can't evaluate would silently return the wrong rows.
pub fn parse_query(q: &str) -> Result<ParsedQuery, QueryError> {
    let mut toks = tokenize(q)?;
    if toks.last() == Some(&Token::Punct(b';')) {
        toks.pop();
    }
    if let [Token::Ident { text, .. }] = toks.as_slice() {
        return Ok(ParsedQuery {
            table: text.clone(),
            ..Default::default()
        });
    }

    let mut p = Parser {
        toks: toks.into_iter(),
        peeked: None,
    };
    let mut out = ParsedQuery::default();
    p.expect_keyword("select")?;
    if !p.accept_punct(b'*') {
        // Clients such as DuckDB push column projections down.
        let mut cols = Vec::new();
        loop {
            let Some(c) = p.expect_ident() else {
                return unsupported("only SELECT * or a list of columns is supported");
            };
            cols.push(c);
            if !p.accept_punct(b',') {
                break;
            }
        }
        out.columns = Some(cols);
    }
    p.expect_keyword("from")?;
    let Some(table) = p.expect_ident() else {
        return syntax("expected a table name");
    };
    out.table = table;

    if p.peek().is_none() {
        return Ok(out);
    }
    if p.expect_keyword("where").is_err() {
        return unsupported("only a WHERE clause is supported after the table name");
    }
    let pkgs = p.parse_package_predicate()?;
    if p.peek().is_some() {
        if p.is_keyword("and") || p.is_keyword("or") {
            return unsupported(
                "only a single package predicate is supported; use package IN (...) for several packages",
            );
        }
        return unsupported("unsupported clause after the package predicate");
    }
    out.packages = Some(pkgs);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strs(v: &[&str]) -> Option<Vec<String>> {
        Some(v.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn bare_and_qualified_tables() {
        for q in [
            "system",
            "SELECT * FROM system;",
            "select * from pypistats.api.\"system\"",
        ] {
            assert_eq!(parse_query(q).unwrap().table, "system", "{q}");
        }
    }

    #[test]
    fn package_predicates() {
        let q = parse_query("SELECT * FROM system WHERE package = 'requests'").unwrap();
        assert_eq!(q.packages, strs(&["requests"]));
        let q = parse_query("SELECT * FROM system WHERE package IN ('a', ' b ', 'a', '')").unwrap();
        assert_eq!(q.packages, strs(&["a", "b"]));
        let q = parse_query("SELECT * FROM system WHERE package = 'it''s'").unwrap();
        assert_eq!(q.packages, strs(&["it's"]));
    }

    #[test]
    fn projection() {
        let q = parse_query("SELECT \"date\", downloads FROM system").unwrap();
        assert_eq!(q.columns, strs(&["date", "downloads"]));
        let q = parse_query(r#"SELECT "package", "downloads" FROM "api"."python_minor" WHERE "package" = 'requests'"#).unwrap();
        assert_eq!(q.table, "python_minor");
        assert_eq!(q.columns, strs(&["package", "downloads"]));
        assert_eq!(q.packages, strs(&["requests"]));
    }

    #[test]
    fn errors() {
        for q in [
            "SELECT * FROM system WHERE category = 'linux'",
            "SELECT * FROM system WHERE package LIKE 'a%'",
            "SELECT * FROM system WHERE package = 'a' AND category = 'linux'",
            "SELECT * FROM system WHERE package = 'a' OR package = 'b'",
            "SELECT * FROM system WHERE package = 'a' LIMIT 1",
            "SELECT * FROM system ORDER BY date",
        ] {
            assert!(
                matches!(parse_query(q), Err(QueryError::Unsupported(_))),
                "{q}"
            );
        }
        for q in [
            "SELECT * FROM system WHERE package = ",
            "SELECT * FROM system WHERE package IN ()",
            "SELECT * FROM system WHERE package IN ('a'",
            "SELECT * FROM system WHERE package = 'a",
            "SELECT * FROM system WHERE package = 1",
            "SELECT * FROM system WHERE package = ''",
            "DELETE FROM system",
        ] {
            assert!(matches!(parse_query(q), Err(QueryError::Syntax(_))), "{q}");
        }
    }
}

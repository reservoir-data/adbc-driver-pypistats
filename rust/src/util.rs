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

use std::collections::HashSet;

pub fn normalize_package_name(s: &str) -> String {
    s.split(['-', '_', '.'])
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("-")
        .to_lowercase()
}

pub fn clean_package_names<I, S>(packages: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen = HashSet::new();
    let mut res = packages
        .into_iter()
        .map(|p| normalize_package_name(p.as_ref().trim()))
        .filter(|p| !p.is_empty())
        .collect::<Vec<String>>();
    res.retain(|p| seen.insert(p.clone()));
    res
}

pub fn parse_packages(v: &str) -> Vec<String> {
    clean_package_names(v.split(','))
}

#[cfg(test)]
mod tests {
    use super::parse_packages;

    #[test]
    fn parse_packages_normalize() {
        let packages = "Typing_Extensions,typing-extensions";
        assert_eq!(parse_packages(packages), &["typing-extensions"]);

        let packages = "requests,numpy,Requests";
        assert_eq!(parse_packages(packages), &["requests", "numpy"]);

        let packages = "foo__bar";
        assert_eq!(parse_packages(packages), &["foo-bar"]);
    }
}

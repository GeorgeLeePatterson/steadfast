use std::hash::BuildHasher;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

pub const DEFAULT_SEC_CH_UA: &str =
    "\"Not A(Brand\";v=\"24\", \"Chromium\";v=\"121\", \"Google Chrome\";v=\"121\"";

pub trait IntoHeaderPairs<'a> {
    type Key: AsRef<str> + 'a;
    type Value: AsRef<str> + 'a;

    fn into_pairs(self) -> impl Iterator<Item = (Self::Key, Self::Value)> + 'a;
}

pub fn create_req_headers<'a, T>(headers: T) -> HeaderMap
where
    T: IntoHeaderPairs<'a>,
{
    let mut header_map = HeaderMap::new();
    for (key, value) in headers.into_pairs() {
        if let Ok(name) = HeaderName::from_bytes(key.as_ref().as_bytes())
            && let Ok(val) = HeaderValue::from_str(value.as_ref())
        {
            drop(header_map.insert(name, val));
        }
    }

    drop(header_map.insert("Accept", HeaderValue::from_static("*/*")));
    drop(header_map.insert("sec-ch-ua", HeaderValue::from_static(DEFAULT_SEC_CH_UA)));

    header_map
}

impl<'a> IntoHeaderPairs<'a> for &'a Vec<(String, String)> {
    type Key = &'a String;
    type Value = &'a String;

    fn into_pairs(self) -> impl Iterator<Item = (Self::Key, Self::Value)> + 'a {
        self.iter().map(|(k, v)| (k, v))
    }
}

impl<'a> IntoHeaderPairs<'a> for &'a [(String, String)] {
    type Key = &'a String;
    type Value = &'a String;

    fn into_pairs(self) -> impl Iterator<Item = (Self::Key, Self::Value)> + 'a {
        self.iter().map(|(k, v)| (k, v))
    }
}

impl<'a, S: BuildHasher> IntoHeaderPairs<'a> for &'a std::collections::HashMap<String, String, S> {
    type Key = &'a String;
    type Value = &'a String;

    fn into_pairs(self) -> impl Iterator<Item = (Self::Key, Self::Value)> + 'a { self.iter() }
}

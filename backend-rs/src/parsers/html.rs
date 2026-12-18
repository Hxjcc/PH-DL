//! Thin helpers over `scraper` that mirror the `select_one` / `select_many`
//! helpers used by the Python parsers.

use scraper::{ElementRef, Html, Selector};

/// Parse an HTML document.
pub fn parse_document(html: &str) -> Html {
    Html::parse_document(html)
}

/// Parse a selector, returning `None` when the selector is invalid.
pub fn parse_selector(selector: &str) -> Option<Selector> {
    Selector::parse(selector).ok()
}

/// Select the first matching descendant using the first selector that yields a
/// match (mirrors `target.select_one`).
pub fn select_one<'a>(root: ElementRef<'a>, selectors: &[String]) -> Option<ElementRef<'a>> {
    for selector_text in selectors {
        let trimmed = selector_text.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(selector) = parse_selector(trimmed) {
            if let Some(found) = root.select(&selector).next() {
                return Some(found);
            }
        }
    }
    None
}

/// Select all matching descendants using the first selector that yields any
/// matches (mirrors `target.select_many`).
pub fn select_many<'a>(root: ElementRef<'a>, selectors: &[String]) -> Vec<ElementRef<'a>> {
    for selector_text in selectors {
        let trimmed = selector_text.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(selector) = parse_selector(trimmed) {
            let matches: Vec<ElementRef<'a>> = root.select(&selector).collect();
            if !matches.is_empty() {
                return matches;
            }
        }
    }
    Vec::new()
}

/// Concatenate all descendant text nodes (matching selectolax `.text()`).
pub fn element_text(element: ElementRef<'_>) -> String {
    element.text().collect::<String>()
}

/// Collapse whitespace and trim.
pub fn collapse_whitespace(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Unique identity for an element within one parsed document.
pub fn node_identity(element: ElementRef<'_>) -> usize {
    std::ptr::from_ref(element.value()) as usize
}
